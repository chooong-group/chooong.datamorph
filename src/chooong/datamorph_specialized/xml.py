"""Bounded XML processing with offline schemas and namespace-aware selection."""

from __future__ import annotations

import re
from collections.abc import Iterator, Mapping
from copy import deepcopy
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, BinaryIO, Final

from lxml import etree, isoschematron

from chooong.datamorph_specialized.xml_validation import DenyExternal, xml_parser

if TYPE_CHECKING:
    from lxml.etree._docloader import _InputDocument

_SCHEMA_BASE: Final = "https://schemas.datamorph.invalid/local/"
_SCH: Final = "{http://purl.oclc.org/dsdl/schematron}"
_SVRL: Final = "{http://purl.oclc.org/dsdl/svrl}"
_XSLT: Final = "{http://www.w3.org/1999/XSL/Transform}"
_READ_SIZE: Final = 8192
_MAX_XPATH_LENGTH: Final = 512
_NAME: Final = r"[A-Za-z_][A-Za-z0-9_.-]*"
_QNAME: Final = rf"(?:{_NAME}:)?{_NAME}"
_XPATH: Final = re.compile(rf"\./(?:/)?{_QNAME}(?:/{_QNAME})*(?:/(?:@{_QNAME}|text\(\)))?")


class XmlErrorCode(StrEnum):
    SYNTAX = "XML_SYNTAX_INVALID"
    LIMIT = "XML_LIMIT_EXCEEDED"
    XPATH = "XML_XPATH_INVALID"
    SCHEMA = "XML_SCHEMA_INVALID"
    RULES = "XML_RULES_INVALID"


class XmlError(ValueError):
    def __init__(self, code: XmlErrorCode) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True, slots=True)
class XmlLimits:
    """Maximum input bytes, depth and elements for a document or streamed record."""

    max_bytes: int = 8 * 1024 * 1024
    max_depth: int = 64
    max_elements: int = 65_536

    def __post_init__(self) -> None:
        if min(self.max_bytes, self.max_depth, self.max_elements) < 1:
            raise ValueError("XML limits must be positive")


def _check_doctype(root: etree._Element) -> None:
    if root.getroottree().docinfo.doctype:
        raise XmlError(XmlErrorCode.SYNTAX)


def parse_xml(data: bytes, *, limits: XmlLimits = XmlLimits()) -> etree._Element:
    """Parse one document with XML encoding detection and external resolution disabled."""
    if len(data) > limits.max_bytes:
        raise XmlError(XmlErrorCode.LIMIT)
    try:
        root = etree.fromstring(data, parser=xml_parser(encoding=None))
    except etree.XMLSyntaxError as exc:
        raise _syntax_error(exc) from None
    _check_doctype(root)
    _check_structure(root, limits)
    return root


def _check_structure(root: etree._Element, limits: XmlLimits) -> None:
    depth = elements = 0
    for event, _ in etree.iterwalk(root, events=("start", "end")):
        if event == "start":
            depth += 1
            elements += 1
            if depth > limits.max_depth or elements > limits.max_elements:
                raise XmlError(XmlErrorCode.LIMIT)
        else:
            depth -= 1


def _syntax_error(exc: etree.XMLSyntaxError) -> XmlError:
    code = (
        XmlErrorCode.LIMIT
        if exc.code == etree.ErrorTypes.ERR_RESOURCE_LIMIT
        else XmlErrorCode.SYNTAX
    )
    return XmlError(code)


def select_xml(
    root: etree._Element, path: str, *, namespaces: Mapping[str, str] | None = None
) -> tuple[etree._Element | str, ...]:
    """Evaluate a relative XPath for named elements, attributes or direct text nodes."""
    if len(path) > _MAX_XPATH_LENGTH or _XPATH.fullmatch(path) is None:
        raise XmlError(XmlErrorCode.XPATH)
    try:
        query = etree.XPath(path, namespaces=dict(namespaces or {}), smart_strings=False)
        return tuple(query(root))
    except etree.XPathError:
        raise XmlError(XmlErrorCode.XPATH) from None


def serialize_xml(root: etree._Element) -> bytes:
    """Serialize a generated or parsed XML element as an independent UTF-8 document."""
    _check_doctype(root)
    return etree.tostring(root, encoding="UTF-8", xml_declaration=True, with_tail=False)


class _LocalSchemas(etree.Resolver):
    def __init__(self, schemas: Mapping[str, bytes]) -> None:
        super().__init__()
        self.schemas = {_SCHEMA_BASE + name: content for name, content in schemas.items()}

    def resolve(
        self, system_url: str | None, public_id: str | None, context: object, /
    ) -> _InputDocument:
        if system_url is None or system_url not in self.schemas:
            raise OSError("Unregistered XML schema reference")
        data = self.schemas[system_url]
        return self.resolve_string(data, context, base_url=system_url)


def compile_xsd(main: str, schemas: Mapping[str, bytes]) -> etree.XMLSchema:
    """Compile trusted XSD bytes using only explicit catalog entries for imports."""
    parser = xml_parser(resolver=_LocalSchemas(schemas), encoding=None)
    try:
        root = etree.fromstring(schemas[main], parser=parser, base_url=_SCHEMA_BASE + main)
        _check_doctype(root)
        return etree.XMLSchema(root)
    except (OSError, KeyError, etree.LxmlError):
        raise XmlError(XmlErrorCode.SCHEMA) from None


@dataclass(frozen=True, slots=True)
class SchematronRules:
    """Compiled trusted XPath 1.0 business rules."""

    _transform: etree.XSLT

    def validate(self, document: etree._Element) -> bool:
        _check_doctype(document)
        try:
            report = self._transform(document)
        except etree.XSLTApplyError:
            raise XmlError(XmlErrorCode.RULES) from None
        return report.find(f".//{_SVRL}failed-assert") is None


def compile_schematron(data: bytes, *, phase: str | None = None) -> SchematronRules:
    """Compile a trusted, standalone ISO Schematron with external XSLT I/O disabled."""
    root = parse_xml(data)
    if (
        root.tag != _SCH + "schema"
        or root.get("queryBinding", "xslt") != "xslt"
        or root.find(f".//{_SCH}include") is not None
        or root.find(f".//{_SCH}extends[@href]") is not None
    ):
        raise XmlError(XmlErrorCode.RULES)
    if (
        phase is not None
        and phase != "#ALL"
        and not any(item.get("id") == phase for item in root.iterchildren(_SCH + "phase"))
    ):
        raise XmlError(XmlErrorCode.RULES)
    try:
        # Use the bundled XSLT1 skeleton without running its external inclusion stage.
        expanded = isoschematron.iso_abstract_expand(root)
        if not isoschematron.schematron_schema_valid(expanded):
            raise XmlError(XmlErrorCode.RULES)
        stylesheet = (
            isoschematron.iso_svrl_for_xslt1(expanded)
            if phase is None
            else isoschematron.iso_svrl_for_xslt1(expanded, phase=etree.XSLT.strparam(phase))
        )
        compiled = etree.fromstring(etree.tostring(stylesheet), parser=xml_parser())
        if (
            compiled.find(_XSLT + "include") is not None
            or compiled.find(_XSLT + "import") is not None
        ):
            raise XmlError(XmlErrorCode.RULES)
        return SchematronRules(
            etree.XSLT(compiled, access_control=etree.XSLTAccessControl.DENY_ALL)
        )
    except (OSError, etree.LxmlError):
        raise XmlError(XmlErrorCode.RULES) from None


class _RecordStream:
    def __init__(self, limits: XmlLimits) -> None:
        self.limits = limits
        self.depth = self.elements = self.bytes_read = 0

    def read_events(
        self, parser: etree.XMLPullParser[etree._Element], chunk_size: int
    ) -> Iterator[etree._Element]:
        for event, node in parser.read_events():
            if event == "start":
                self.depth += 1
                if self.depth == 1:
                    _check_doctype(node)
                    continue
                self.elements += 1
                if (
                    self.depth - 1 > self.limits.max_depth
                    or self.elements > self.limits.max_elements
                ):
                    raise XmlError(XmlErrorCode.LIMIT)
            else:
                self.depth -= 1
                if self.depth == 1:
                    item = deepcopy(node)
                    item.tail = None
                    parent = node.getparent()
                    if parent is not None:
                        while node.getprevious() is not None:
                            del parent[0]
                    node.clear()
                    self.elements = 0
                    self.bytes_read = chunk_size
                    yield item


def iter_xml_children(
    stream: BinaryIO, *, limits: XmlLimits = XmlLimits()
) -> Iterator[etree._Element]:
    """Stream direct children of an XML container without retaining earlier records."""
    parser = etree.XMLPullParser(
        events=("start", "end"),
        no_network=True,
        load_dtd=False,
        resolve_entities=False,
        huge_tree=False,
        remove_comments=True,
        remove_pis=True,
        collect_ids=False,
    )
    parser.resolvers.add(DenyExternal())
    state = _RecordStream(limits)
    try:
        while chunk := stream.read(min(_READ_SIZE, max(1, limits.max_bytes // 4))):
            state.bytes_read += len(chunk)
            if state.bytes_read > limits.max_bytes:
                raise XmlError(XmlErrorCode.LIMIT)
            parser.feed(chunk)
            yield from state.read_events(parser, len(chunk))
        parser.close()
        yield from state.read_events(parser, 0)
    except etree.XMLSyntaxError as exc:
        raise _syntax_error(exc) from None

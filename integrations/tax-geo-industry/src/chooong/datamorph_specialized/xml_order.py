"""Validate and extract orders against a local UBL 2.1 XSD profile."""

from __future__ import annotations

import re
from dataclasses import asdict, dataclass
from datetime import date
from decimal import Decimal
from enum import StrEnum
from functools import cache
from importlib.resources import files
from typing import TYPE_CHECKING, Annotated, Final, Self
from zipfile import BadZipFile, ZipFile

import polars as pl
from chooong.datamorph_specialized._xml import parse_document, xml_parser
from chooong.datamorph_specialized.common import Params, manifest
from lxml import etree
from pydantic import Field, model_validator

from chooong.datamorph.plugins import (
    BatchInput,
    BatchIssue,
    BatchResult,
    PluginBackend,
    PythonBatchPlugin,
)

if TYPE_CHECKING:
    from lxml.etree._docloader import _InputDocument

_DOCUMENT: Final = "document"
_MAX_BYTES: Final = 64 * 1024
_MAX_DEPTH: Final = 32
_MAX_ELEMENTS: Final = 4096
_MAX_LINES: Final = 500
_CHUNK_ROWS: Final = 128
_MAX_ID_LENGTH: Final = 100
_CBC: Final = "{urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2}"
_CAC: Final = "{urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2}"
_ORDER_TAG: Final = "{urn:oasis:names:specification:ubl:schema:xsd:Order-2}Order"
_SCHEMA_BASE: Final = "https://schemas.datamorph.invalid/ubl-2.1/"
_SCHEMA_MAIN: Final = "xsdrt/maindoc/UBL-Order-2.1.xsd"
_DATE: Final = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_QUANTITY: Final = re.compile(r"[0-9]{1,15}(?:\.[0-9]{1,3})?")
_UNIT: Final = re.compile(r"[A-Z0-9]{1,3}")


class _IssueCode(StrEnum):
    SYNTAX = "XML_SYNTAX_INVALID"
    PROFILE = "XML_PROFILE_MISMATCH"
    SCHEMA = "XML_SCHEMA_INVALID"
    REQUIRED = "XML_FIELD_REQUIRED"
    AMBIGUOUS = "XML_FIELD_AMBIGUOUS"
    LIMIT = "XML_LIMIT_EXCEEDED"


_PARSE_ISSUES: Final = (
    BatchIssue(_IssueCode.SYNTAX, "XML document is malformed or contains a forbidden declaration"),
    BatchIssue(_IssueCode.PROFILE, "XML root, namespace or UBL version does not match the profile"),
    BatchIssue(
        _IssueCode.SCHEMA, "XML document does not conform to the configured UBL order profile"
    ),
    BatchIssue(_IssueCode.LIMIT, "XML document exceeds a profile size or structure limit"),
)
_EXTRACT_ISSUES: Final = (
    *_PARSE_ISSUES,
    BatchIssue(_IssueCode.REQUIRED, "A required XML extraction field is missing or blank"),
    BatchIssue(_IssueCode.AMBIGUOUS, "An XML extraction field or order line ID is repeated"),
)


class _Profile(StrEnum):
    UBL_ORDER_2_1 = "ubl_order_2_1"


class _SchemaCatalog(etree.Resolver):
    def __init__(self, archive: ZipFile) -> None:
        super().__init__()
        self._archive = archive
        self._allowed = frozenset(_SCHEMA_BASE + name for name in archive.namelist())

    def resolve(
        self, system_url: str | None, public_id: str | None, context: object, /
    ) -> _InputDocument:
        if system_url is None or system_url not in self._allowed:
            raise OSError("Unknown reference in the bundled UBL schema catalog")
        data = self._archive.read(system_url.removeprefix(_SCHEMA_BASE))
        return self.resolve_string(data, context, base_url=system_url)


@cache
def _order_schema() -> etree.XMLSchema:
    asset = files("chooong.datamorph_specialized").joinpath("ubl_order_2_1.zip")
    with asset.open("rb") as stream, ZipFile(stream) as archive:
        root = etree.fromstring(
            archive.read(_SCHEMA_MAIN),
            parser=xml_parser(resolver=_SchemaCatalog(archive)),
            base_url=_SCHEMA_BASE + _SCHEMA_MAIN,
        )
        return etree.XMLSchema(root)


class _OrderParams(Params):
    profile: Annotated[_Profile, Field(strict=False)]
    max_document_bytes: Annotated[int, Field(ge=1, le=_MAX_BYTES)] = _MAX_BYTES
    max_depth: Annotated[int, Field(ge=1, le=_MAX_DEPTH)] = _MAX_DEPTH
    max_elements: Annotated[int, Field(ge=1, le=_MAX_ELEMENTS)] = _MAX_ELEMENTS
    max_lines: Annotated[int, Field(ge=1, le=_MAX_LINES)] = _MAX_LINES

    @model_validator(mode="after")
    def prepare_schema(self) -> Self:
        # Fail before a run if the installed schema catalog is broken or missing.
        try:
            _order_schema()
        except (OSError, BadZipFile, KeyError, etree.LxmlError) as exc:
            raise ValueError("Cannot load the installed UBL 2.1 order schema") from exc
        return self


class _InvalidDocument(Exception):
    def __init__(self, code: _IssueCode) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True, slots=True)
class _Line:
    line_id: str
    seller_item_id: str
    quantity: Decimal
    unit: str | None


@dataclass(frozen=True, slots=True)
class _Order:
    order_id: str
    issue_date: date
    lines: tuple[_Line, ...]


_ORDER_DTYPE: Final = pl.Struct(
    {
        "order_id": pl.String(),
        "issue_date": pl.Date(),
        "lines": pl.List(
            pl.Struct(
                {
                    "line_id": pl.String(),
                    "seller_item_id": pl.String(),
                    "quantity": pl.Decimal(18, 3),
                    "unit": pl.String(),
                }
            )
        ),
    }
)


def _profile_root(document: str, params: _OrderParams) -> etree._Element:
    try:
        root = parse_document(document.encode("utf-8"))
    except etree.XMLSyntaxError as exc:
        if exc.code == etree.ErrorTypes.ERR_RESOURCE_LIMIT:
            raise _InvalidDocument(_IssueCode.LIMIT) from None
        raise _InvalidDocument(_IssueCode.SYNTAX) from None
    except (ValueError, OSError):
        raise _InvalidDocument(_IssueCode.SYNTAX) from None
    if root.tag != _ORDER_TAG:
        raise _InvalidDocument(_IssueCode.PROFILE)
    version = root.findtext(_CBC + "UBLVersionID")
    if version is not None and version != "2.1":
        raise _InvalidDocument(_IssueCode.PROFILE)
    depth = elements = 0
    for event, _element in etree.iterwalk(root, events=("start", "end")):
        if event == "start":
            depth += 1
            elements += 1
            if depth > params.max_depth or elements > params.max_elements:
                raise _InvalidDocument(_IssueCode.LIMIT)
        else:
            depth -= 1
    if len(root.findall(_CAC + "OrderLine")) > params.max_lines:
        raise _InvalidDocument(_IssueCode.LIMIT)
    return root


def _required(parent: etree._Element, tag: str) -> etree._Element:
    children = parent.findall(tag)
    if not children:
        raise _InvalidDocument(_IssueCode.REQUIRED)
    if len(children) > 1:
        raise _InvalidDocument(_IssueCode.AMBIGUOUS)
    return children[0]


def _text(element: etree._Element) -> str:
    value = element.text
    if value is None or not value.strip():
        raise _InvalidDocument(_IssueCode.REQUIRED)
    return value


def _identifier(element: etree._Element) -> str:
    value = _text(element)
    if len(value) > _MAX_ID_LENGTH or value != value.strip():
        raise _InvalidDocument(_IssueCode.SCHEMA)
    return value


def _extract_line(order_line: etree._Element) -> _Line:
    item_line = _required(order_line, _CAC + "LineItem")
    line_id = _identifier(_required(item_line, _CBC + "ID"))
    quantity_node = _required(item_line, _CBC + "Quantity")
    quantity = _text(quantity_node)
    unit = quantity_node.get("unitCode")
    if not _QUANTITY.fullmatch(quantity) or (amount := Decimal(quantity)) <= 0:
        raise _InvalidDocument(_IssueCode.SCHEMA)
    if unit is not None and _UNIT.fullmatch(unit) is None:
        raise _InvalidDocument(_IssueCode.SCHEMA)
    item = _required(item_line, _CAC + "Item")
    seller = _required(item, _CAC + "SellersItemIdentification")
    return _Line(line_id, _identifier(_required(seller, _CBC + "ID")), amount, unit)


def _extract_order(root: etree._Element) -> _Order:
    order_id = _identifier(_required(root, _CBC + "ID"))
    issue_date = _text(_required(root, _CBC + "IssueDate"))
    if not _DATE.fullmatch(issue_date):
        raise _InvalidDocument(_IssueCode.SCHEMA)
    try:
        parsed_date = date.fromisoformat(issue_date)
    except ValueError:
        raise _InvalidDocument(_IssueCode.SCHEMA) from None
    lines = tuple(_extract_line(line) for line in root.iterchildren(_CAC + "OrderLine"))
    if not lines:
        raise _InvalidDocument(_IssueCode.REQUIRED)
    if len({line.line_id for line in lines}) != len(lines):
        raise _InvalidDocument(_IssueCode.AMBIGUOUS)
    return _Order(order_id, parsed_date, lines)


def _process(batch: BatchInput, params: _OrderParams, *, extract: bool) -> BatchResult:
    messages = batch.frame[_DOCUMENT]
    oversized = (messages.str.len_bytes() > params.max_document_bytes).fill_null(False)
    messages = messages.set(oversized, None)
    failures: list[_IssueCode | None] = []
    chunks: list[pl.Series] = []
    schema = _order_schema()
    for offset in range(0, len(messages), _CHUNK_ROWS):
        rows: list[dict[str, object] | None] = []
        window = messages.slice(offset, _CHUNK_ROWS)
        too_large = oversized.slice(offset, _CHUNK_ROWS)
        for document, exceeds_limit in zip(window, too_large, strict=True):
            if document is None:
                rows.append(None)
                failures.append(_IssueCode.LIMIT if exceeds_limit else None)
                continue
            try:
                root = _profile_root(document, params)
                order = _extract_order(root) if extract else None
                if not schema.validate(root):
                    raise _InvalidDocument(_IssueCode.SCHEMA)
            except _InvalidDocument as exc:
                failures.append(exc.code)
                rows.append(None)
            else:
                failures.append(None)
                rows.append(asdict(order) if order is not None else None)
        if extract:
            chunks.append(pl.Series(rows, dtype=_ORDER_DTYPE))
    issues = _EXTRACT_ISSUES if extract else _PARSE_ISSUES
    masks = tuple(
        pl.Series([code == issue.code for code in failures], dtype=pl.Boolean()) for issue in issues
    )
    value = (
        pl.concat(chunks)
        if extract
        else messages.set(
            pl.Series([code is not None for code in failures], dtype=pl.Boolean()), None
        )
    )
    return BatchResult(batch.row_ids, value, masks)


def _validate(batch: BatchInput, params: _OrderParams) -> BatchResult:
    return _process(batch, params, extract=False)


def _extract(batch: BatchInput, params: _OrderParams) -> BatchResult:
    return _process(batch, params, extract=True)


XML_VALIDATE = PythonBatchPlugin(
    manifest(
        "industry.xml.validate",
        _OrderParams,
        (_DOCUMENT,),
        pl.String(),
        backend=PluginBackend.PYTHON_BATCH,
    ),
    pl.String(),
    _validate,
    _PARSE_ISSUES,
)
XML_EXTRACT = PythonBatchPlugin(
    manifest(
        "industry.xml.extract",
        _OrderParams,
        (_DOCUMENT,),
        pl.String(),
        backend=PluginBackend.PYTHON_BATCH,
    ),
    _ORDER_DTYPE,
    _extract,
    _EXTRACT_ISSUES,
)

"""Offline validation against the normative OASIS UBL 2.1 document schemas."""

from __future__ import annotations

from dataclasses import dataclass
from functools import cache, lru_cache
from importlib.resources import files
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Final
from zipfile import ZipFile

from lxml import etree

from chooong.datamorph_specialized.xml_validation import xml_parser

if TYPE_CHECKING:
    from lxml.etree._docloader import _InputDocument

UBL_VERSION: Final = "2.1"
_DOCUMENT_TYPE_COUNT: Final = 65
CBC: Final = "{urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2}"
_ORDER: Final = "{urn:oasis:names:specification:ubl:schema:xsd:Order-2}Order"
_SCHEMA_BASE: Final = "https://schemas.datamorph.invalid/ubl-2.1/"
_ARCHIVE = files("chooong.datamorph_specialized").joinpath("ubl_2_1.zip")


@dataclass(frozen=True, slots=True)
class UblDocumentType:
    """One document root and its normative schema location in the catalog."""

    root: str
    schema_path: str


@cache
def ubl_document_types() -> tuple[UblDocumentType, ...]:
    """List the supported UBL 2.1 document types by expanded root name."""
    with _ARCHIVE.open("rb") as stream, ZipFile(stream) as archive:
        paths = sorted(
            name for name in archive.namelist() if PurePosixPath(name).match("xsd/maindoc/*.xsd")
        )
    types = tuple(_document_type(path) for path in paths)
    if len(types) != _DOCUMENT_TYPE_COUNT or len({document.root for document in types}) != len(
        types
    ):
        raise ValueError("Incomplete UBL 2.1 schema catalog")
    return types


def _document_type(path: str) -> UblDocumentType:
    name = PurePosixPath(path).name.removeprefix("UBL-").removesuffix("-2.1.xsd")
    namespace = "urn:oasis:names:specification:ubl:schema:xsd:" + name + "-2"
    return UblDocumentType(f"{{{namespace}}}{name}", path)


class _SchemaResolver(etree.Resolver):
    def __init__(self, archive: ZipFile) -> None:
        super().__init__()
        self.archive = archive
        self.allowed = frozenset(_SCHEMA_BASE + name for name in archive.namelist())

    def resolve(
        self, system_url: str | None, public_id: str | None, context: object, /
    ) -> _InputDocument:
        if system_url is None or system_url not in self.allowed:
            raise OSError("Unknown reference in the bundled UBL schema catalog")
        data = self.archive.read(system_url.removeprefix(_SCHEMA_BASE))
        return self.resolve_string(data, context, base_url=system_url)


@cache
def _schema_paths() -> dict[str, str]:
    return {entry.root: entry.schema_path for entry in ubl_document_types()}


@lru_cache(maxsize=8)
def _load_schema(path: str) -> etree.XMLSchema:
    with _ARCHIVE.open("rb") as stream, ZipFile(stream) as archive:
        root = etree.fromstring(
            archive.read(path),
            parser=xml_parser(resolver=_SchemaResolver(archive)),
            base_url=_SCHEMA_BASE + path,
        )
        return etree.XMLSchema(root)


def ubl_schema(root: str | bytes | bytearray | etree.QName) -> etree.XMLSchema | None:
    """Select the schema by expanded XML root name."""
    path = _schema_paths().get(root) if isinstance(root, str) else None
    return _load_schema(path) if path is not None else None


def order_schema() -> etree.XMLSchema:
    return _load_schema(_schema_paths()[_ORDER])

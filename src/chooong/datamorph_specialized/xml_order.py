"""Validate and extract orders against a local UBL 2.1 XSD profile."""

from __future__ import annotations

import re
from dataclasses import asdict, dataclass
from datetime import date
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Final, Self
from zipfile import BadZipFile

import polars as pl
from lxml import etree
from pydantic import Field, model_validator

from chooong.datamorph.plugins import (
    BatchInput,
    BatchIssue,
    BatchResult,
    PluginBackend,
    PythonBatchPlugin,
)
from chooong.datamorph_specialized.common import Params, manifest
from chooong.datamorph_specialized.ubl import (
    CBC,
    UBL_VERSION,
    order_schema,
    ubl_document_types,
    ubl_schema,
)
from chooong.datamorph_specialized.xml_validation import parse_document

DOCUMENT: Final = "document"
MAX_BYTES: Final = 64 * 1024
MAX_DEPTH: Final = 32
MAX_ELEMENTS: Final = 4096
MAX_LINES: Final = 500
CHUNK_ROWS: Final = 128
MAX_ID_LENGTH: Final = 100
CAC: Final = "{urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2}"
ORDER_TAG: Final = "{urn:oasis:names:specification:ubl:schema:xsd:Order-2}Order"
DATE: Final = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
QUANTITY: Final = re.compile(r"[0-9]{1,15}(?:\.[0-9]{1,3})?")
UNIT: Final = re.compile(r"[A-Z0-9]{1,3}")


class IssueCode(StrEnum):
    SYNTAX = "XML_SYNTAX_INVALID"
    PROFILE = "XML_PROFILE_MISMATCH"
    SCHEMA = "XML_SCHEMA_INVALID"
    REQUIRED = "XML_FIELD_REQUIRED"
    AMBIGUOUS = "XML_FIELD_AMBIGUOUS"
    LIMIT = "XML_LIMIT_EXCEEDED"


PARSE_ISSUES: Final = (
    BatchIssue(IssueCode.SYNTAX, "XML document is malformed or contains a forbidden declaration"),
    BatchIssue(IssueCode.PROFILE, "XML root, namespace or UBL version does not match the profile"),
    BatchIssue(IssueCode.SCHEMA, "XML document does not conform to the configured UBL schema"),
    BatchIssue(IssueCode.LIMIT, "XML document exceeds a profile size or structure limit"),
)
EXTRACT_ISSUES: Final = (
    *PARSE_ISSUES,
    BatchIssue(IssueCode.REQUIRED, "A required XML extraction field is missing or blank"),
    BatchIssue(IssueCode.AMBIGUOUS, "An XML extraction field or order line ID is repeated"),
)


class OrderProfile(StrEnum):
    UBL_ORDER_2_1 = "ubl_order_2_1"


class ValidationProfile(StrEnum):
    UBL_ORDER_2_1 = "ubl_order_2_1"
    UBL_2_1 = "ubl_2_1"


class Limits(Params):
    max_document_bytes: Annotated[int, Field(ge=1, le=MAX_BYTES)] = MAX_BYTES
    max_depth: Annotated[int, Field(ge=1, le=MAX_DEPTH)] = MAX_DEPTH
    max_elements: Annotated[int, Field(ge=1, le=MAX_ELEMENTS)] = MAX_ELEMENTS
    max_lines: Annotated[int, Field(ge=1, le=MAX_LINES)] = MAX_LINES


class ValidationParams(Limits):
    profile: Annotated[ValidationProfile, Field(strict=False)]

    @model_validator(mode="after")
    def prepare_catalog(self) -> Self:
        try:
            ubl_document_types()
            if self.profile is ValidationProfile.UBL_ORDER_2_1:
                order_schema()
        except (OSError, BadZipFile, KeyError, etree.LxmlError) as exc:
            raise ValueError("Cannot load the installed UBL 2.1 schema catalog") from exc
        return self


class OrderParams(Limits):
    profile: Annotated[OrderProfile, Field(strict=False)]

    @model_validator(mode="after")
    def prepare_schema(self) -> Self:
        try:
            order_schema()
        except (OSError, BadZipFile, KeyError, etree.LxmlError) as exc:
            raise ValueError("Cannot load the installed UBL 2.1 order schema") from exc
        return self


class InvalidDocument(Exception):
    def __init__(self, code: IssueCode) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True, slots=True)
class Line:
    line_id: str
    seller_item_id: str
    quantity: Decimal
    unit: str | None


@dataclass(frozen=True, slots=True)
class Order:
    order_id: str
    issue_date: date
    lines: tuple[Line, ...]


ORDER_DTYPE: Final = pl.Struct(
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


def profile_root(document: str, params: Limits) -> etree._Element:
    try:
        root = parse_document(document.encode("utf-8"))
    except etree.XMLSyntaxError as exc:
        if exc.code == etree.ErrorTypes.ERR_RESOURCE_LIMIT:
            raise InvalidDocument(IssueCode.LIMIT) from None
        raise InvalidDocument(IssueCode.SYNTAX) from None
    except (ValueError, OSError):
        raise InvalidDocument(IssueCode.SYNTAX) from None
    version = root.findtext(CBC + "UBLVersionID")
    if version is not None and version != UBL_VERSION:
        raise InvalidDocument(IssueCode.PROFILE)
    depth = elements = 0
    for event, element in etree.iterwalk(root, events=("start", "end")):
        if event == "start":
            depth += 1
            elements += 1
            if depth > params.max_depth or elements > params.max_elements:
                raise InvalidDocument(IssueCode.LIMIT)
        else:
            depth -= 1
    if len(root.findall(CAC + "OrderLine")) > params.max_lines:
        raise InvalidDocument(IssueCode.LIMIT)
    return root


def required(parent: etree._Element, tag: str) -> etree._Element:
    children = parent.findall(tag)
    if not children:
        raise InvalidDocument(IssueCode.REQUIRED)
    if len(children) > 1:
        raise InvalidDocument(IssueCode.AMBIGUOUS)
    return children[0]


def text(element: etree._Element) -> str:
    value = element.text
    if value is None or not value.strip():
        raise InvalidDocument(IssueCode.REQUIRED)
    return value


def identifier(element: etree._Element) -> str:
    value = text(element)
    if len(value) > MAX_ID_LENGTH or value != value.strip():
        raise InvalidDocument(IssueCode.SCHEMA)
    return value


def extract_line(order_line: etree._Element) -> Line:
    item_line = required(order_line, CAC + "LineItem")
    line_id = identifier(required(item_line, CBC + "ID"))
    quantity_node = required(item_line, CBC + "Quantity")
    quantity = text(quantity_node)
    unit = quantity_node.get("unitCode")
    if not QUANTITY.fullmatch(quantity) or (amount := Decimal(quantity)) <= 0:
        raise InvalidDocument(IssueCode.SCHEMA)
    if unit is not None and UNIT.fullmatch(unit) is None:
        raise InvalidDocument(IssueCode.SCHEMA)
    item = required(item_line, CAC + "Item")
    seller = required(item, CAC + "SellersItemIdentification")
    return Line(line_id, identifier(required(seller, CBC + "ID")), amount, unit)


def extract_order(root: etree._Element) -> Order:
    order_id = identifier(required(root, CBC + "ID"))
    issue_date = text(required(root, CBC + "IssueDate"))
    if not DATE.fullmatch(issue_date):
        raise InvalidDocument(IssueCode.SCHEMA)
    try:
        parsed_date = date.fromisoformat(issue_date)
    except ValueError:
        raise InvalidDocument(IssueCode.SCHEMA) from None
    lines = tuple(extract_line(line) for line in root.iterchildren(CAC + "OrderLine"))
    if not lines:
        raise InvalidDocument(IssueCode.REQUIRED)
    if len({line.line_id for line in lines}) != len(lines):
        raise InvalidDocument(IssueCode.AMBIGUOUS)
    return Order(order_id, parsed_date, lines)


def process(batch: BatchInput, params: OrderParams | ValidationParams) -> BatchResult:
    extract = isinstance(params, OrderParams)
    messages = batch.frame[DOCUMENT]
    oversized = (messages.str.len_bytes() > params.max_document_bytes).fill_null(False)
    messages = messages.set(oversized, None)
    failures: list[IssueCode | None] = []
    chunks: list[pl.Series] = []
    order_only = extract or params.profile == ValidationProfile.UBL_ORDER_2_1
    schema = order_schema() if order_only else None
    for offset in range(0, len(messages), CHUNK_ROWS):
        rows: list[dict[str, object] | None] = []
        window = messages.slice(offset, CHUNK_ROWS)
        too_large = oversized.slice(offset, CHUNK_ROWS)
        for document, exceeds_limit in zip(window, too_large, strict=True):
            if document is None:
                rows.append(None)
                failures.append(IssueCode.LIMIT if exceeds_limit else None)
                continue
            try:
                root = profile_root(document, params)
                selected = schema if order_only else ubl_schema(root.tag)
                if selected is None or (order_only and root.tag != ORDER_TAG):
                    raise InvalidDocument(IssueCode.PROFILE)
                order = extract_order(root) if extract else None
                if not selected.validate(root):
                    raise InvalidDocument(IssueCode.SCHEMA)
            except InvalidDocument as exc:
                failures.append(exc.code)
                rows.append(None)
            else:
                failures.append(None)
                rows.append(asdict(order) if order is not None else None)
        if extract:
            chunks.append(pl.Series(rows, dtype=ORDER_DTYPE))
    issues = EXTRACT_ISSUES if extract else PARSE_ISSUES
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


XML_VALIDATE = PythonBatchPlugin(
    manifest(
        "industry.xml.validate",
        ValidationParams,
        (DOCUMENT,),
        pl.String(),
        backend=PluginBackend.PYTHON_BATCH,
    ),
    pl.String(),
    process,
    PARSE_ISSUES,
)
XML_EXTRACT = PythonBatchPlugin(
    manifest(
        "industry.xml.extract",
        OrderParams,
        (DOCUMENT,),
        pl.String(),
        backend=PluginBackend.PYTHON_BATCH,
    ),
    ORDER_DTYPE,
    process,
    EXTRACT_ISSUES,
)

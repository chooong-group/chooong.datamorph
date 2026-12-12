"""Parse one purchase order in the DataMorph ORDERS D.96A profile."""

import re
from collections.abc import Iterator
from dataclasses import asdict, dataclass
from datetime import date
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Final

import polars as pl
from chooong.datamorph_specialized.common import Params, manifest
from pydantic import Field

from chooong.datamorph.plugins import (
    BatchInput,
    BatchIssue,
    BatchResult,
    PluginBackend,
    PythonBatchPlugin,
)

MESSAGE: Final = "message"
MAX_BYTES: Final = 64 * 1024
MAX_LINES: Final = 500
PYTHON_CHUNK_ROWS: Final = 128
UNA_LENGTH: Final = 9
MINIMUM_CHAR: Final = " "
MAXIMUM_CHAR: Final = "~"
TAG: Final = re.compile(r"[A-Z]{3}")
DATE: Final = re.compile(r"[0-9]{8}")
LINE_NUMBER: Final = re.compile(r"[0-9]{1,6}")
COUNT: Final = re.compile(r"[0-9]{1,10}")
UNIT: Final = re.compile(r"[A-Z0-9]{1,3}")
QUANTITY: Final = {
    ".": re.compile(r"[0-9]{1,15}(?:\.[0-9]{1,3})?"),
    ",": re.compile(r"[0-9]{1,15}(?:,[0-9]{1,3})?"),
}
ITEM_QUALIFIERS: Final = frozenset({"BP", "SA", "EN"})


class IssueCode(StrEnum):
    SYNTAX = "EDI_SYNTAX_INVALID"
    PROFILE = "EDI_PROFILE_UNSUPPORTED"
    SEGMENT = "EDI_SEGMENT_INVALID"
    LIMIT = "EDI_LIMIT_EXCEEDED"


ISSUES: Final = (
    BatchIssue(IssueCode.SYNTAX, "EDIFACT message has invalid syntax or envelope"),
    BatchIssue(IssueCode.PROFILE, "EDIFACT message falls outside the configured ORDERS profile"),
    BatchIssue(IssueCode.SEGMENT, "EDIFACT segment is missing, repeated or invalid"),
    BatchIssue(IssueCode.LIMIT, "EDIFACT message exceeds the configured byte or line limit"),
)


class Tag(StrEnum):
    HEADER = "UNH"
    DOCUMENT = "BGM"
    DATE = "DTM"
    LINE = "LIN"
    QUANTITY = "QTY"
    SUMMARY = "UNS"
    COUNT = "CNT"
    TRAILER = "UNT"


class Profile(StrEnum):
    D96A_BASIC = "d96a_basic"


class OrdersParams(Params):
    profile: Annotated[Profile, Field(strict=False)]
    max_message_bytes: Annotated[int, Field(ge=1, le=MAX_BYTES)] = MAX_BYTES
    max_lines: Annotated[int, Field(ge=1, le=MAX_LINES)] = MAX_LINES


class InvalidMessage(Exception):
    def __init__(self, code: IssueCode) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True, slots=True)
class ServiceChars:
    component: str = ":"
    element: str = "+"
    decimal: str = "."
    release: str = "?"
    terminator: str = "'"

    def separators(self) -> frozenset[str]:
        return frozenset({self.component, self.element, self.terminator})


@dataclass(frozen=True, slots=True)
class Segment:
    tag: Tag
    elements: tuple[tuple[str, ...], ...]

    def simple(self, index: int, max_length: int) -> str:
        element = self.elements[index]
        if len(element) != 1 or not identifier(element[0], max_length):
            raise InvalidMessage(IssueCode.SEGMENT)
        return element[0]


@dataclass(frozen=True, slots=True)
class OrderLine:
    line_number: int
    item_code: str
    item_qualifier: str
    quantity: Decimal
    unit: str | None


@dataclass(frozen=True, slots=True)
class Quantity:
    value: Decimal
    unit: str | None


@dataclass(frozen=True, slots=True)
class Order:
    message_reference: str
    order_number: str
    order_date: date
    lines: tuple[OrderLine, ...]


LINE_DTYPE: Final = pl.Struct(
    {
        "line_number": pl.UInt32(),
        "item_code": pl.String(),
        "item_qualifier": pl.String(),
        "quantity": pl.Decimal(18, 3),
        "unit": pl.String(),
    }
)
ORDER_DTYPE: Final = pl.Struct(
    {
        "message_reference": pl.String(),
        "order_number": pl.String(),
        "order_date": pl.Date(),
        "lines": pl.List(LINE_DTYPE),
    }
)


def identifier(value: str, max_length: int) -> bool:
    return 0 < len(value) <= max_length and value == value.strip()


def service_chars(message: str) -> ServiceChars:
    chars = message[3:UNA_LENGTH]
    if len(chars) != UNA_LENGTH - 3:
        raise InvalidMessage(IssueCode.SYNTAX)
    component, element, decimal, release, reserved, terminator = tuple(chars)
    if (
        reserved != " "
        or decimal not in QUANTITY
        or len(set(chars)) != len(chars)
        or any(not (MINIMUM_CHAR <= char <= MAXIMUM_CHAR) or char.isalnum() for char in chars)
    ):
        raise InvalidMessage(IssueCode.SYNTAX)
    return ServiceChars(component, element, decimal, release, terminator)


def segment(elements: list[tuple[str, ...]]) -> Segment:
    header, *fields = elements
    if len(header) != 1 or TAG.fullmatch(header[0]) is None:
        raise InvalidMessage(IssueCode.SYNTAX)
    try:
        tag = Tag(header[0])
    except ValueError:
        raise InvalidMessage(IssueCode.PROFILE) from None
    return Segment(tag, tuple(fields))


def read_segments(message: str, chars: ServiceChars) -> Iterator[Segment]:
    token: list[str] = []
    components: list[str] = []
    elements: list[tuple[str, ...]] = []
    separators = chars.separators()
    escapable = separators | {chars.release}
    characters = iter(message)
    for char in characters:
        if char == chars.release:
            literal = next(characters, None)
            if literal is None or literal not in escapable:
                raise InvalidMessage(IssueCode.SYNTAX)
            token.append(literal)
        elif char in separators:
            components.append("".join(token))
            token.clear()
            if char != chars.component:
                elements.append(tuple(components))
                components.clear()
            if char == chars.terminator:
                yield segment(elements)
                elements.clear()
        elif MINIMUM_CHAR <= char <= MAXIMUM_CHAR:
            token.append(char)
        elif char not in "\r\n" or token or components or elements:
            raise InvalidMessage(IssueCode.SYNTAX)
    if token or components or elements:
        raise InvalidMessage(IssueCode.SYNTAX)


def expect(segments: Iterator[Segment], tag: Tag, length: int) -> Segment:
    segment = next(segments, None)
    if segment is None or segment.tag is not tag or len(segment.elements) != length:
        raise InvalidMessage(IssueCode.SEGMENT)
    return segment


def header(segments: Iterator[Segment]) -> str:
    segment = expect(segments, Tag.HEADER, 2)
    if segment.elements[1] != ("ORDERS", "D", "96A", "UN"):
        raise InvalidMessage(IssueCode.PROFILE)
    return segment.simple(0, 14)


def order_number(segments: Iterator[Segment]) -> str:
    segment = expect(segments, Tag.DOCUMENT, 3)
    if segment.elements[0] != ("220",) or segment.elements[2] != ("9",):
        raise InvalidMessage(IssueCode.PROFILE)
    return segment.simple(1, 35)


def order_date(segments: Iterator[Segment]) -> date:
    (fields,) = expect(segments, Tag.DATE, 1).elements
    match fields:
        case "137", text, "102" if DATE.fullmatch(text):
            pass
        case _:
            raise InvalidMessage(IssueCode.SEGMENT)
    try:
        return date(int(text[:4]), int(text[4:6]), int(text[6:]))
    except ValueError:
        raise InvalidMessage(IssueCode.SEGMENT) from None


def parse_quantity(segment: Segment, decimal: str) -> Quantity:
    (fields,) = segment.elements
    units: str | None
    match fields:
        case "21", number, unit if UNIT.fullmatch(unit):
            units = unit
        case "21", number:
            units = None
        case _:
            raise InvalidMessage(IssueCode.SEGMENT)
    if not QUANTITY[decimal].fullmatch(number):
        raise InvalidMessage(IssueCode.SEGMENT)
    quantity = Decimal(number.replace(decimal, "."))
    if quantity <= 0:
        raise InvalidMessage(IssueCode.SEGMENT)
    return Quantity(quantity, units)


def read_line(segment: Segment, qty: Segment, decimal: str) -> OrderLine:
    match segment.elements:
        case ((line,), ("",), (item, qualifier)):
            pass
        case _:
            raise InvalidMessage(IssueCode.SEGMENT)
    if (
        not LINE_NUMBER.fullmatch(line)
        or int(line) == 0
        or not identifier(item, 35)
        or qualifier not in ITEM_QUALIFIERS
    ):
        raise InvalidMessage(IssueCode.SEGMENT)
    quantity = parse_quantity(qty, decimal)
    return OrderLine(int(line), item, qualifier, quantity.value, quantity.unit)


def read_lines(
    segments: Iterator[Segment], chars: ServiceChars, limit: int
) -> tuple[OrderLine, ...]:
    lines: list[OrderLine] = []
    line_numbers: set[int] = set()
    for segment in segments:
        if segment.tag is Tag.SUMMARY:
            if lines and segment.elements == (("S",),):
                return tuple(lines)
            break
        if segment.tag is not Tag.LINE:
            break
        if len(lines) == limit:
            raise InvalidMessage(IssueCode.LIMIT)
        line = read_line(segment, expect(segments, Tag.QUANTITY, 1), chars.decimal)
        if line.line_number in line_numbers:
            raise InvalidMessage(IssueCode.SEGMENT)
        line_numbers.add(line.line_number)
        lines.append(line)
    raise InvalidMessage(IssueCode.SEGMENT)


def verify_trailer(segments: Iterator[Segment], reference: str, lines: int) -> None:
    trailer = next(segments, None)
    count = 5 + 2 * lines  # UNH, BGM, DTM, UNS and UNT plus a LIN/QTY pair per line.
    if trailer is not None and trailer.tag is Tag.COUNT:
        if trailer.elements != (("2", str(lines)),):
            raise InvalidMessage(IssueCode.SEGMENT)
        count += 1
        trailer = next(segments, None)
    if trailer is None or trailer.tag is not Tag.TRAILER:
        raise InvalidMessage(IssueCode.SYNTAX)
    match trailer.elements:
        case ((raw_count,), (raw_reference,)):
            pass
        case _:
            raise InvalidMessage(IssueCode.SYNTAX)
    if (
        not COUNT.fullmatch(raw_count)
        or int(raw_count) != count
        or raw_reference != reference
        or next(segments, None) is not None
    ):
        raise InvalidMessage(IssueCode.SYNTAX)


def parse(message: str, params: OrdersParams) -> Order:
    if not message or not message.isascii():
        raise InvalidMessage(IssueCode.SYNTAX)
    chars = ServiceChars()
    if message.startswith("UNA"):
        chars = service_chars(message)
        message = message[UNA_LENGTH:]
    segments = read_segments(message, chars)
    reference = header(segments)
    number = order_number(segments)
    when = order_date(segments)
    lines = read_lines(segments, chars, params.max_lines)
    verify_trailer(segments, reference, len(lines))
    return Order(reference, number, when, lines)


def parse_chunk(
    messages: pl.Series,
    oversized: pl.Series,
    params: OrdersParams,
    failures: list[IssueCode | None],
) -> pl.Series:
    rows: list[dict[str, object] | None] = []
    for message, exceeds_limit in zip(messages, oversized, strict=True):
        if exceeds_limit:
            rows.append(None)
            failures.append(IssueCode.LIMIT)
            continue
        try:
            rows.append(asdict(parse(message, params)) if message is not None else None)
        except InvalidMessage as exc:
            rows.append(None)
            failures.append(exc.code)
        else:
            failures.append(None)
    return pl.Series(rows, dtype=ORDER_DTYPE)


def parse_batch(batch: BatchInput, params: OrdersParams) -> BatchResult:
    messages = batch.frame[MESSAGE]
    oversized = (messages.str.len_bytes() > params.max_message_bytes).fill_null(False)
    # Exclude oversized strings before copying input to Python.
    messages = messages.set(oversized, None)
    values = pl.Series(dtype=ORDER_DTYPE)
    failures: list[IssueCode | None] = []
    for offset in range(0, len(messages), PYTHON_CHUNK_ROWS):
        message_chunk = messages.slice(offset, PYTHON_CHUNK_ROWS)
        limit_chunk = oversized.slice(offset, PYTHON_CHUNK_ROWS)
        values.append(parse_chunk(message_chunk, limit_chunk, params, failures))
    masks = tuple(
        pl.Series([failure == issue.code for failure in failures], dtype=pl.Boolean())
        for issue in ISSUES
    )
    return BatchResult(batch.row_ids, values, masks)


ORDERS_PARSE = PythonBatchPlugin(
    manifest(
        "industry.edifact.orders.parse",
        OrdersParams,
        (MESSAGE,),
        pl.String(),
        backend=PluginBackend.PYTHON_BATCH,
    ),
    ORDER_DTYPE,
    parse_batch,
    ISSUES,
)

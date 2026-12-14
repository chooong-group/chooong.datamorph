"""Parse one purchase order in the DataMorph ORDERS D.96A profile."""

import re
from collections.abc import Iterator
from dataclasses import asdict, dataclass
from datetime import date
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Final

import polars as pl
from pydantic import Field

from chooong.datamorph.plugins import (
    BatchInput,
    BatchIssue,
    BatchResult,
    PluginBackend,
    PythonBatchPlugin,
)
from chooong.datamorph_specialized.common import Params, manifest
from chooong.datamorph_specialized.edifact import (
    EdifactError,
    Message,
    Segment,
    ServiceChars,
    read_message,
    read_segments,
)
from chooong.datamorph_specialized.edifact_directory import (
    DirectoryError,
    SegmentGroup,
    SegmentUse,
    validate_structure,
)
from chooong.datamorph_specialized.edifact_semantics import calendar_date, mismatched_control_total

MESSAGE: Final = "message"
MAX_BYTES: Final = 64 * 1024
MAX_LINES: Final = 500
PYTHON_CHUNK_ROWS: Final = 128
UNA_LENGTH: Final = 9
LINE_NUMBER: Final = re.compile(r"[0-9]{1,6}")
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


ORDERS_TAGS: Final = frozenset(Tag)
D96A_BASIC_STRUCTURE: Final = (
    SegmentUse(Tag.HEADER, 1, 1),
    SegmentUse(Tag.DOCUMENT, 1, 1),
    SegmentUse(Tag.DATE, 1, 1),
    SegmentGroup(1, 1, MAX_LINES, (SegmentUse(Tag.LINE, 1, 1), SegmentUse(Tag.QUANTITY, 1, 1))),
    SegmentUse(Tag.SUMMARY, 1, 1),
    SegmentUse(Tag.COUNT, 0, 1),
    SegmentUse(Tag.TRAILER, 1, 1),
)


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


def order_segments(message: str, chars: ServiceChars) -> Iterator[Segment]:
    try:
        for segment in read_segments(message, chars):
            if segment.tag not in ORDERS_TAGS:
                raise InvalidMessage(IssueCode.PROFILE)
            yield segment
    except EdifactError as exc:
        raise InvalidMessage(IssueCode(exc.code)) from None


def identifier_at(segment: Segment, index: int, max_length: int) -> str:
    match segment.elements[index]:
        case ((value,),) if identifier(value, max_length):
            return value
        case _:
            raise InvalidMessage(IssueCode.SEGMENT)


def check_width(segment: Segment, length: int) -> None:
    if len(segment.elements) != length:
        raise InvalidMessage(IssueCode.SEGMENT)


def order_number(segment: Segment) -> str:
    check_width(segment, 3)
    if segment.elements[0] != (("220",),) or segment.elements[2] != (("9",),):
        raise InvalidMessage(IssueCode.PROFILE)
    return identifier_at(segment, 1, 35)


def order_date(segment: Segment) -> date:
    match segment.elements:
        case ((("137", text, "102"),),):
            try:
                return calendar_date(text)
            except ValueError:
                pass
    raise InvalidMessage(IssueCode.SEGMENT)


def parse_quantity(segment: Segment, decimal: str) -> Quantity:
    check_width(segment, 1)
    ((fields,),) = segment.elements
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
        case (((line,),), (("",),), ((item, qualifier),)):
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


def project_order(message: Message, chars: ServiceChars) -> Order:
    beginning, order_day, *details = message.body
    number, when = order_number(beginning), order_date(order_day)
    if details[-1].tag == Tag.COUNT:
        count = details.pop()
        match count.elements:
            case ((("2", _),),) if not mismatched_control_total(message, canonical_line_count=True):
                pass
            case _:
                raise InvalidMessage(IssueCode.SEGMENT)
    section = details.pop()
    if section.elements != ((("S",),),):
        raise InvalidMessage(IssueCode.SEGMENT)
    lines: list[OrderLine] = []
    line_numbers: set[int] = set()
    line_segments = iter(details)
    for item, quantity in zip(line_segments, line_segments, strict=True):
        line = read_line(item, quantity, chars.decimal)
        if line.line_number in line_numbers:
            raise InvalidMessage(IssueCode.SEGMENT)
        line_numbers.add(line.line_number)
        lines.append(line)
    return Order(message.header.simple(0), number, when, tuple(lines))


def _basic_profile(segments: Iterator[Segment]) -> Iterator[Segment]:
    header = next(segments, None)
    if header is None or header.tag != Tag.HEADER:
        raise InvalidMessage(IssueCode.SEGMENT)
    check_width(header, 2)
    if header.elements[1] != (("ORDERS", "D", "96A", "UN"),):
        raise InvalidMessage(IssueCode.PROFILE)
    identifier_at(header, 0, 14)
    yield header
    yield from segments


def _basic_structure(message: Message, line_limit: int) -> None:
    if sum(segment.tag == Tag.LINE for segment in message.body) > line_limit:
        raise InvalidMessage(IssueCode.LIMIT)
    validate_structure(message, D96A_BASIC_STRUCTURE)


def parse(message: str, params: OrdersParams) -> Order:
    if not message or not message.isascii():
        raise InvalidMessage(IssueCode.SYNTAX)
    chars = ServiceChars()
    if message.startswith("UNA"):
        try:
            chars = ServiceChars.from_una(message[:UNA_LENGTH])
        except EdifactError:
            raise InvalidMessage(IssueCode.SYNTAX) from None
        if chars.repetition is not None:
            raise InvalidMessage(IssueCode.SYNTAX)
        message = message[UNA_LENGTH:]
    try:
        parsed = read_message(
            _basic_profile(order_segments(message, chars)),
            validate=lambda framed: _basic_structure(framed, params.max_lines),
        )
    except EdifactError as exc:
        raise InvalidMessage(IssueCode(exc.code)) from None
    except DirectoryError:
        raise InvalidMessage(IssueCode.SEGMENT) from None
    return project_order(parsed, chars)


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

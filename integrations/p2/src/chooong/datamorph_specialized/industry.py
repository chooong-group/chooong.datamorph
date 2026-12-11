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

_MESSAGE: Final = "message"
_MAX_BYTES: Final = 64 * 1024
_MAX_LINES: Final = 500
_PYTHON_CHUNK_ROWS: Final = 128
_UNA_LENGTH: Final = 9
_MINIMUM_CHAR: Final = " "
_MAXIMUM_CHAR: Final = "~"
_TAG: Final = re.compile(r"[A-Z]{3}")
_DATE: Final = re.compile(r"[0-9]{8}")
_LINE_NUMBER: Final = re.compile(r"[0-9]{1,6}")
_COUNT: Final = re.compile(r"[0-9]{1,10}")
_UNIT: Final = re.compile(r"[A-Z0-9]{1,3}")
_QUANTITY: Final = {
    ".": re.compile(r"[0-9]{1,15}(?:\.[0-9]{1,3})?"),
    ",": re.compile(r"[0-9]{1,15}(?:,[0-9]{1,3})?"),
}
_ITEM_QUALIFIERS: Final = frozenset({"BP", "SA", "EN"})


class _IssueCode(StrEnum):
    SYNTAX = "EDI_SYNTAX_INVALID"
    PROFILE = "EDI_PROFILE_UNSUPPORTED"
    SEGMENT = "EDI_SEGMENT_INVALID"
    LIMIT = "EDI_LIMIT_EXCEEDED"


_ISSUES: Final = (
    BatchIssue(_IssueCode.SYNTAX, "EDIFACT message has invalid syntax or envelope"),
    BatchIssue(_IssueCode.PROFILE, "EDIFACT message falls outside the configured ORDERS profile"),
    BatchIssue(_IssueCode.SEGMENT, "EDIFACT segment is missing, repeated or invalid"),
    BatchIssue(_IssueCode.LIMIT, "EDIFACT message exceeds the configured byte or line limit"),
)


class _Tag(StrEnum):
    HEADER = "UNH"
    DOCUMENT = "BGM"
    DATE = "DTM"
    LINE = "LIN"
    QUANTITY = "QTY"
    SUMMARY = "UNS"
    COUNT = "CNT"
    TRAILER = "UNT"


class _Profile(StrEnum):
    D96A_BASIC = "d96a_basic"


class _OrdersParams(Params):
    profile: Annotated[_Profile, Field(strict=False)]
    max_message_bytes: Annotated[int, Field(ge=1, le=_MAX_BYTES)] = _MAX_BYTES
    max_lines: Annotated[int, Field(ge=1, le=_MAX_LINES)] = _MAX_LINES


class _InvalidMessage(Exception):
    def __init__(self, code: _IssueCode) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True, slots=True)
class _ServiceChars:
    component: str = ":"
    element: str = "+"
    decimal: str = "."
    release: str = "?"
    terminator: str = "'"

    def separators(self) -> frozenset[str]:
        return frozenset({self.component, self.element, self.terminator})


@dataclass(frozen=True, slots=True)
class _Segment:
    tag: _Tag
    elements: tuple[tuple[str, ...], ...]

    def simple(self, index: int, max_length: int) -> str:
        element = self.elements[index]
        if len(element) != 1 or not _identifier(element[0], max_length):
            raise _InvalidMessage(_IssueCode.SEGMENT)
        return element[0]


@dataclass(frozen=True, slots=True)
class _OrderLine:
    line_number: int
    item_code: str
    item_qualifier: str
    quantity: Decimal
    unit: str | None


@dataclass(frozen=True, slots=True)
class _Quantity:
    value: Decimal
    unit: str | None


@dataclass(frozen=True, slots=True)
class _Order:
    message_reference: str
    order_number: str
    order_date: date
    lines: tuple[_OrderLine, ...]


_LINE_DTYPE: Final = pl.Struct(
    {
        "line_number": pl.UInt32(),
        "item_code": pl.String(),
        "item_qualifier": pl.String(),
        "quantity": pl.Decimal(18, 3),
        "unit": pl.String(),
    }
)
_ORDER_DTYPE: Final = pl.Struct(
    {
        "message_reference": pl.String(),
        "order_number": pl.String(),
        "order_date": pl.Date(),
        "lines": pl.List(_LINE_DTYPE),
    }
)


def _identifier(value: str, max_length: int) -> bool:
    return 0 < len(value) <= max_length and value == value.strip()


def _service_chars(message: str) -> _ServiceChars:
    chars = message[3:_UNA_LENGTH]
    if len(chars) != _UNA_LENGTH - 3:
        raise _InvalidMessage(_IssueCode.SYNTAX)
    component, element, decimal, release, reserved, terminator = tuple(chars)
    if (
        reserved != " "
        or decimal not in _QUANTITY
        or len(set(chars)) != len(chars)
        or any(not (_MINIMUM_CHAR <= char <= _MAXIMUM_CHAR) or char.isalnum() for char in chars)
    ):
        raise _InvalidMessage(_IssueCode.SYNTAX)
    return _ServiceChars(component, element, decimal, release, terminator)


def _segment(elements: list[tuple[str, ...]]) -> _Segment:
    header, *fields = elements
    if len(header) != 1 or _TAG.fullmatch(header[0]) is None:
        raise _InvalidMessage(_IssueCode.SYNTAX)
    try:
        tag = _Tag(header[0])
    except ValueError:
        raise _InvalidMessage(_IssueCode.PROFILE) from None
    return _Segment(tag, tuple(fields))


def _segments(message: str, chars: _ServiceChars) -> Iterator[_Segment]:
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
                raise _InvalidMessage(_IssueCode.SYNTAX)
            token.append(literal)
        elif char in separators:
            components.append("".join(token))
            token.clear()
            if char != chars.component:
                elements.append(tuple(components))
                components.clear()
            if char == chars.terminator:
                yield _segment(elements)
                elements.clear()
        elif _MINIMUM_CHAR <= char <= _MAXIMUM_CHAR:
            token.append(char)
        elif char not in "\r\n" or token or components or elements:
            raise _InvalidMessage(_IssueCode.SYNTAX)
    if token or components or elements:
        raise _InvalidMessage(_IssueCode.SYNTAX)


def _expect(segments: Iterator[_Segment], tag: _Tag, length: int) -> _Segment:
    segment = next(segments, None)
    if segment is None or segment.tag is not tag or len(segment.elements) != length:
        raise _InvalidMessage(_IssueCode.SEGMENT)
    return segment


def _header(segments: Iterator[_Segment]) -> str:
    segment = _expect(segments, _Tag.HEADER, 2)
    if segment.elements[1] != ("ORDERS", "D", "96A", "UN"):
        raise _InvalidMessage(_IssueCode.PROFILE)
    return segment.simple(0, 14)


def _order_number(segments: Iterator[_Segment]) -> str:
    segment = _expect(segments, _Tag.DOCUMENT, 3)
    if segment.elements[0] != ("220",) or segment.elements[2] != ("9",):
        raise _InvalidMessage(_IssueCode.PROFILE)
    return segment.simple(1, 35)


def _order_date(segments: Iterator[_Segment]) -> date:
    (fields,) = _expect(segments, _Tag.DATE, 1).elements
    match fields:
        case "137", text, "102" if _DATE.fullmatch(text):
            pass
        case _:
            raise _InvalidMessage(_IssueCode.SEGMENT)
    try:
        return date(int(text[:4]), int(text[4:6]), int(text[6:]))
    except ValueError:
        raise _InvalidMessage(_IssueCode.SEGMENT) from None


def _quantity(segment: _Segment, decimal: str) -> _Quantity:
    (fields,) = segment.elements
    units: str | None
    match fields:
        case "21", number, unit if _UNIT.fullmatch(unit):
            units = unit
        case "21", number:
            units = None
        case _:
            raise _InvalidMessage(_IssueCode.SEGMENT)
    if not _QUANTITY[decimal].fullmatch(number):
        raise _InvalidMessage(_IssueCode.SEGMENT)
    quantity = Decimal(number.replace(decimal, "."))
    if quantity <= 0:
        raise _InvalidMessage(_IssueCode.SEGMENT)
    return _Quantity(quantity, units)


def _line(segment: _Segment, qty: _Segment, decimal: str) -> _OrderLine:
    match segment.elements:
        case ((line,), ("",), (item, qualifier)):
            pass
        case _:
            raise _InvalidMessage(_IssueCode.SEGMENT)
    if (
        not _LINE_NUMBER.fullmatch(line)
        or int(line) == 0
        or not _identifier(item, 35)
        or qualifier not in _ITEM_QUALIFIERS
    ):
        raise _InvalidMessage(_IssueCode.SEGMENT)
    quantity = _quantity(qty, decimal)
    return _OrderLine(int(line), item, qualifier, quantity.value, quantity.unit)


def _lines(
    segments: Iterator[_Segment], chars: _ServiceChars, limit: int
) -> tuple[_OrderLine, ...]:
    lines: list[_OrderLine] = []
    line_numbers: set[int] = set()
    for segment in segments:
        if segment.tag is _Tag.SUMMARY:
            if lines and segment.elements == (("S",),):
                return tuple(lines)
            break
        if segment.tag is not _Tag.LINE:
            break
        if len(lines) == limit:
            raise _InvalidMessage(_IssueCode.LIMIT)
        line = _line(segment, _expect(segments, _Tag.QUANTITY, 1), chars.decimal)
        if line.line_number in line_numbers:
            raise _InvalidMessage(_IssueCode.SEGMENT)
        line_numbers.add(line.line_number)
        lines.append(line)
    raise _InvalidMessage(_IssueCode.SEGMENT)


def _verify_trailer(segments: Iterator[_Segment], reference: str, lines: int) -> None:
    trailer = next(segments, None)
    count = 5 + 2 * lines  # UNH, BGM, DTM, UNS and UNT plus a LIN/QTY pair per line.
    if trailer is not None and trailer.tag is _Tag.COUNT:
        if trailer.elements != (("2", str(lines)),):
            raise _InvalidMessage(_IssueCode.SEGMENT)
        count += 1
        trailer = next(segments, None)
    if trailer is None or trailer.tag is not _Tag.TRAILER:
        raise _InvalidMessage(_IssueCode.SYNTAX)
    match trailer.elements:
        case ((raw_count,), (raw_reference,)):
            pass
        case _:
            raise _InvalidMessage(_IssueCode.SYNTAX)
    if (
        not _COUNT.fullmatch(raw_count)
        or int(raw_count) != count
        or raw_reference != reference
        or next(segments, None) is not None
    ):
        raise _InvalidMessage(_IssueCode.SYNTAX)


def _parse(message: str, params: _OrdersParams) -> _Order:
    if not message or not message.isascii():
        raise _InvalidMessage(_IssueCode.SYNTAX)
    chars = _ServiceChars()
    if message.startswith("UNA"):
        chars = _service_chars(message)
        message = message[_UNA_LENGTH:]
    segments = _segments(message, chars)
    reference = _header(segments)
    number = _order_number(segments)
    when = _order_date(segments)
    lines = _lines(segments, chars, params.max_lines)
    _verify_trailer(segments, reference, len(lines))
    return _Order(reference, number, when, lines)


def _parse_chunk(
    messages: pl.Series,
    oversized: pl.Series,
    params: _OrdersParams,
    failures: list[_IssueCode | None],
) -> pl.Series:
    rows: list[dict[str, object] | None] = []
    for message, exceeds_limit in zip(messages, oversized, strict=True):
        if exceeds_limit:
            rows.append(None)
            failures.append(_IssueCode.LIMIT)
            continue
        try:
            rows.append(asdict(_parse(message, params)) if message is not None else None)
        except _InvalidMessage as exc:
            rows.append(None)
            failures.append(exc.code)
        else:
            failures.append(None)
    return pl.Series(rows, dtype=_ORDER_DTYPE)


def _parse_batch(batch: BatchInput, params: _OrdersParams) -> BatchResult:
    messages = batch.frame[_MESSAGE]
    oversized = (messages.str.len_bytes() > params.max_message_bytes).fill_null(False)
    # Exclude oversized strings before copying input to Python.
    messages = messages.set(oversized, None)
    values = pl.Series(dtype=_ORDER_DTYPE)
    failures: list[_IssueCode | None] = []
    for offset in range(0, len(messages), _PYTHON_CHUNK_ROWS):
        message_chunk = messages.slice(offset, _PYTHON_CHUNK_ROWS)
        limit_chunk = oversized.slice(offset, _PYTHON_CHUNK_ROWS)
        values.append(_parse_chunk(message_chunk, limit_chunk, params, failures))
    masks = tuple(
        pl.Series([failure == issue.code for failure in failures], dtype=pl.Boolean())
        for issue in _ISSUES
    )
    return BatchResult(batch.row_ids, values, masks)


ORDERS_PARSE = PythonBatchPlugin(
    manifest(
        "industry.edifact.orders.parse",
        _OrdersParams,
        (_MESSAGE,),
        pl.String(),
        backend=PluginBackend.PYTHON_BATCH,
    ),
    _ORDER_DTYPE,
    _parse_batch,
    _ISSUES,
)

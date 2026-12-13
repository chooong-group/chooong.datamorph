"""Semantic interpretation of directory elements 2379 and 6069."""

import re
from collections import Counter
from datetime import date, time
from decimal import Decimal
from itertools import groupby
from typing import Final

from chooong.datamorph_specialized.edifact import Composite, Message

# D.96A element 2379. Upper-case Y denotes a four-digit year, lower-case y
# a two-digit year. T denotes a three-character time-zone designation.
_FORMATS: Final = {
    "2": "DDMMyy",
    "3": "MMDDyy",
    "101": "yyMMDD",
    "102": "YYYYMMDD",
    "103": "yyWWE",
    "105": "yyJJJ",
    "106": "MMDD",
    "107": "JJJ",
    "108": "WW",
    "109": "MM",
    "110": "DD",
    "201": "yyMMDDhhmm",
    "202": "yyMMDDhhmmss",
    "203": "YYYYMMDDhhmm",
    "204": "YYYYMMDDhhmmss",
    "301": "yyMMDDhhmmTTT",
    "302": "yyMMDDhhmmssTTT",
    "303": "YYYYMMDDhhmmTTT",
    "304": "YYYYMMDDhhmmssTTT",
    "305": "MMDDhhmm",
    "306": "DDhhmm",
    "401": "hhmm",
    "402": "hhmmss",
    "404": "hhmmssTTT",
    "405": "mmmmss",
    "600": "CC",
    "601": "yy",
    "602": "YYYY",
    "603": "yyS",
    "604": "YYYYS",
    "608": "YYYYQ",
    "609": "yyMM",
    "610": "YYYYMM",
    "613": "yyMMA",
    "614": "YYYYMMA",
    "615": "yyWW",
    "616": "YYYYWW",
    "813": "E",
}
_PERIODS: Final = {
    "501": "hhmm",
    "502": "hhmmss",
    "503": "hhmmssTTT",
    "701": "yy",
    "702": "YYYY",
    "703": "yyS",
    "704": "YYYYS",
    "705": "yyA",
    "706": "YYYYA",
    "707": "yyQ",
    "708": "YYYYQ",
    "709": "yyMM",
    "710": "YYYYMM",
    "711": "YYYYMMDD",
    "713": "yyMMDDhhmm",
    "715": "yyWW",
    "716": "YYYYWW",
    "717": "yyMMDD",
    "718": "YYYYMMDD",
}
_DURATIONS: Final = frozenset(str(code) for code in (*range(801, 813), 814))
_DURATION: Final = re.compile(r"[0-9]+(?:[.,][0-9]+)?")
_ZONE: Final = re.compile(r"[A-Z0-9+\-]{3}")
_RANGES: Final = {"W": 53, "E": 7, "S": 2, "Q": 4, "A": 3}
_DATE_LENGTH: Final = 8
_FORMAT_POSITION: Final = 2


def _formats() -> dict[str, tuple[tuple[str, slice], ...]]:
    result: dict[str, tuple[tuple[str, slice], ...]] = {}
    for layout in set(_FORMATS.values()) | set(_PERIODS.values()):
        offset = 0
        columns: list[tuple[str, slice]] = []
        for field, chars in groupby(layout):
            end = offset + sum(1 for _ in chars)
            columns.append((field, slice(offset, end)))
            offset = end
        result[layout] = tuple(columns)
    return result


_COLUMNS: Final = _formats()


def calendar_date(value: str) -> date:
    """Parse the CCYYMMDD representation of D.96A format 102."""
    if len(value) != _DATE_LENGTH or not value.isascii() or not value.isdigit():
        raise ValueError("Expected CCYYMMDD")
    return date(int(value[:4]), int(value[4:6]), int(value[6:]))


def _valid_part(value: str, layout: str) -> bool:
    if len(value) != len(layout):
        return False
    fields: dict[str, int] = {}
    for symbol, columns in _COLUMNS[layout]:
        field = value[columns]
        if symbol == "T":
            if not _ZONE.fullmatch(field):
                return False
        elif not field.isascii() or not field.isdigit():
            return False
        else:
            fields[symbol] = int(field)
    year = fields.get("Y", 2000 + fields.get("y", 0))
    try:
        day = date(year, fields.get("M", 1), fields.get("D", 1))
        time(
            fields.get("h", 0),
            fields.get("m", 0) if "mmmm" not in layout else 0,
            fields.get("s", 0),
        )
    except ValueError:
        return False
    if "J" in fields and not 1 <= fields["J"] <= date(day.year, 12, 31).timetuple().tm_yday:
        return False
    return all(
        1 <= fields[symbol] <= maximum for symbol, maximum in _RANGES.items() if symbol in fields
    )


def valid_date_time(components: Composite, decimal_mark: str | None) -> bool:
    if len(components) <= _FORMAT_POSITION or not components[_FORMAT_POSITION]:
        return True
    _, value, qualifier = components
    if qualifier in _DURATIONS:
        return bool(_DURATION.fullmatch(value)) and (
            decimal_mark is None or ("," if decimal_mark == "." else ".") not in value
        )
    period = _PERIODS.get(qualifier)
    if period is not None:
        size = len(period)
        start, end = value[:size], value[size:]
        # A full-year interval identifies an ordered period. Clock-only and
        # two-digit-year intervals can wrap into the next day or century.
        return (
            _valid_part(start, period)
            and _valid_part(end, period)
            and (not period.startswith("YYYY") or start <= end)
        )
    layout = _FORMATS.get(qualifier)
    return layout is not None and _valid_part(value, layout)


def mismatched_control_total(message: Message, *, canonical_line_count: bool = False) -> bool:
    """Check totals whose scope follows directly from the directory qualifier."""
    counts = Counter(segment.tag for segment in message.body)
    for segment in message.body:
        if segment.tag != "CNT":
            continue
        for components in segment.elements[0]:
            qualifier, value, *_ = components
            if qualifier == "2" or (qualifier == "4" and message.identifier.name == "INVOIC"):
                matches = (
                    value == str(counts["LIN"])
                    if canonical_line_count
                    else Decimal(value.replace(",", ".")) == counts["LIN"]
                )
                if not matches:
                    return True
    return False

"""Semantic interpretation of D.96A elements and message requirements."""

import re
from collections import Counter, defaultdict
from collections.abc import Collection, Iterator
from dataclasses import dataclass
from datetime import date, time, timedelta
from decimal import Decimal
from itertools import dropwhile, groupby, takewhile
from types import MappingProxyType
from typing import Final

from chooong.datamorph_specialized.edifact import Composite, Message, Segment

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

# D.96A message descriptions, segment 0030: the DTM block following BGM
# must identify the date of the current document. 2005 also defines
# specific equivalents for purchase orders and invoices.
_DOCUMENT_DATE: Final = frozenset({"137"})
_D96A_DOCUMENT_DATES: Final = MappingProxyType(
    {
        "DELFOR": _DOCUMENT_DATE,
        "DELJIT": _DOCUMENT_DATE,
        "DESADV": _DOCUMENT_DATE,
        "INVOIC": _DOCUMENT_DATE | {"3"},
        "INVRPT": _DOCUMENT_DATE,
        "JAPRES": _DOCUMENT_DATE,
        "JINFDE": _DOCUMENT_DATE,
        "JOBAPP": _DOCUMENT_DATE,
        "JOBCON": _DOCUMENT_DATE,
        "JOBMOD": _DOCUMENT_DATE,
        "JOBOFF": _DOCUMENT_DATE,
        "ORDCHG": _DOCUMENT_DATE,
        "ORDERS": _DOCUMENT_DATE | {"4"},
        "ORDRSP": _DOCUMENT_DATE,
        "PRICAT": _DOCUMENT_DATE,
        "QALITY": _DOCUMENT_DATE,
        "QUOTES": _DOCUMENT_DATE,
        "REMADV": _DOCUMENT_DATE,
        "REQOTE": _DOCUMENT_DATE,
        "SAFHAZ": _DOCUMENT_DATE,
        "STATAC": _DOCUMENT_DATE,
        "WKGRDC": _DOCUMENT_DATE,
        "WKGRRE": _DOCUMENT_DATE,
    }
)
_ORDERS_COUNT: Final = {"2": "LIN"}
_STANDARD_COUNTS: Final = {**_ORDERS_COUNT, "10": "CNI"}
_MESSAGE_COUNTS: Final = {
    "IFTIAG": {"16": "EQD"},
    "INVOIC": {"4": "LIN"},
}
_D96A_DOCUMENT_NUMBER_MESSAGES: Final = frozenset(
    {
        "BANSTA",
        "CREMUL",
        "DEBMUL",
        "DIRDEB",
        "DOCADV",
        "DOCAMA",
        "DOCAMI",
        "DOCAMR",
        "DOCAPP",
        "DOCARE",
        "DOCINF",
        "FINSTA",
        "IFTIAG",
        "INVOIC",
        "JAPRES",
        "JINFDE",
        "JOBAPP",
        "JOBCON",
        "JOBMOD",
        "JOBOFF",
        "ORDCHG",
        "ORDERS",
        "ORDRSP",
        "PAYMUL",
        "PRICAT",
        "QUOTES",
        "REMADV",
        "REQDOC",
        "REQOTE",
        "SLSFCT",
        "SLSRPT",
        "WKGRDC",
        "WKGRRE",
    }
)
_DOCUMENT_NUMBER: Final = 1  # BGM / 1004
_MESSAGE_FUNCTION: Final = 2  # BGM / 1225
_UPDATE_FUNCTIONS: Final = frozenset({"4", "5"})  # Change, Replace
_PREVIOUS_MESSAGE: Final = "ACW"  # RFF / C506.1153


@dataclass(frozen=True, slots=True)
class MessageField:
    segment: str
    identifier: str


@dataclass(frozen=True, slots=True)
class _HeaderParties:
    boundary: frozenset[str]
    required: tuple[frozenset[str], ...]


# D.96A ORDRSP 0150 and PRICAT 0100, with DE 3035. The EANCOM97
# mappings identify the trading parties by buyer and supplier.
_BUYER: Final = frozenset({"BY"})
_D96A_HEADER_PARTIES: Final = MappingProxyType(
    {
        "ORDRSP": _HeaderParties(frozenset({"LIN", "UNS"}), (_BUYER, frozenset({"SE", "SU"}))),
        "PRICAT": _HeaderParties(frozenset({"PGI"}), (_BUYER | {"MR"}, frozenset({"MS", "SU"}))),
    }
)


def _filled(segment: Segment, index: int) -> bool:
    return index < len(segment.elements) and any(
        value for components in segment.elements[index] for value in components
    )


def _previous_message_reference(segment: Segment) -> bool:
    if segment.tag != "RFF":
        return False
    match segment.composite(0):
        case qualifier, reference, *_ if qualifier == _PREVIOUS_MESSAGE:
            return bool(reference)
        case _:
            return False


def _missing_party_field(message: Message, rule: _HeaderParties) -> MessageField | None:
    header = takewhile(lambda segment: segment.tag not in rule.boundary, message.body)
    parties = [segment for segment in header if segment.tag == "NAD"]
    for alternatives in rule.required:
        matching = [party for party in parties if party.simple(0) in alternatives]
        if not matching:
            return MessageField("NAD", "3035")
        # A coded identifier, unstructured name and address, or structured name
        # identifies the party (NAD / C082, C058, C080).
        if not any(any(_filled(party, index) for index in (1, 2, 3)) for party in matching):
            return MessageField("NAD", "3039")
    return None


_PAYMENT_CURRENCY: Final = "11"  # CUX / C504.6343
_CURRENCY_POSITION: Final = 2  # MOA / C516.6345
_COMMERCIAL_DISPUTE: Final = "67"  # BGM / C002.1001
_SETTLEMENT_DATE: Final = "205"  # DTM / C507.2005
_CALENDAR_SYMBOLS: Final = frozenset("CYyMDJWEQSA")


def _remittance_currencies(message: Message) -> Iterator[str]:
    # REMADV 0140 and 0470 concern the remittance. CUX and MOA in the
    # document and adjustment groups concern the referenced transactions.
    for segment in takewhile(lambda item: item.tag not in {"DOC", "UNS"}, message.body):
        if segment.tag == "CUX":
            for index in range(min(2, len(segment.elements))):
                match segment.composite(index):
                    case _, currency, qualifier, *_ if currency and qualifier == _PAYMENT_CURRENCY:
                        yield currency
    for segment in dropwhile(lambda item: item.tag != "UNS", message.body):
        if segment.tag == "MOA":
            composite = segment.composite(0)
            if len(composite) > _CURRENCY_POSITION and (currency := composite[_CURRENCY_POSITION]):
                yield currency


def _settlement_fields(value: str, layout: str) -> dict[str, int]:
    fields = {
        symbol: int(value[columns])
        for symbol, columns in _COLUMNS[layout]
        if symbol in _CALENDAR_SYMBOLS
    }
    if (year := fields.get("Y")) is not None:
        fields["y"] = year % 100
        fields["C"] = year // 100
        if "J" in fields:
            day = date(year, 1, 1) + timedelta(days=fields["J"] - 1)
            fields.update(M=day.month, D=day.day)
        if "M" in fields and "D" in fields:
            day = date(year, fields["M"], fields["D"])
            fields["J"] = day.timetuple().tm_yday
    return fields


def _contradictory_settlement_dates(message: Message) -> bool:
    seen: dict[str, set[int]] = defaultdict(set)
    header = takewhile(lambda item: item.tag == "DTM", message.body[1:])
    for segment in header:
        match segment.composite(0):
            case qualifier, value, code if qualifier == _SETTLEMENT_DATE:
                period = _PERIODS.get(code)
                layout = period or _FORMATS.get(code)
                if layout is None:
                    continue
                size = len(layout)
                for start in range(0, len(value), size):
                    for symbol, amount in _settlement_fields(
                        value[start : start + size], layout
                    ).items():
                        seen[symbol].add(amount)
    return any(len(values) > 1 for values in seen.values())


def invalid_message_field(message: Message) -> MessageField | None:
    """Apply constraints scoped by D.96A message prose after grammar validation."""
    identifier = message.identifier
    if identifier.release != "96A" or not message.body:
        return None
    if not has_required_document_date(message):
        return MessageField("DTM", "2005")
    name = identifier.name
    beginning = message.body[0]
    if name in _D96A_DOCUMENT_NUMBER_MESSAGES and not _filled(beginning, _DOCUMENT_NUMBER):
        return MessageField("BGM", "1004")
    if (parties := _D96A_HEADER_PARTIES.get(name)) is not None:
        return _missing_party_field(message, parties)
    return _message_specific_field(name, message, beginning)


def _message_specific_field(name: str, message: Message, beginning: Segment) -> MessageField | None:
    if name == "REMADV":
        if len(set(_remittance_currencies(message))) > 1:
            return MessageField("MOA", "6345")
        # REMADV general principles allow more than one settlement date only
        # for disputes. BGM's C002 carries the document type.
        if beginning.composite(0)[:1] != (_COMMERCIAL_DISPUTE,) and _contradictory_settlement_dates(
            message
        ):
            return MessageField("DTM", "2380")
    if (
        name == "IFTIAG"
        and _filled(beginning, _MESSAGE_FUNCTION)
        and beginning.simple(_MESSAGE_FUNCTION) in _UPDATE_FUNCTIONS
    ):
        # RFF 0050 applies to the whole message. RFF in the LOC group
        # qualifies a place and cannot identify the message to update.
        header = takewhile(lambda segment: segment.tag != "TDT", message.body)
        if not any(_previous_message_reference(segment) for segment in header):
            return MessageField("RFF", "1154")
    if name == "INVRPT":
        # PAC 0220 describes header-level packing. PAC 0590 is inside LIN's
        # detail groups and expressly includes the number of packages.
        packaging = takewhile(lambda segment: segment.tag != "LIN", message.body)
        if any(segment.tag == "PAC" and _filled(segment, 0) for segment in packaging):
            return MessageField("PAC", "7224")
    return None


def has_required_document_date(message: Message) -> bool:
    if message.identifier.release != "96A":
        return True
    qualifiers = _D96A_DOCUMENT_DATES.get(message.identifier.name)
    if qualifiers is None:
        return True
    header = message.body[1:]
    if message.identifier.name == "SAFHAZ":
        # SAFHAZ segment 0040 follows the optional standalone RFF block.
        header = header[sum(1 for _ in takewhile(lambda item: item.tag == "RFF", header)) :]
    for segment in takewhile(lambda item: item.tag == "DTM", header):
        data = segment.composite(0)
        if len(data) > 1 and data[0] in qualifiers and data[1]:
            return True
    return False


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


def mismatched_control_total(
    message: Message, *, canonical_line_count: bool = False, tags: Collection[str] = ("LIN",)
) -> bool:
    """Check totals whose scope follows directly from the directory qualifier."""
    rules = {
        **_STANDARD_COUNTS,
        **_MESSAGE_COUNTS.get(message.identifier.name, {}),
    }
    counts = Counter(segment.tag for segment in message.body)
    for segment in message.body:
        if segment.tag != "CNT":
            continue
        for components in segment.elements[0]:
            qualifier, value, *_ = components
            counted = rules.get(qualifier)
            if counted is not None and counted in tags:
                matches = (
                    value == str(counts[counted])
                    if canonical_line_count
                    else Decimal(value.replace(",", ".")) == counts[counted]
                )
                if not matches:
                    return True
    return False

"""ISO 9735-4 CONTRL 4:1 service acknowledgement validation."""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Final, Never

from chooong.datamorph_specialized.edifact import Message, Segment, Tag
from chooong.datamorph_specialized.edifact_directory import (
    DirectoryCode,
    DirectoryError,
    EdifactDirectory,
    Field,
    Representation,
    RepresentationKind,
    SegmentGroup,
    SegmentUse,
)

# Segment table in ISO 9735-4:2002 §5.4.3. The two outer groups are exclusive.
_ERROR_GROUP: Final = (SegmentUse("UCS", 1, 1), SegmentUse("UCD", 0, 99))
_MESSAGE_REPORTS: Final = SegmentGroup(
    1, 0, 999_999, (SegmentUse("UCM", 1, 1), SegmentGroup(2, 0, 999, _ERROR_GROUP))
)
_GROUP_REPORTS: Final = SegmentGroup(
    3,
    0,
    999_999,
    (
        SegmentUse("UCF", 1, 1),
        SegmentGroup(
            4, 0, 999_999, (SegmentUse("UCM", 1, 1), SegmentGroup(5, 0, 999, _ERROR_GROUP))
        ),
    ),
)
# ISO 9735 service segment/composite specifications maintained by ISO/UNECE JWG 1.
_ID: Final = Representation(RepresentationKind.ALPHANUMERIC, 35, True)
_REF: Final = Representation(RepresentationKind.ALPHANUMERIC, 14, True)
_CODE: Final = Representation(RepresentationKind.ALPHANUMERIC, 3, True)
_QUALIFIER: Final = Field("0007", False, Representation(RepresentationKind.ALPHANUMERIC, 4, True))
_NUMBER_3: Final = Representation(RepresentationKind.NUMERIC, 3, True)
_NUMBER_6: Final = Representation(RepresentationKind.NUMERIC, 6, True)
_POSITION_COMPONENTS: Final = 3
_SECURITY: Final = (Field("0534", False, _REF), Field("0138", False, _NUMBER_6))
_ACTION: Final = Field("0083", True, _CODE)
_ERROR: Final = Field("0085", False, _CODE)
_SERVICE_TAG: Final = Field("0135", False, _CODE)
_FIELD_POSITION: Final = Field("S011", False, None)
_ID_CODE: Final = Representation(RepresentationKind.ALPHANUMERIC, 6, True)
_COMPOSITES: Final = MappingProxyType(
    {
        "S002": (
            Field("0004", True, _ID),
            _QUALIFIER,
            Field("0008", False, _ID),
            Field("0042", False, _ID),
        ),
        "S003": (
            Field("0010", True, _ID),
            _QUALIFIER,
            Field("0014", False, _ID),
            Field("0046", False, _ID),
        ),
        "S006": (Field("0040", True, _ID), _QUALIFIER),
        "S007": (Field("0044", True, _ID), _QUALIFIER),
        "S009": (
            Field("0065", True, _ID_CODE),
            Field("0052", True, _CODE),
            Field("0054", True, _CODE),
            Field("0051", True, _CODE),
            Field("0057", False, _ID_CODE),
            Field("0110", False, _ID_CODE),
            Field("0113", False, _ID_CODE),
        ),
        "S011": (
            Field("0098", True, _NUMBER_3),
            Field("0104", False, _NUMBER_3),
            Field("0136", False, _NUMBER_6),
        ),
        "S020": (Field("0813", True, _CODE), Field("0802", True, _ID)),
    }
)
_SEGMENTS: Final = MappingProxyType(
    {
        "UCI": (
            Field("0020", True, _REF),
            Field("S002", True, None),
            Field("S003", True, None),
            _ACTION,
            _ERROR,
            _SERVICE_TAG,
            _FIELD_POSITION,
            *_SECURITY,
        ),
        "UCF": (
            Field("0048", True, _REF),
            Field("S006", False, None),
            Field("S007", False, None),
            _ACTION,
            _ERROR,
            _SERVICE_TAG,
            _FIELD_POSITION,
            *_SECURITY,
        ),
        "UCM": (
            Field("0062", False, _REF),
            Field("S009", False, None),
            _ACTION,
            _ERROR,
            _SERVICE_TAG,
            _FIELD_POSITION,
            Field("0800", False, _ID),
            Field("S020", False, None, maximum=99),
            *_SECURITY,
        ),
        "UCS": (Field("0096", True, _NUMBER_6), _ERROR),
        "UCD": (Field("0085", True, _CODE), Field("S011", True, None)),
    }
)
# ISO 9735-4 Annex A. The shared codes can be reported at all five levels.
_COMMON_ERRORS: Final = frozenset({"12", "13", "14", "15", "16", "18", "21", "22"})
_ID_ERRORS: Final = frozenset({"17", "25", "26", "28", "29", "37", "39", "40", "45"})
_ERRORS: Final = MappingProxyType(
    {
        "UCI": _COMMON_ERRORS | _ID_ERRORS | {"2", "7", "20", "23", "24", "30", "32", "33", "46"},
        "UCF": _COMMON_ERRORS | _ID_ERRORS | {"24", "30", "32", "33", "47"},
        "UCM": _COMMON_ERRORS | _ID_ERRORS | {"35", "47"},
        "UCS": _COMMON_ERRORS | {"35", "36", "45"},
        "UCD": _COMMON_ERRORS | {"35", "37", "39", "40"},
    }
)
_ACTIONS: Final = frozenset({"4", "7"})
_SECURITY_TAGS: Final = frozenset({"USA", "USC", "USD", "USH", "USR", "UST", "USU"})
_TARGET_TAGS: Final = {
    "UCI": _SECURITY_TAGS | {"UNA", "UNB", "UNZ"},
    "UCF": _SECURITY_TAGS | {"UNG", "UNE"},
    "UCM": _SECURITY_TAGS | {"UNH", "UNT", "UNO", "UNP"},
}
_EMPTY: Final[Mapping[str, Never]] = MappingProxyType({})
_CATALOG: Final = EdifactDirectory("1", _EMPTY, _SEGMENTS, _COMPOSITES, _EMPTY, _EMPTY)


def _values(segment: Segment) -> tuple[str | None, ...]:
    return tuple(
        field[0][0] if field and field[0] and field[0][0] else None for field in segment.elements
    )


def _response_fields(
    segment: Segment, values: tuple[str | None, ...], *, interchange: bool
) -> None:
    message = segment.tag == "UCM"
    action_index = 2 if message else 3
    tag_index = action_index + 2
    position_index = action_index + 3
    security_index = 8 if message else 7
    padded = values + (None,) * (len(_SEGMENTS[segment.tag]) - len(values))
    action, error, service_tag = padded[action_index : tag_index + 1]
    if action not in (_ACTIONS | {"8"} if interchange else _ACTIONS):
        raise DirectoryError(DirectoryCode.CODE, segment=segment.tag, element="0083")
    if service_tag is not None and (service_tag not in _TARGET_TAGS[segment.tag] or error is None):
        raise DirectoryError(DirectoryCode.FIELD, segment=segment.tag, element="0135")
    if padded[position_index] is not None and service_tag is None:
        raise DirectoryError(DirectoryCode.FIELD, segment=segment.tag, element="S011")
    reference, position = padded[security_index:]
    if bool(reference) != bool(position) or bool(reference) != (service_tag in _SECURITY_TAGS):
        raise DirectoryError(DirectoryCode.FIELD, segment=segment.tag, element="0534")
    if message:
        ref, identifier, pack, pack_ids = (padded[index] for index in (0, 1, 6, 7))
        if bool(ref) == bool(pack) or bool(ref) != bool(identifier) or bool(pack) != bool(pack_ids):
            raise DirectoryError(DirectoryCode.FIELD, segment=segment.tag, element="0062")
    _error_code(segment.tag, error)


def _error_code(tag: str, error: str | None) -> None:
    if error is not None and error not in _ERRORS[tag]:
        raise DirectoryError(DirectoryCode.CODE, segment=tag, element="0085")


def _position_fields(segment: Segment) -> None:
    index = {"UCI": 6, "UCF": 6, "UCM": 5, "UCD": 1}.get(segment.tag)
    if index is None or index >= len(segment.elements):
        return
    (components,) = segment.elements[index]
    if components and any(components):
        if any(value and (not value.isdecimal() or int(value) < 1) for value in components):
            raise DirectoryError(DirectoryCode.FIELD, segment=segment.tag, element="S011")
        if len(components) == _POSITION_COMPONENTS and components[1] and components[2]:
            raise DirectoryError(DirectoryCode.FIELD, segment=segment.tag, element="S011")


def validate_contrl(message: Message) -> None:
    """Check a parsed CONTRL:4:1:UN acknowledgement against ISO 9735-4."""
    identifier = message.identifier
    if (identifier.name, identifier.version, identifier.release, identifier.agency) != (
        "CONTRL",
        "4",
        "1",
        "UN",
    ):
        raise DirectoryError(DirectoryCode.VERSION)
    reports = _GROUP_REPORTS if any(s.tag == "UCF" for s in message.body) else _MESSAGE_REPORTS
    structure = (
        SegmentUse(Tag.MESSAGE_HEADER, 1, 1),
        SegmentUse("UCI", 1, 1),
        reports,
        SegmentUse(Tag.MESSAGE_TRAILER, 1, 1),
    )
    _CATALOG._validate_structure(message, structure, None)
    if message.body[0].simple(3) == "8" and (
        len(message.body) != 1 or any(_values(message.body[0])[4:])
    ):
        raise DirectoryError(DirectoryCode.STRUCTURE, segment="UCI")
    for segment in message.body:
        values = _values(segment)
        _position_fields(segment)
        if segment.tag in _TARGET_TAGS:
            _response_fields(segment, values, interchange=segment.tag == "UCI")
        elif segment.tag == "UCS":
            if int(segment.simple(0)) < 1:
                raise DirectoryError(DirectoryCode.FIELD, segment=segment.tag, element="0096")
            _error_code(segment.tag, values[1] if len(values) > 1 else None)
        else:
            _error_code(segment.tag, values[0])

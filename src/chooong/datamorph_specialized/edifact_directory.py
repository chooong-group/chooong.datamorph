"""Load and apply the original UN/EDIFACT D.96A directory entirely offline."""

from __future__ import annotations

import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from enum import StrEnum
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from types import MappingProxyType
from typing import Final
from zipfile import BadZipFile, ZipFile

from chooong.datamorph_specialized.edifact import (
    Composite,
    FunctionalGroup,
    Interchange,
    Message,
    Segment,
    Tag,
)

D96A_SHA256: Final = "1f94c7663a48bbc99d48e93bab16ed2ee127fda73682e6f4c80363256cbcdcd2"
_D96A_SIZE: Final = 1_353_622
_D96A_VERSION: Final = "96A"
_D96A_MESSAGE_COUNT: Final = 125
_MAX_MATCH_OPERATIONS: Final = 1_000_000
_ROOT_FRAME_COUNT: Final = 1
_MESSAGE_FILE: Final = re.compile(r"([A-Z]{6})_D\.96A")
_TABLE_HEADER: Final = re.compile(r"\s*Pos\s+Tag\s+Name\s+S\s+R\s*")
_STRUCTURE_ROW: Final = re.compile(
    r"(?P<position>[0-9]{4})\s+[+*#|X-]?\s*"
    r"(?:(?P<tag>[A-Z]{3})(?=\s)|[─-]+\s*Segment group\s+(?P<group>[0-9]+))"
    r"\s+.*?\s+(?P<required>[MC])\s+(?P<count>[0-9]+)(?P<box>[─┐┘│┴ ]*)"
)
_SECTION_BORDER: Final = "─" * 10
_SEGMENT_HEADER: Final = re.compile(r"\s*(?:[+*#|X-]+\s+)?([A-Z]{3})\s+[A-Z].*")
_COMPOSITE_HEADER: Final = re.compile(r"\s*(?:[+*#|X-]+\s+)?([CS][0-9]{3})\s+[A-Z].*")
_ELEMENT_HEADER: Final = re.compile(r"\s*(?:[+*#|X-]+\s+)?([0-9]{4})\s{2,}\S.*")
_ELEMENT_FORMAT: Final = re.compile(r"\s*Repr:\s*(an|a|n)(\.\.)?([0-9]+)\s*")
_FIELD_ROW: Final = re.compile(
    r"[0-9]{3}\s+(?:[+*#|X-]+\s+)?([CS][0-9]{3}|[0-9]{4})\s+"
    r".*?\s([MC])(?:\s+(an|a|n)(\.\.)?([0-9]+))?\s*"
)
_CODE_ROW: Final = re.compile(r"[+*#|X-]?[ ]{2,8}([A-Z0-9][A-Z0-9./-]{0,7})\s+\S.*")
_DIGITS: Final = re.compile(r"-?[0-9]+([.,][0-9]+)?")


class DirectoryCode(StrEnum):
    CATALOG = "EDI_DIRECTORY_INVALID"
    VERSION = "EDI_DIRECTORY_VERSION_UNSUPPORTED"
    MESSAGE = "EDI_DIRECTORY_MESSAGE_UNSUPPORTED"
    STRUCTURE = "EDI_DIRECTORY_STRUCTURE_INVALID"
    FIELD = "EDI_DIRECTORY_FIELD_INVALID"
    CODE = "EDI_DIRECTORY_CODE_UNKNOWN"
    LIMIT = "EDI_DIRECTORY_VALIDATION_LIMIT"


class DirectoryError(ValueError):
    """Report the failed rule location without quoting the source value."""

    def __init__(
        self, code: DirectoryCode, *, segment: str | None = None, element: str | None = None
    ) -> None:
        super().__init__(code)
        self.code = code
        self.segment = segment
        self.element = element


class RepresentationKind(StrEnum):
    ALPHA = "a"
    ALPHANUMERIC = "an"
    NUMERIC = "n"


@dataclass(frozen=True, slots=True)
class Representation:
    kind: RepresentationKind
    maximum: int
    variable: bool

    def accepts(self, value: str, decimal_mark: str | None) -> bool:
        length = len(value)
        if self.kind is RepresentationKind.ALPHA and not value.isalpha():
            return False
        if self.kind is RepresentationKind.NUMERIC:
            if _DIGITS.fullmatch(value) is None:
                return False
            if decimal_mark is not None and ("," if decimal_mark == "." else ".") in value:
                return False
            length -= int(value.startswith("-")) + int("." in value or "," in value)
        return 0 < length <= self.maximum and (self.variable or length == self.maximum)


@dataclass(frozen=True, slots=True)
class Field:
    identifier: str
    required: bool
    representation: Representation | None
    maximum: int = 1


@dataclass(frozen=True, slots=True)
class SegmentUse:
    tag: str
    minimum: int
    maximum: int


@dataclass(frozen=True, slots=True)
class SegmentGroup:
    number: int
    minimum: int
    maximum: int
    children: tuple[SegmentUse | SegmentGroup, ...]


type MessagePart = SegmentUse | SegmentGroup


@dataclass(frozen=True, slots=True)
class _OpenGroup:
    number: int
    minimum: int
    maximum: int
    children: list[MessagePart]


def _directory_blocks(lines: list[str]) -> Iterator[list[str]]:
    block: list[str] = []
    for line in lines:
        if line.startswith(_SECTION_BORDER):
            if block:
                yield block
            block = []
        elif line.strip():
            block.append(line)
    if block:
        yield block


def _dictionary(archive: ZipFile, zip_name: str, member: str) -> list[str]:
    with ZipFile(BytesIO(archive.read(zip_name))) as directory:
        return directory.read(member).decode("cp437").splitlines()


def _representations(lines: list[str]) -> dict[str, Representation]:
    result: dict[str, Representation] = {}
    for block in _directory_blocks(lines):
        header = _ELEMENT_HEADER.fullmatch(block[0])
        if header is None:
            continue
        representation = next(filter(None, map(_ELEMENT_FORMAT.fullmatch, block)), None)
        if representation is None:
            raise DirectoryError(DirectoryCode.CATALOG, element=header[1])
        kind, variable, length = representation.groups()
        result[header[1]] = Representation(RepresentationKind(kind), int(length), bool(variable))
    return result


def _fields(lines: list[str], header_pattern: re.Pattern[str]) -> dict[str, tuple[Field, ...]]:
    result: dict[str, tuple[Field, ...]] = {}
    for block in _directory_blocks(lines):
        header = header_pattern.fullmatch(block[0])
        if header is None:
            continue
        fields = []
        for line in block[1:]:
            match = _FIELD_ROW.fullmatch(line)
            if match is None:
                continue
            field, requirement, kind, variable, maximum = match.groups()
            representation = (
                Representation(RepresentationKind(kind), int(maximum), bool(variable))
                if kind is not None
                else None
            )
            fields.append(Field(field, requirement == "M", representation))
        if not fields or header[1] in result:
            raise DirectoryError(DirectoryCode.CATALOG)
        result[header[1]] = tuple(fields)
    return result


def _code_lists(lines: list[str]) -> dict[str, frozenset[str]]:
    result: dict[str, frozenset[str]] = {}
    for block in _directory_blocks(lines):
        header = _ELEMENT_HEADER.fullmatch(block[0])
        if header is None:
            continue
        identifiers = frozenset(
            match[1]
            for line in block[1:]
            if not line.startswith("-") and (match := _CODE_ROW.fullmatch(line)) is not None
        )
        if identifiers:
            result[header[1]] = identifiers
    return result


def _group_end(stack: list[_OpenGroup]) -> None:
    if len(stack) <= _ROOT_FRAME_COUNT:
        raise DirectoryError(DirectoryCode.CATALOG)
    group = stack.pop()
    if not group.children or not isinstance(group.children[0], SegmentUse):
        raise DirectoryError(DirectoryCode.CATALOG)
    if group.children[0].minimum != 1 or group.children[0].maximum != 1:
        raise DirectoryError(DirectoryCode.CATALOG)
    stack[-1].children.append(
        SegmentGroup(group.number, group.minimum, group.maximum, tuple(group.children))
    )


def _message_structure(lines: list[str]) -> tuple[MessagePart, ...]:
    rows = iter(lines)
    if not any(_TABLE_HEADER.fullmatch(line) for line in rows):
        raise DirectoryError(DirectoryCode.CATALOG)
    stack = [_OpenGroup(0, 1, 1, [])]
    for line in rows:
        if not line[:4].isascii() or not line[:4].isdigit():
            continue
        entry = _STRUCTURE_ROW.fullmatch(line)
        if entry is None:
            raise DirectoryError(DirectoryCode.CATALOG)
        _, tag, group, required, maximum, box = entry.groups()
        minimum = int(required == "M")
        if group is not None:
            stack.append(_OpenGroup(int(group), minimum, int(maximum), []))
        else:
            stack[-1].children.append(SegmentUse(tag, minimum, int(maximum)))
        for _ in range(box.count("┘") + box.count("┴")):
            _group_end(stack)
        if tag == Tag.MESSAGE_TRAILER:
            break
    if len(stack) != 1 or not stack[0].children:
        raise DirectoryError(DirectoryCode.CATALOG)
    structure = tuple(stack[0].children)
    if structure[0] != SegmentUse(Tag.MESSAGE_HEADER, 1, 1) or structure[-1] != SegmentUse(
        Tag.MESSAGE_TRAILER, 1, 1
    ):
        raise DirectoryError(DirectoryCode.CATALOG)
    return structure


def _message_catalog(archive: ZipFile) -> dict[str, tuple[MessagePart, ...]]:
    with ZipFile(BytesIO(archive.read("TRMD.ZIP"))) as messages:
        catalog = {
            match[1]: _message_structure(messages.read(path).decode("cp437").splitlines())
            for path in sorted(messages.namelist())
            if (match := _MESSAGE_FILE.fullmatch(path)) is not None
        }
    if len(catalog) != _D96A_MESSAGE_COUNT:
        raise DirectoryError(DirectoryCode.CATALOG)
    return catalog


class _Matcher:
    """Track reachable positions through a bounded, possibly ambiguous message grammar."""

    def __init__(self, tags: tuple[str, ...]) -> None:
        self.tags = tags
        self.operations = 0
        self.groups: dict[tuple[int, int], frozenset[int]] = {}

    def sequence(self, parts: tuple[MessagePart, ...], position: int) -> frozenset[int]:
        possible = frozenset({position})
        for part in parts:
            possible = frozenset(end for start in possible for end in self.repeat(part, start))
            if not possible:
                break
        return possible

    def repeat(self, part: MessagePart, start: int) -> Iterator[int]:
        if part.minimum == 0:
            yield start
        current = frozenset({start})
        for _ in range(part.maximum):
            current = frozenset(end for position in current for end in self.once(part, position))
            if not current:
                break
            yield from current

    def once(self, part: MessagePart, position: int) -> Iterator[int]:
        self.operations += 1
        if self.operations > _MAX_MATCH_OPERATIONS:
            raise DirectoryError(DirectoryCode.LIMIT)
        if position == len(self.tags):
            return
        if isinstance(part, SegmentUse):
            if self.tags[position] == part.tag:
                yield position + 1
            return
        key = (id(part), position)
        if key not in self.groups:
            self.groups[key] = self.sequence(part.children, position)
        yield from self.groups[key]


@dataclass(frozen=True, slots=True)
class EdifactDirectory:
    version: str
    messages: Mapping[str, tuple[MessagePart, ...]]
    segments: Mapping[str, tuple[Field, ...]]
    composites: Mapping[str, tuple[Field, ...]]
    representations: Mapping[str, Representation]
    code_lists: Mapping[str, frozenset[str]]

    def validate(self, interchange: Interchange) -> None:
        """Check all messages against this directory, preserving the input model."""
        decimal = interchange.service.decimal if interchange.explicit_advice else None
        for item in interchange.entries:
            messages = item.messages if isinstance(item, FunctionalGroup) else (item,)
            for message in messages:
                self.validate_message(message, decimal_mark=decimal)

    def validate_message(self, message: Message, *, decimal_mark: str | None = None) -> None:
        identifier = message.identifier
        if (identifier.version, identifier.release, identifier.agency) != ("D", self.version, "UN"):
            raise DirectoryError(DirectoryCode.VERSION)
        parts = self.messages.get(identifier.name)
        if parts is None:
            raise DirectoryError(DirectoryCode.MESSAGE)
        self._validate_structure(message, parts, decimal_mark)

    def _validate_structure(
        self, message: Message, parts: tuple[MessagePart, ...], decimal_mark: str | None
    ) -> None:
        tags = (message.header.tag, *(segment.tag for segment in message.body), message.trailer.tag)
        if len(tags) not in _Matcher(tags).sequence(parts, 0):
            raise DirectoryError(DirectoryCode.STRUCTURE)
        for segment in message.body:
            self._validate_segment(segment, decimal_mark)

    def _validate_segment(self, segment: Segment, decimal_mark: str | None) -> None:
        if segment.tag == "UNS":
            if segment.elements not in (((("D",),),), ((("S",),),)):
                raise DirectoryError(DirectoryCode.FIELD, segment=segment.tag, element="0081")
            return
        fields = self.segments[segment.tag]
        if len(segment.elements) > len(fields):
            raise DirectoryError(DirectoryCode.FIELD, segment=segment.tag)
        for index, field in enumerate(fields):
            occurrences = segment.elements[index] if index < len(segment.elements) else ()
            if len(occurrences) > field.maximum:
                raise DirectoryError(
                    DirectoryCode.FIELD, segment=segment.tag, element=field.identifier
                )
            for components in occurrences or ((),):
                self._validate_field(segment.tag, field, components, decimal_mark)

    def _validate_field(
        self, segment: str, field: Field, components: Composite, decimal_mark: str | None
    ) -> None:
        definition = self.composites.get(field.identifier)
        if len(components) > (len(definition) if definition is not None else 1):
            raise DirectoryError(DirectoryCode.FIELD, segment=segment, element=field.identifier)
        if not any(components):
            if field.required:
                raise DirectoryError(DirectoryCode.FIELD, segment=segment, element=field.identifier)
            return
        if definition is None:
            self._validate_value(segment, field, components[0], decimal_mark)
            return
        for index, component in enumerate(definition):
            value = components[index] if index < len(components) else ""
            self._validate_value(segment, component, value, decimal_mark)

    def _validate_value(
        self, segment: str, field: Field, value: str, decimal_mark: str | None
    ) -> None:
        if not value and not field.required:
            return
        rule = field.representation or self.representations[field.identifier]
        if not rule.accepts(value, decimal_mark):
            raise DirectoryError(DirectoryCode.FIELD, segment=segment, element=field.identifier)
        codes = self.code_lists.get(field.identifier)
        if codes is not None and value not in codes:
            raise DirectoryError(DirectoryCode.CODE, segment=segment, element=field.identifier)


def _segment_tags(parts: tuple[MessagePart, ...]) -> Iterator[str]:
    for part in parts:
        if isinstance(part, SegmentUse):
            yield part.tag
        else:
            yield from _segment_tags(part.children)


def _check_catalog(directory: EdifactDirectory) -> None:
    service_tags = {Tag.MESSAGE_HEADER, Tag.MESSAGE_TRAILER, "UNS"}
    for message in directory.messages.values():
        for tag in _segment_tags(message):
            if tag not in directory.segments and tag not in service_tags:
                raise DirectoryError(DirectoryCode.CATALOG, segment=tag)
    for fields in (*directory.segments.values(), *directory.composites.values()):
        for field in fields:
            identifier = field.identifier
            if identifier.startswith(("C", "S")):
                if identifier not in directory.composites:
                    raise DirectoryError(DirectoryCode.CATALOG, element=identifier)
            elif identifier not in directory.representations:
                raise DirectoryError(DirectoryCode.CATALOG, element=identifier)


def load_d96a(path: Path) -> EdifactDirectory:
    """Read the pinned original UN/EDIFACT ZIP from a local path."""
    try:
        if not path.is_file() or path.stat().st_size != _D96A_SIZE:
            raise DirectoryError(DirectoryCode.CATALOG)
        with path.open("rb") as stream:
            content = stream.read(_D96A_SIZE + 1)
        if sha256(content).hexdigest() != D96A_SHA256:
            raise DirectoryError(DirectoryCode.CATALOG)
        with ZipFile(BytesIO(content)) as archive:
            messages = _message_catalog(archive)
            segments = _fields(_dictionary(archive, "TRSD.ZIP", "TRSD.96A"), _SEGMENT_HEADER)
            composites = _fields(_dictionary(archive, "TRCD.ZIP", "TRCD.96A"), _COMPOSITE_HEADER)
            representations = _representations(_dictionary(archive, "TRED.ZIP", "TRED.96A"))
            codes = _code_lists(_dictionary(archive, "UNCL.ZIP", "UNCL-1.96A"))
            codes.update(_code_lists(_dictionary(archive, "UNCL.ZIP", "UNCL-2.96A")))
    except (OSError, KeyError, BadZipFile):
        raise DirectoryError(DirectoryCode.CATALOG) from None
    directory = EdifactDirectory(
        _D96A_VERSION,
        MappingProxyType(messages),
        MappingProxyType(segments),
        MappingProxyType(composites),
        MappingProxyType(representations),
        MappingProxyType(codes),
    )
    _check_catalog(directory)
    return directory

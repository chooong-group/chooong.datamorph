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
from typing import TYPE_CHECKING, Final
from zipfile import BadZipFile, ZipFile

from chooong.datamorph_specialized.edifact import (
    ComponentIndex,
    Composite,
    FunctionalGroup,
    Interchange,
    Message,
    Segment,
    Tag,
)
from chooong.datamorph_specialized.edifact_semantics import (
    invalid_message_field,
    mismatched_control_total,
    valid_date_time,
)

if TYPE_CHECKING:
    from chooong.datamorph_specialized.edifact_profiles import EdifactProfile, FieldRef

D96A_SHA256: Final = "1f94c7663a48bbc99d48e93bab16ed2ee127fda73682e6f4c80363256cbcdcd2"
_MAX_MATCH_OPERATIONS: Final = 1_000_000
_ROOT_FRAME_COUNT: Final = 1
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
# D.96A UNCL can combine change indicators (e.g. #|). X marks an
# entry for future deletion. An actual deletion (-) is excluded.
_CODE_ROW: Final = re.compile(r"(?:[+*#|X]+ {1,8}| {2,8})([A-Z0-9][A-Z0-9./-]{0,7})\s+\S.*")
_DIGITS: Final = re.compile(r"-?[0-9]+([.,][0-9]+)?")


class DirectoryCode(StrEnum):
    CATALOG = "EDI_DIRECTORY_INVALID"
    VERSION = "EDI_DIRECTORY_VERSION_UNSUPPORTED"
    MESSAGE = "EDI_DIRECTORY_MESSAGE_UNSUPPORTED"
    STRUCTURE = "EDI_DIRECTORY_STRUCTURE_INVALID"
    FIELD = "EDI_DIRECTORY_FIELD_INVALID"
    CODE = "EDI_DIRECTORY_CODE_UNKNOWN"
    DATE = "EDI_DIRECTORY_DATE_INVALID"
    TOTAL = "EDI_DIRECTORY_TOTAL_MISMATCH"
    MESSAGE_RULE = "EDI_DIRECTORY_MESSAGE_RULE_FAILED"
    PROFILE = "EDI_DIRECTORY_PROFILE_MISMATCH"
    RULE = "EDI_DIRECTORY_PROFILE_RULE_FAILED"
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


@dataclass(frozen=True, slots=True)
class DirectoryRelease:
    version: str
    sha256: str
    size: int
    message_count: int
    source: str


_RELEASES: Final = MappingProxyType(
    {
        "96A": DirectoryRelease(
            "96A",
            D96A_SHA256,
            1_353_622,
            125,
            "https://github.com/smooks/unedifact/blob/5d11e96017dfb63f6b049066817039665c530b5d/d96a/mapping/d96a.zip",
        ),
    }
)


def directory_releases() -> tuple[DirectoryRelease, ...]:
    """Return the directory versions for which an archive and importer are pinned."""
    return tuple(_RELEASES.values())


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
    section: Section | None = None


class Section(StrEnum):
    """Values of D.96A service data element 0081."""

    DETAIL = "D"
    SUMMARY = "S"


_TABLE_SECTIONS: Final = {"DETAIL SECTION": Section.DETAIL, "SUMMARY SECTION": Section.SUMMARY}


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
            match[1] for line in block[1:] if (match := _CODE_ROW.fullmatch(line)) is not None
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
    section = None
    for line in rows:
        section = _TABLE_SECTIONS.get(line.strip(), section)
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
            stack[-1].children.append(_segment_use(tag, minimum, int(maximum), section))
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


def _segment_use(tag: str, minimum: int, maximum: int, section: Section | None) -> SegmentUse:
    if tag != "UNS":
        return SegmentUse(tag, minimum, maximum)
    if section is None or (minimum, maximum) != (1, 1):
        raise DirectoryError(DirectoryCode.CATALOG, segment=tag)
    return SegmentUse(tag, minimum, maximum, section)


def _message_catalog(
    archive: ZipFile, release: DirectoryRelease
) -> dict[str, tuple[MessagePart, ...]]:
    message_file = re.compile(r"([A-Z]{6})_D\." + re.escape(release.version))
    with ZipFile(BytesIO(archive.read("TRMD.ZIP"))) as messages:
        catalog = {
            match[1]: _message_structure(messages.read(path).decode("cp437").splitlines())
            for path in sorted(messages.namelist())
            if (match := message_file.fullmatch(path)) is not None
        }
    if len(catalog) != release.message_count:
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


def validate_structure(message: Message, parts: tuple[MessagePart, ...]) -> None:
    tags = (message.header.tag, *(segment.tag for segment in message.body), message.trailer.tag)
    if len(tags) not in _Matcher(tags).sequence(parts, 0):
        raise DirectoryError(DirectoryCode.STRUCTURE)


@dataclass(frozen=True, slots=True)
class EdifactDirectory:
    version: str
    messages: Mapping[str, tuple[MessagePart, ...]]
    segments: Mapping[str, tuple[Field, ...]]
    composites: Mapping[str, tuple[Field, ...]]
    representations: Mapping[str, Representation]
    code_lists: Mapping[str, frozenset[str]]

    def validate(self, interchange: Interchange, *, profile: EdifactProfile | None = None) -> None:
        """Check all messages against this directory, preserving the input model."""
        decimal = interchange.service.decimal if interchange.explicit_advice else None
        if profile is not None:
            self.check_profile(profile)
            for index, expected in ((1, profile.spec.sender), (2, profile.spec.receiver)):
                if expected is not None and expected != interchange.header.composite(index)[0]:
                    raise DirectoryError(DirectoryCode.PROFILE)
        for item in interchange.entries:
            messages = item.messages if isinstance(item, FunctionalGroup) else (item,)
            for message in messages:
                self.validate_message(message, decimal_mark=decimal)
                if profile is not None:
                    self._validate_profile(message, profile)

    def _validate_profile(self, message: Message, profile: EdifactProfile) -> None:
        spec = profile.spec
        if spec.message != message.identifier.name or (
            spec.association is not None and spec.association != message.identifier.association
        ):
            raise DirectoryError(DirectoryCode.PROFILE)
        if (failed := profile.failed_rule(message)) is not None:
            code = DirectoryCode.CODE if failed.kind == "codes" else DirectoryCode.RULE
            raise DirectoryError(code, segment=failed.field.segment)

    def check_profile(self, profile: EdifactProfile) -> None:
        """Check that the profile selects fields of its declared message and release."""
        spec = profile.spec
        parts = self.messages.get(spec.message)
        if self.version != spec.directory or parts is None:
            raise DirectoryError(DirectoryCode.PROFILE)
        tags = frozenset(_segment_tags(parts))
        for rule in spec.rules:
            self._check_profile_field(rule.field, tags)
            if rule.kind in ("sum", "count"):
                self._check_profile_field(rule.items, tags)
            elif rule.kind == "required_with":
                self._check_profile_field(rule.when, tags)

    def _check_profile_field(self, ref: FieldRef, tags: frozenset[str]) -> None:
        fields = self.segments.get(ref.segment, ())
        if ref.segment not in tags or ref.element > len(fields):
            raise DirectoryError(DirectoryCode.PROFILE, segment=ref.segment)
        field = fields[ref.element - 1]
        width = len(self.composites.get(field.identifier, (field,)))
        if max(ref.component, ref.qualifier_component) > width:
            raise DirectoryError(
                DirectoryCode.PROFILE, segment=ref.segment, element=field.identifier
            )

    def validate_message(self, message: Message, *, decimal_mark: str | None = None) -> None:
        identifier = message.identifier
        if identifier.name == "CONTRL":
            from chooong.datamorph_specialized.edifact_contrl import validate_contrl

            validate_contrl(message)
            return
        if (identifier.version, identifier.release, identifier.agency) != ("D", self.version, "UN"):
            raise DirectoryError(DirectoryCode.VERSION)
        parts = self.messages.get(identifier.name)
        if parts is None:
            raise DirectoryError(DirectoryCode.MESSAGE)
        self._validate_structure(message, parts, decimal_mark)

    def _validate_structure(
        self, message: Message, parts: tuple[MessagePart, ...], decimal_mark: str | None
    ) -> None:
        validate_structure(message, parts)
        for segment in message.body:
            self._validate_segment(segment, decimal_mark)
        sections = tuple(segment.simple(0) for segment in message.body if segment.tag == "UNS")
        if sections and sections != tuple(_section_boundaries(parts)):
            raise DirectoryError(DirectoryCode.FIELD, segment="UNS", element="0081")
        if (failed := invalid_message_field(message)) is not None:
            raise DirectoryError(
                DirectoryCode.MESSAGE_RULE, segment=failed.segment, element=failed.identifier
            )
        if any(segment.tag == "CNT" for segment in message.body) and mismatched_control_total(
            message, tags=frozenset(_segment_tags(parts))
        ):
            raise DirectoryError(DirectoryCode.TOTAL, segment="CNT", element="6066")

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
            for occurrence, components in enumerate(occurrences or ((),)):
                self._validate_field(
                    segment, field, ComponentIndex(index, occurrence, 0), components, decimal_mark
                )

    def _validate_field(
        self,
        segment: Segment,
        field: Field,
        position: ComponentIndex,
        components: Composite,
        decimal_mark: str | None,
    ) -> None:
        definition = self.composites.get(field.identifier)
        if len(components) > (len(definition) if definition is not None else 1):
            raise DirectoryError(DirectoryCode.FIELD, segment=segment.tag, element=field.identifier)
        if not any(components):
            if field.required:
                raise DirectoryError(
                    DirectoryCode.FIELD, segment=segment.tag, element=field.identifier
                )
            return
        if definition is None:
            self._validate_value(segment, field, components[0], decimal_mark, position)
            return
        for index, component in enumerate(definition):
            value = components[index] if index < len(components) else ""
            component_position = ComponentIndex(position.element, position.occurrence, index)
            self._validate_value(segment, component, value, decimal_mark, component_position)
        if field.identifier == "C507" and not valid_date_time(components, decimal_mark):
            raise DirectoryError(DirectoryCode.DATE, segment=segment.tag, element="2380")

    def _validate_value(
        self,
        segment: Segment,
        field: Field,
        value: str,
        decimal_mark: str | None,
        index: ComponentIndex,
    ) -> None:
        if not value and not field.required:
            return
        rule = field.representation or self.representations[field.identifier]
        codes = self.code_lists.get(field.identifier)
        if not rule.accepts(value, decimal_mark) or (
            (rule.kind is RepresentationKind.NUMERIC or codes is not None)
            and index in segment.extended
        ):
            raise DirectoryError(DirectoryCode.FIELD, segment=segment.tag, element=field.identifier)
        if codes is not None and value not in codes:
            raise DirectoryError(DirectoryCode.CODE, segment=segment.tag, element=field.identifier)


def _section_boundaries(parts: tuple[MessagePart, ...]) -> Iterator[Section]:
    for part in parts:
        if isinstance(part, SegmentGroup):
            yield from _section_boundaries(part.children)
        elif part.section is not None:
            yield part.section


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


def load_directory(path: Path, *, version: str) -> EdifactDirectory:
    """Read the original UN/EDIFACT ZIP for a pinned version from a local path."""
    release = _RELEASES.get(version)
    if release is None:
        raise DirectoryError(DirectoryCode.VERSION)
    try:
        if not path.is_file() or path.stat().st_size != release.size:
            raise DirectoryError(DirectoryCode.CATALOG)
        with path.open("rb") as stream:
            content = stream.read(release.size + 1)
        if len(content) != release.size or sha256(content).hexdigest() != release.sha256:
            raise DirectoryError(DirectoryCode.CATALOG)
        with ZipFile(BytesIO(content)) as archive:
            messages = _message_catalog(archive, release)
            segments = _fields(_dictionary(archive, "TRSD.ZIP", f"TRSD.{version}"), _SEGMENT_HEADER)
            composites = _fields(
                _dictionary(archive, "TRCD.ZIP", f"TRCD.{version}"), _COMPOSITE_HEADER
            )
            representations = _representations(_dictionary(archive, "TRED.ZIP", f"TRED.{version}"))
            codes = _code_lists(_dictionary(archive, "UNCL.ZIP", f"UNCL-1.{version}"))
            codes.update(_code_lists(_dictionary(archive, "UNCL.ZIP", f"UNCL-2.{version}")))
    except (OSError, KeyError, BadZipFile):
        raise DirectoryError(DirectoryCode.CATALOG) from None
    directory = EdifactDirectory(
        version,
        MappingProxyType(messages),
        MappingProxyType(segments),
        MappingProxyType(composites),
        MappingProxyType(representations),
        MappingProxyType(codes),
    )
    _check_catalog(directory)
    return directory


def load_d96a(path: Path) -> EdifactDirectory:
    """Read the pinned original D.96A archive from a local path."""
    return load_directory(path, version="96A")

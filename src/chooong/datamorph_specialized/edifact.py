"""Read and write UN/EDIFACT batch syntax and control envelopes."""

from __future__ import annotations

import re
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from datetime import date, time
from enum import StrEnum
from itertools import chain
from string import ascii_lowercase
from typing import Final

_TAG: Final = re.compile(r"[A-Z]{3}")
_PRINTABLE: Final = re.compile(r"[ -~]+")
_COUNT: Final = re.compile(r"[0-9]{1,10}")
_NAME: Final = re.compile(r"[A-Z]{1,6}")
_RELEASE: Final = re.compile(r"[A-Z0-9]{1,3}")
_UNOA: Final = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 .-,()/=+:'?!\"%&*;<>")
_UNOB: Final = _UNOA | frozenset(ascii_lowercase)
_MAX_SERVICE_REF: Final = 14
_ADVICE_LENGTH: Final = 9
_SYNTAX_PREFIX_LENGTH: Final = 10
_CONTROL_TRAILER_FIELDS: Final = 2
_CONTROL_PARTY_LENGTH: Final = 35
_SYNTAX_WITH_REPETITIONS: Final = 4
_SYNTAX_V4_COMPONENTS: Final = 4
_SYNTAX_REQUIRED_COMPONENTS: Final = 2
_SERVICE_DIRECTORY_RELEASE: Final = re.compile(r"[A-Za-z0-9]{0,6}")
_SERVICE_CHARACTER_ENCODING: Final = re.compile(r"[A-Za-z0-9]{0,3}")
_LONG_CONTROL_DATE: Final = 8
_SHORT_CONTROL_DATE: Final = 6
_CONTROL_TIME_LENGTH: Final = 4
_DEFAULT_SEGMENT_LIMIT: Final = 65_536
_DEFAULT_INTERCHANGE_LIMIT: Final = 16 * 1024 * 1024
_DEFAULT_INTERCHANGE_BYTE_LIMIT: Final = 64 * 1024 * 1024
_EXTENSION_MARKER: Final = "\x1b"

type Composite = tuple[str, ...]
type DataElement = tuple[Composite, ...]


class EdifactCode(StrEnum):
    SYNTAX = "EDI_SYNTAX_INVALID"
    PROFILE = "EDI_PROFILE_UNSUPPORTED"
    LIMIT = "EDI_LIMIT_EXCEEDED"


class EdifactError(ValueError):
    def __init__(self, code: EdifactCode) -> None:
        super().__init__(code)
        self.code = code


class Tag(StrEnum):
    INTERCHANGE_HEADER = "UNB"
    INTERCHANGE_TRAILER = "UNZ"
    GROUP_HEADER = "UNG"
    GROUP_TRAILER = "UNE"
    MESSAGE_HEADER = "UNH"
    MESSAGE_TRAILER = "UNT"


class Charset(StrEnum):
    UNOA = "UNOA"
    UNOB = "UNOB"
    UNOC = "UNOC"
    UNOD = "UNOD"
    UNOE = "UNOE"
    UNOF = "UNOF"
    UNOG = "UNOG"
    UNOH = "UNOH"
    UNOI = "UNOI"
    UNOJ = "UNOJ"
    UNOK = "UNOK"
    UNOL = "UNOL"
    UNOW = "UNOW"
    UNOX = "UNOX"
    UNOY = "UNOY"

    def check(self, value: str, separators: frozenset[str]) -> None:
        if self in (Charset.UNOA, Charset.UNOB):
            allowed = (_UNOA if self is Charset.UNOA else _UNOB) | separators
            if any(char not in allowed for char in value):
                raise EdifactError(EdifactCode.SYNTAX)
        else:
            try:
                value.encode(_ENCODINGS[self])
            except UnicodeEncodeError:
                raise EdifactError(EdifactCode.SYNTAX) from None


_ENCODINGS: Final = {
    Charset.UNOC: "iso-8859-1",
    Charset.UNOD: "iso-8859-2",
    Charset.UNOE: "iso-8859-5",
    Charset.UNOF: "iso-8859-7",
    Charset.UNOG: "iso-8859-3",
    Charset.UNOH: "iso-8859-4",
    Charset.UNOI: "iso-8859-6",
    Charset.UNOJ: "iso-8859-8",
    Charset.UNOK: "iso-8859-9",
    Charset.UNOL: "iso-8859-15",
    Charset.UNOW: "utf-8",
    Charset.UNOX: "utf-8",
    Charset.UNOY: "utf-8",
}


@dataclass(frozen=True, slots=True)
class ServiceChars:
    component: str = ":"
    element: str = "+"
    decimal: str = "."
    release: str = "?"
    terminator: str = "'"
    repetition: str | None = None

    @classmethod
    def from_una(cls, advice: str) -> ServiceChars:
        if len(advice) != _ADVICE_LENGTH or not advice.startswith("UNA"):
            raise EdifactError(EdifactCode.SYNTAX)
        component, element, decimal, release, repetition, terminator = tuple(advice[3:])
        symbols = advice[3:]
        if (
            decimal not in ".,"
            or len(set(symbols)) != len(symbols)
            or any(not (" " <= char <= "~") or char.isalnum() for char in symbols)
            or " " in (component, element, release, terminator)
        ):
            raise EdifactError(EdifactCode.SYNTAX)
        return cls(component, element, decimal, release, terminator, repetition.strip() or None)

    def separators(self) -> frozenset[str]:
        required = frozenset({self.component, self.element, self.terminator})
        return required | {self.repetition} if self.repetition is not None else required

    def una(self) -> str:
        service = self.component + self.element + self.decimal + self.release
        return "UNA" + service + (self.repetition or " ") + self.terminator


@dataclass(frozen=True, slots=True)
class ComponentIndex:
    element: int
    occurrence: int
    component: int


@dataclass(frozen=True, slots=True)
class Segment:
    tag: str
    elements: tuple[DataElement, ...]
    leading_breaks: str = ""
    extended: frozenset[ComponentIndex] = frozenset()

    def simple(self, index: int) -> str:
        if index < len(self.elements):
            match self.elements[index]:
                case ((value,),) if value:
                    return value
        raise EdifactError(EdifactCode.SYNTAX)

    def composite(self, index: int) -> Composite:
        if index < len(self.elements) and len(self.elements[index]) == 1:
            return self.elements[index][0]
        raise EdifactError(EdifactCode.SYNTAX)


class _SegmentReader:
    def __init__(
        self, chars: ServiceChars, *, preserve_layout: bool = False, extension_marks: bool = False
    ) -> None:
        self.chars = chars
        self.preserve_layout = preserve_layout
        self.separators = chars.separators()
        self.token: list[str] = []
        self.components: list[str] = []
        self.repetitions: list[Composite] = []
        self.elements: list[DataElement] = []
        self.extension_marks = extension_marks
        self.extended: set[ComponentIndex] = set()

    def separator(self, char: str) -> None:
        self.components.append("".join(self.token))
        self.token.clear()
        if char == self.chars.component:
            return
        self.repetitions.append(tuple(self.components))
        self.components.clear()
        if char == self.chars.repetition:
            return
        self.elements.append(tuple(self.repetitions))
        self.repetitions.clear()

    def segment(self, source: Iterator[str], limit: int) -> Segment | None:
        leading_breaks, first = self.start(source)
        if first is None:
            return None
        length = 0
        for char in chain((first,), source):
            if self.extension_marks and char == _EXTENSION_MARKER:
                if not self.elements:
                    raise EdifactError(EdifactCode.SYNTAX)
                self.extended.add(
                    ComponentIndex(
                        len(self.elements) - 1, len(self.repetitions), len(self.components)
                    )
                )
                continue
            length += 1
            if char == self.chars.release:
                self.token.append(self.literal(source))
                length += 1
            elif char in self.separators:
                self.separator(char)
                if char == self.chars.terminator:
                    return self.finish(leading_breaks)
            elif char >= " " and not "\x7f" <= char <= "\x9f":
                self.token.append(char)
            else:
                raise EdifactError(EdifactCode.SYNTAX)
            if length >= limit:
                raise EdifactError(EdifactCode.LIMIT)
        raise EdifactError(EdifactCode.SYNTAX)

    def start(self, source: Iterator[str]) -> tuple[str, str | None]:
        leading: list[str] = []
        first = next(source, None)
        while first in ("\r", "\n"):
            if self.preserve_layout:
                leading.append(first)
            first = next(source, None)
        return "".join(leading), first

    def literal(self, source: Iterator[str]) -> str:
        char = next(source, None)
        if char is None or (char not in self.separators and char != self.chars.release):
            raise EdifactError(EdifactCode.SYNTAX)
        return char

    def finish(self, leading_breaks: str) -> Segment:
        header, *fields = self.elements
        self.elements.clear()
        extended = frozenset(self.extended)
        self.extended.clear()
        match header:
            case ((tag,),) if _TAG.fullmatch(tag):
                return Segment(tag, tuple(fields), leading_breaks, extended)
            case _:
                raise EdifactError(EdifactCode.SYNTAX)


def _plain_segments(source: str, chars: ServiceChars) -> Iterator[Segment]:
    start = 0
    while (end := source.find(chars.terminator, start)) >= 0:
        segment = source[start:end].lstrip("\r\n")
        if len(segment) >= _DEFAULT_SEGMENT_LIMIT:
            raise EdifactError(EdifactCode.LIMIT)
        if _PRINTABLE.fullmatch(segment) is None:
            raise EdifactError(EdifactCode.SYNTAX)
        tag, *elements = segment.split(chars.element)
        if _TAG.fullmatch(tag) is None:
            raise EdifactError(EdifactCode.SYNTAX)
        yield Segment(tag, tuple((tuple(value.split(chars.component)),) for value in elements))
        start = end + 1
    if source[start:].strip("\r\n"):
        raise EdifactError(EdifactCode.SYNTAX)


def read_segments(source: Iterable[str], chars: ServiceChars = ServiceChars()) -> Iterator[Segment]:
    """Tokenize decoded chunks without interpreting application segments."""
    # Complete printable messages without escapes or repetitions can split in C.
    if (
        isinstance(source, str)
        and source.isascii()
        and chars.release not in source
        and chars.repetition is None
        and all(_PRINTABLE.fullmatch(char) is not None for char in chars.separators())
    ):
        yield from _plain_segments(source, chars)
        return
    reader = _SegmentReader(chars)
    characters = chain.from_iterable(source)
    while (segment := reader.segment(characters, _DEFAULT_SEGMENT_LIMIT)) is not None:
        yield segment


@dataclass(frozen=True, slots=True)
class MessageIdentifier:
    name: str
    version: str
    release: str
    agency: str
    association: str | None


@dataclass(frozen=True, slots=True)
class Message:
    identifier: MessageIdentifier
    header: Segment
    body: tuple[Segment, ...]
    trailer: Segment


@dataclass(frozen=True, slots=True)
class FunctionalGroup:
    header: Segment
    messages: tuple[Message, ...]
    trailer: Segment


@dataclass(frozen=True, slots=True)
class InterchangeFraming:
    before_header: str = ""
    after_advice: str = ""
    after_trailer: str = ""


@dataclass(frozen=True, slots=True)
class _WireEncoding:
    octets: bytes
    decoded_digest: bytes


@dataclass(frozen=True, slots=True)
class Interchange:
    charset: Charset
    version: int
    service: ServiceChars
    explicit_advice: bool
    header: Segment
    entries: tuple[Message | FunctionalGroup, ...]
    trailer: Segment
    framing: InterchangeFraming = InterchangeFraming()
    _wire: _WireEncoding | None = field(default=None, repr=False, compare=False)


@dataclass(frozen=True, slots=True)
class EdifactLimits:
    max_segment_chars: int = _DEFAULT_SEGMENT_LIMIT
    max_interchange_chars: int = _DEFAULT_INTERCHANGE_LIMIT
    max_segments: int = 100_000
    max_interchange_bytes: int = _DEFAULT_INTERCHANGE_BYTE_LIMIT

    def __post_init__(self) -> None:
        if (
            self.max_segments < 1
            or self.max_interchange_bytes < 1
            or self.max_segment_chars < 1
            or self.max_interchange_chars < self.max_segment_chars
        ):
            raise ValueError("Invalid EDIFACT segment or interchange limit")


class _Characters:
    def __init__(self, chunks: Iterable[str], *, extension_marks: bool = False) -> None:
        self._source = chain.from_iterable(chunks)
        self._buffer: deque[str] = deque()
        self.position = 0
        self.stop: int | None = None
        self.extension_marks = extension_marks

    def peek(self, count: int) -> str:
        while len(self._buffer) < count and (char := next(self._source, None)) is not None:
            self._buffer.append(char)
        return "".join(self._buffer)

    def line_breaks(self, *, preserve: bool) -> str:
        collected: list[str] = []
        while self.peek(1) in ("\r", "\n"):
            char = next(self)
            if preserve:
                collected.append(char)
        return "".join(collected)

    def __iter__(self) -> _Characters:
        return self

    def __next__(self) -> str:
        char = self._buffer.popleft() if self._buffer else next(self._source)
        if not self.extension_marks or char != _EXTENSION_MARKER:
            self.position += 1
        if self.stop is not None and self.position > self.stop:
            raise EdifactError(EdifactCode.LIMIT)
        return char


def _control_count(trailer: Segment, count: int, reference: str) -> None:
    raw_count = trailer.simple(0)
    if (
        len(trailer.elements) != _CONTROL_TRAILER_FIELDS
        or ComponentIndex(0, 0, 0) in trailer.extended
        or _COUNT.fullmatch(raw_count) is None
        or int(raw_count) != count
        or trailer.simple(1) != reference
    ):
        raise EdifactError(EdifactCode.SYNTAX)


def _reference(header: Segment, index: int) -> str:
    value = header.simple(index)
    if len(value) > _MAX_SERVICE_REF or value != value.strip():
        raise EdifactError(EdifactCode.SYNTAX)
    return value


def _party(header: Segment, index: int) -> None:
    identity = header.composite(index)[0]
    if not identity or len(identity) > _CONTROL_PARTY_LENGTH or identity != identity.strip():
        raise EdifactError(EdifactCode.SYNTAX)


def _preparation(header: Segment, index: int, version: int) -> None:
    if any(field.element == index for field in header.extended):
        raise EdifactError(EdifactCode.SYNTAX)
    match header.composite(index):
        case day, clock if (
            day.isascii()
            and day.isdigit()
            and len(day)
            == (_LONG_CONTROL_DATE if version == _SYNTAX_WITH_REPETITIONS else _SHORT_CONTROL_DATE)
            and clock.isascii()
            and clock.isdigit()
            and len(clock) == _CONTROL_TIME_LENGTH
        ):
            try:
                date.fromisoformat(day if version == _SYNTAX_WITH_REPETITIONS else "20" + day)
                time.fromisoformat(clock)
            except ValueError:
                raise EdifactError(EdifactCode.SYNTAX) from None
        case _:
            raise EdifactError(EdifactCode.SYNTAX)


def _identifier(header: Segment) -> MessageIdentifier:
    match header.composite(1):
        case name, version, release, agency, *extra if (
            _NAME.fullmatch(name)
            and _RELEASE.fullmatch(version)
            and _RELEASE.fullmatch(release)
            and _RELEASE.fullmatch(agency)
        ):
            return MessageIdentifier(name, version, release, agency, extra[0] if extra else None)
        case _:
            raise EdifactError(EdifactCode.SYNTAX)


def _message(
    segments: Iterator[Segment],
    header: Segment,
    validate: Callable[[Message], None] | None = None,
) -> Message:
    reference = _reference(header, 0)
    identifier = _identifier(header)
    body: list[Segment] = []
    for segment in segments:
        if segment.tag == Tag.MESSAGE_TRAILER:
            message = Message(identifier, header, tuple(body), segment)
            if validate is not None:
                validate(message)
            _control_count(segment, len(body) + 2, reference)
            return message
        if segment.tag in Tag or segment.tag == "UNA":
            break
        body.append(segment)
    raise EdifactError(EdifactCode.SYNTAX)


def read_message(
    segments: Iterator[Segment], *, validate: Callable[[Message], None] | None = None
) -> Message:
    """Read one standalone UNH/UNT message from a segment stream."""
    header = next(segments, None)
    if header is None or header.tag != Tag.MESSAGE_HEADER:
        raise EdifactError(EdifactCode.SYNTAX)
    message = _message(segments, header, validate)
    if next(segments, None) is not None:
        raise EdifactError(EdifactCode.SYNTAX)
    return message


def _group(segments: Iterator[Segment], header: Segment, version: int) -> FunctionalGroup:
    reference = _reference(header, 4)
    group_name = None
    if version < _SYNTAX_WITH_REPETITIONS:
        group_name = header.simple(0)
        _party(header, 1)
        _party(header, 2)
        _preparation(header, 3, version)
    messages: list[Message] = []
    for segment in segments:
        if segment.tag == Tag.MESSAGE_HEADER:
            message = _message(segments, segment)
            if group_name is not None and message.identifier.name != group_name:
                raise EdifactError(EdifactCode.SYNTAX)
            messages.append(message)
        elif segment.tag == Tag.GROUP_TRAILER and messages:
            _control_count(segment, len(messages), reference)
            _distinct_messages(messages, version)
            return FunctionalGroup(header, tuple(messages), segment)
        else:
            break
    raise EdifactError(EdifactCode.SYNTAX)


def _distinct_messages(messages: Iterable[Message], version: int) -> None:
    seen: set[tuple[str, Composite]] = set()
    for message in messages:
        identifier = message.header.composite(1) if version == _SYNTAX_WITH_REPETITIONS else ()
        key = (message.header.simple(0), identifier)
        if key in seen:
            raise EdifactError(EdifactCode.SYNTAX)
        seen.add(key)


def _interchange(
    segments: Iterator[Segment],
    header: Segment,
    version: int,
) -> tuple[tuple[Message | FunctionalGroup, ...], Segment]:
    _party(header, 1)
    _party(header, 2)
    _preparation(header, 3, version)
    reference = _reference(header, 4)
    entries: list[Message | FunctionalGroup] = []
    for segment in segments:
        if segment.tag == Tag.MESSAGE_HEADER and (not entries or isinstance(entries[0], Message)):
            entries.append(_message(segments, segment))
        elif segment.tag == Tag.GROUP_HEADER and (
            not entries or isinstance(entries[0], FunctionalGroup)
        ):
            entries.append(_group(segments, segment, version))
        elif segment.tag == Tag.INTERCHANGE_TRAILER and entries:
            _control_count(segment, len(entries), reference)
            _distinct_messages((entry for entry in entries if isinstance(entry, Message)), version)
            refs = [
                entry.header.simple(4) for entry in entries if isinstance(entry, FunctionalGroup)
            ]
            if len(set(refs)) != len(refs):
                raise EdifactError(EdifactCode.SYNTAX)
            return tuple(entries), segment
        else:
            break
    raise EdifactError(EdifactCode.SYNTAX)


@dataclass(frozen=True, slots=True)
class _HeaderSyntax:
    service: ServiceChars
    charset: Charset
    version: int
    explicit: bool
    after_advice: str


def _setup(source: _Characters, *, preserve_layout: bool) -> _HeaderSyntax:
    explicit = source.peek(3) == "UNA"
    if explicit:
        service = ServiceChars.from_una(source.peek(_ADVICE_LENGTH))
        for _ in range(_ADVICE_LENGTH):
            next(source)
    else:
        service = ServiceChars()
        if source.peek(4) == "UNB\x1d":
            service = ServiceChars(component="\x1f", element="\x1d", terminator="\x1c")
    after_advice = source.line_breaks(preserve=preserve_layout)
    charset, syntax_version = _syntax(source, service)
    match syntax_version:
        case "1" | "2" | "3" if service.repetition is None and charset not in (
            Charset.UNOW,
            Charset.UNOX,
        ):
            return _HeaderSyntax(service, charset, int(syntax_version), explicit, after_advice)
        case "4":
            if not explicit:
                service = ServiceChars(repetition="*")
            if service.repetition is not None:
                return _HeaderSyntax(service, charset, 4, explicit, after_advice)
    raise EdifactError(EdifactCode.PROFILE)


def _syntax(source: _Characters, service: ServiceChars) -> tuple[Charset, str]:
    prefix = source.peek(_SYNTAX_PREFIX_LENGTH)
    if (
        len(prefix) < _SYNTAX_PREFIX_LENGTH
        or not prefix.startswith("UNB" + service.element)
        or prefix[8] != service.component
    ):
        raise EdifactError(EdifactCode.SYNTAX)
    try:
        return Charset(prefix[4:8]), prefix[9]
    except ValueError:
        raise EdifactError(EdifactCode.PROFILE) from None


def _syntax_encoding(components: Composite, version: int) -> str:
    """Validate S001 optional positions and return 0133 (empty means default)."""
    maximum = (
        _SYNTAX_V4_COMPONENTS
        if version == _SYNTAX_WITH_REPETITIONS
        else _SYNTAX_REQUIRED_COMPONENTS
    )
    if not _SYNTAX_REQUIRED_COMPONENTS <= len(components) <= maximum:
        raise EdifactError(EdifactCode.SYNTAX)
    if len(components) > _SYNTAX_REQUIRED_COMPONENTS and not _SERVICE_DIRECTORY_RELEASE.fullmatch(
        components[_SYNTAX_REQUIRED_COMPONENTS]
    ):
        raise EdifactError(EdifactCode.SYNTAX)
    encoding = components[-1] if len(components) == _SYNTAX_V4_COMPONENTS else ""
    if not _SERVICE_CHARACTER_ENCODING.fullmatch(encoding):
        raise EdifactError(EdifactCode.SYNTAX)
    return encoding


def _checked_segments(
    source: _Characters,
    syntax: _HeaderSyntax,
    limits: EdifactLimits,
    *,
    preserve_layout: bool,
    extension_marks: bool,
) -> Iterator[Segment]:
    service = syntax.service
    allowed = service.separators() | {service.release, service.decimal}
    reader = _SegmentReader(
        service, preserve_layout=preserve_layout, extension_marks=extension_marks
    )
    count = 0
    while (segment := reader.segment(source, limits.max_segment_chars)) is not None:
        count += 1
        if count > limits.max_segments:
            raise EdifactError(EdifactCode.LIMIT)
        for element in segment.elements:
            for composite in element:
                for value in composite:
                    syntax.charset.check(value, allowed)
        yield segment


def read_interchanges(
    chunks: Iterable[str],
    *,
    limits: EdifactLimits = EdifactLimits(),
    preserve_layout: bool = False,
) -> Iterator[Interchange]:
    """Read bounded batch interchanges from decoded chunks and verify control envelopes."""
    return _read_interchanges(
        chunks, limits, preserve_layout=preserve_layout, extension_marks=False
    )


def _read_interchanges(
    chunks: Iterable[str], limits: EdifactLimits, *, preserve_layout: bool, extension_marks: bool
) -> Iterator[Interchange]:
    source = _Characters(chunks, extension_marks=extension_marks)
    while source.peek(1):
        source.stop = source.position + limits.max_interchange_chars
        before_header = source.line_breaks(preserve=preserve_layout)
        if not source.peek(1):
            break
        syntax = _setup(source, preserve_layout=preserve_layout)
        segments = _checked_segments(
            source, syntax, limits, preserve_layout=preserve_layout, extension_marks=extension_marks
        )
        header = next(segments, None)
        if header is None or header.tag != Tag.INTERCHANGE_HEADER:
            raise EdifactError(EdifactCode.SYNTAX)
        identifier = header.composite(0)
        if identifier[:2] != (syntax.charset.value, str(syntax.version)):
            raise EdifactError(EdifactCode.SYNTAX)
        _syntax_encoding(identifier, syntax.version)
        entries, trailer = _interchange(segments, header, syntax.version)
        after_trailer = source.line_breaks(preserve=True) if preserve_layout else ""
        yield Interchange(
            syntax.charset,
            syntax.version,
            syntax.service,
            syntax.explicit,
            header,
            entries,
            trailer,
            InterchangeFraming(before_header, syntax.after_advice, after_trailer),
        )


def _segments(interchange: Interchange) -> Iterator[Segment]:
    yield interchange.header
    for entry in interchange.entries:
        if isinstance(entry, FunctionalGroup):
            yield entry.header
            messages = entry.messages
        else:
            messages = (entry,)
        for message in messages:
            yield message.header
            yield from message.body
            yield message.trailer
        if isinstance(entry, FunctionalGroup):
            yield entry.trailer
    yield interchange.trailer


def serialize_segment(segment: Segment, chars: ServiceChars) -> str:
    escaped = chars.separators() | {chars.release}
    table = str.maketrans({char: chars.release + char for char in escaped})
    fields = [segment.tag]
    for element in segment.elements:
        if len(element) > 1 and chars.repetition is None:
            raise EdifactError(EdifactCode.PROFILE)
        fields.append(
            (chars.repetition or "").join(
                chars.component.join(value.translate(table) for value in composite)
                for composite in element
            )
        )
    return chars.element.join(fields) + chars.terminator


def serialize_interchange(interchange: Interchange) -> Iterator[str]:
    """Serialize the structured interchange and any retained line breaks."""
    if interchange.framing.before_header:
        yield interchange.framing.before_header
    if interchange.explicit_advice:
        yield interchange.service.una()
    if interchange.framing.after_advice:
        yield interchange.framing.after_advice
    for segment in _segments(interchange):
        if segment.leading_breaks:
            yield segment.leading_breaks
        yield serialize_segment(segment, interchange.service)
    if interchange.framing.after_trailer:
        yield interchange.framing.after_trailer

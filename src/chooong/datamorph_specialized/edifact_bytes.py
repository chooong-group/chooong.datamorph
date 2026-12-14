"""Decode an EDIFACT interchange with its declared ISO 9735 repertoire."""

import re
from codecs import BOM_UTF8, BOM_UTF16_BE, BOM_UTF16_LE, BOM_UTF32_BE, BOM_UTF32_LE
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, replace
from enum import StrEnum
from hashlib import sha256
from types import MappingProxyType
from typing import Final

from chooong.datamorph_specialized.edifact import (
    _ENCODINGS,
    _EXTENSION_MARKER,
    _SYNTAX_PREFIX_LENGTH,
    Charset,
    EdifactCode,
    EdifactError,
    EdifactLimits,
    Interchange,
    ServiceChars,
    _Characters,
    _read_interchanges,
    _setup,
    _syntax_encoding,
    _WireEncoding,
    serialize_interchange,
)

_ESC: Final = 0x1B
_UTF8_ENTER: Final = b"G"
_UNICODE_RETURN: Final = "\x1b%@"
_NON_ASCII_BYTES: Final = re.compile(rb"[\x80-\xff]+")
_GL_FIRST: Final = 0x20
_GL_LAST: Final = 0x7F
_GR_FIRST: Final = 0xA0
_GR_LAST: Final = 0xFF
_HIGH_BIT: Final = 0x80
_SHIFT_OUT: Final = 0x0E
_SHIFT_IN: Final = 0x0F
_SS2: Final = 0x8E
_SS3: Final = 0x8F
_S001_OPTIONAL_BYTES: Final = 11  # two separators and the 6 + 3 positions of 0080/0133.
_BMP_LAST: Final = 0xFFFF
_EXTENSION_LEVELS: Final = frozenset({Charset.UNOW, Charset.UNOX})
_REGISTER_TAIL: Final = re.compile(rb"[\x20-\x2f]*[\x30-\x7e]")
_REVISED: Final = re.compile(rb"[\x40-\x7e]")
_POSITIONS_94: Final = 94
_POSITIONS_96: Final = 96
_MIN_PRIVATE_WIDTH: Final = 2
_BUILTIN_WIDTHS: Final = {4: 2, 5: 2, 6: 3}
_MIN_COLUMN_SEVEN_WIDTH: Final = 4
_FINAL_BYTE_RANGE: Final = range(0x30, 0x7F)
_DOSC_WITHOUT_STANDARD_RETURN: Final = {
    **dict.fromkeys(b"@CE", "utf-16-be"),  # ISO-IR 162, 174, 176 (UCS-2)
    **dict.fromkeys(b"ADF", "utf-32-be"),  # ISO-IR 163, 175, 177 (UCS-4)
    **dict.fromkeys(b"GHI", "utf-8"),  # ISO-IR 190–192
    **dict.fromkeys(b"JKL", "utf-16-be"),  # ISO-IR 193–195 (UTF-16)
}
_LEVEL_ONE_FINALS: Final = b"@AGJ"
_LEVEL_TWO_FINALS: Final = b"CDHK"
# ISO/IEC 10646-1:2000, Annex B.1 and B.2. B.1 adds restrictions to B.2
# for level 1. Both levels exclude Hangul Jamo and the three mark blocks.
_LEVEL_TWO_RANGES: Final = (
    "0300-036F 0483-0486 0591-05A1 05A3-05AF 05C4 093C 0953-0954 09BC 09D7 0A3C "
    "0A70-0A71 0ABC 0B3C 0B56-0B57 0BD7 0C55-0C56 0CD5-0CD6 0D57 0F39 1100-11FF "
    "20D0-20FF 302A-302F 3099-309A FE20-FE2F"
)
_LEVEL_ONE_ADDITIONAL_RANGES: Final = (
    "0488-0489 05B0-05B9 05BB-05BD 05BF 05C1-05C2 064B-0655 0670 06D7-06E4 06E7-06E8 "
    "06EA-06ED 0711 0730-074A 07A6-07B0 0901-0903 093E-094D 0951-0952 0962-0963 0981-0983 "
    "09BE-09C4 09C7-09C8 09CB-09CD 09E2-09E3 0A02 0A3E-0A42 0A47-0A48 0A4B-0A4D 0A81-0A83 "
    "0ABE-0AC5 0AC7-0AC9 0ACB-0ACD 0B01-0B03 0B3E-0B43 0B47-0B48 0B4B-0B4D 0B82-0B83 "
    "0BBE-0BC2 0BC6-0BC8 0BCA-0BCD 0C01-0C03 0C3E-0C44 0C46-0C48 0C4A-0C4D 0C82-0C83 "
    "0CBE-0CC4 0CC6-0CC8 0CCA-0CCD 0D02-0D03 0D3E-0D43 0D46-0D48 0D4A-0D4D 0D82-0D83 "
    "0DCA 0DCF-0DD4 0DD6 0DD8-0DDF 0DF2-0DF3 0E31 0E34-0E3A 0E47-0E4E 0EB1 0EB4-0EB9 "
    "0EBB-0EBC 0EC8-0ECD 0F18-0F19 0F35 0F37 0F3E-0F3F 0F71-0F84 0F86-0F87 0F90-0F97 "
    "0F99-0FBC 0FC6 102C-1032 1036-1039 1056-1059 17B4-17D3 18A9 FB1E"
)


def _codepoints(ranges: str) -> frozenset[str]:
    result: set[str] = set()
    for token in ranges.split():
        start, _, stop = token.partition("-")
        result.update(chr(point) for point in range(int(start, 16), int(stop or start, 16) + 1))
    return frozenset(result)


_LEVEL_TWO_EXCLUDED: Final = _codepoints(_LEVEL_TWO_RANGES)
_LEVEL_ONE_EXCLUDED: Final = _LEVEL_TWO_EXCLUDED | _codepoints(_LEVEL_ONE_ADDITIONAL_RANGES)


class _Encoding(StrEnum):
    DEFAULT = ""
    ASCII = "1"
    EIGHT_BIT = "2"
    EBCDIC = "3"
    PC = "4"
    UCS2 = "5"
    UCS4 = "6"
    UTF8 = "7"
    UTF16 = "8"


_CODECS: Final = {
    _Encoding.ASCII: "ascii",
    _Encoding.EBCDIC: "cp500",
    _Encoding.PC: "cp850",
    _Encoding.UCS2: "utf-16-be",
    _Encoding.UCS4: "utf-32-be",
    _Encoding.UTF8: "utf-8",
    _Encoding.UTF16: "utf-16-be",
}
_BOMS: Final = {
    _Encoding.UCS2: ((BOM_UTF16_BE, "utf-16-be"), (BOM_UTF16_LE, "utf-16-le")),
    _Encoding.UTF16: ((BOM_UTF16_BE, "utf-16-be"), (BOM_UTF16_LE, "utf-16-le")),
    _Encoding.UCS4: ((BOM_UTF32_BE, "utf-32-be"), (BOM_UTF32_LE, "utf-32-le")),
    _Encoding.UTF8: ((BOM_UTF8, "utf-8"),),
}


def _wire_codec(encoding: _Encoding, charset: Charset) -> str | None:
    if encoding in (_Encoding.DEFAULT, _Encoding.EIGHT_BIT):
        return None if charset in _EXTENSION_LEVELS else _ENCODINGS.get(charset, "ascii")
    return _CODECS[encoding]


def _check_ucs2(encoding: _Encoding, value: str) -> None:
    if encoding is _Encoding.UCS2 and any(ord(char) > _BMP_LAST for char in value):
        raise EdifactError(EdifactCode.SYNTAX)


@dataclass(frozen=True, slots=True)
class _GraphicSet:
    codec: str
    width: int = 1
    extended: bool = False
    prefix: bytes = b""
    substitutions: str | None = None
    table: Mapping[bytes, str] | None = None

    def decode(self, raw: bytes, offset: int, *, right: bool) -> str:
        first, last = (_GR_FIRST, _GR_LAST) if right else (_GL_FIRST, _GL_LAST)
        if not self.extended:
            first += 1
            last -= 1
        encoded = raw[offset : offset + self.width]
        if len(encoded) != self.width or any(not first <= octet <= last for octet in encoded):
            raise EdifactError(EdifactCode.SYNTAX)
        if self.table is not None:
            char = self.table.get(bytes(octet & 0x7F for octet in encoded))
            if char is None:
                raise EdifactError(EdifactCode.SYNTAX)
            return char
        if self.codec == "ascii":
            char = chr(encoded[0] & 0x7F)
            if self.substitutions is not None:
                return char.translate(
                    str.maketrans(self.substitutions[::2], self.substitutions[1::2])
                )
            return char
        return (self.prefix + bytes(octet | _HIGH_BIT for octet in encoded)).decode(self.codec)


_ASCII: Final = _GraphicSet("ascii")
_SINGLE_94: Final = {
    ord("B"): _ASCII,  # ISO-IR 6
    ord("A"): _GraphicSet("ascii", substitutions="#£"),  # ISO-IR 4
    ord("J"): _GraphicSet("ascii", substitutions="\\¥~‾"),  # ISO-IR 14
    ord("I"): _GraphicSet("euc_jp", prefix=b"\x8e"),  # ISO-IR 13
}
_SINGLE_96: Final = {
    ord(registration): _GraphicSet(codec, extended=True)
    for registration, codec in (
        ("A", "iso8859_1"),
        ("B", "iso8859_2"),
        ("C", "iso8859_3"),
        ("D", "iso8859_4"),
        ("F", "iso8859_7"),
        ("G", "iso8859_6"),
        ("H", "iso8859_8"),
        ("L", "iso8859_5"),
        ("M", "iso8859_9"),
        ("b", "iso8859_15"),
    )
}
_MULTI_94: Final = {
    ord("A"): _GraphicSet("gb2312", 2),  # ISO-IR 58
    ord("B"): _GraphicSet("euc_jp", 2),  # ISO-IR 87
    ord("C"): _GraphicSet("euc_kr", 2),  # ISO-IR 149
    ord("D"): _GraphicSet("euc_jp", 2, prefix=b"\x8f"),  # ISO-IR 159
}
_SLOTS_94: Final = b"()*+"
_SLOTS_96: Final = b"-./"
_SHORT_MULTI_G0: Final = b"@AB"
_SHIFT_LEFT: Final = {ord("n"): 2, ord("o"): 3}
_SHIFT_RIGHT: Final = {ord("~"): 1, ord("}"): 2, ord("|"): 3}
_SHIFT_ONCE: Final = {ord("N"): 2, ord("O"): 3}


@dataclass(frozen=True, slots=True)
class _Designation:
    extended: bool
    multibyte: bool
    tail: bytes
    revision: bytes | None


@dataclass(frozen=True, slots=True)
class Iso2022GraphicSet:
    """A local ISO-IR graphic table keyed by GL code positions."""

    registration: int
    tail: bytes
    positions: int
    characters: Mapping[bytes, str]
    revision: bytes | None = None

    def __post_init__(self) -> None:
        if (
            self.registration < 1
            or self.positions not in (_POSITIONS_94, _POSITIONS_96)
            or not _REGISTER_TAIL.fullmatch(self.tail)
            or (self.revision is not None and not _REVISED.fullmatch(self.revision))
        ):
            raise ValueError("Invalid ISO-IR graphic designation")
        table = dict(self.characters)
        width = len(next(iter(table), b""))
        start, stop = (0x21, 0x7E) if self.positions == _POSITIONS_94 else (0x20, 0x7F)
        if not width or any(
            len(key) != width
            or any(not start <= octet <= stop for octet in key)
            or len(value) != 1
            or not value.isprintable()
            or "\ud800" <= value <= "\udfff"
            for key, value in table.items()
        ):
            raise ValueError("Invalid ISO-IR graphic mapping")
        if width > 1 and not _supports_width(self.tail[-1], width):
            raise ValueError("ISO-IR graphic width disagrees with its designation")
        object.__setattr__(self, "characters", MappingProxyType(table))


def _supports_width(final: int, width: int) -> bool:
    column = final >> 4
    match column:
        case 3:
            return width >= _MIN_PRIVATE_WIDTH
        case 7:
            return width >= _MIN_COLUMN_SEVEN_WIDTH
        case _:
            return _BUILTIN_WIDTHS.get(column) == width


def _local_graphics(assets: tuple[Iso2022GraphicSet, ...]) -> dict[_Designation, _GraphicSet]:
    result: dict[_Designation, _GraphicSet] = {}
    for asset in assets:
        width = len(next(iter(asset.characters)))
        extended = asset.positions == _POSITIONS_96
        key = _Designation(extended, width > 1, asset.tail, asset.revision)
        if key in result or (
            width == 1 and not extended and asset.tail == b"B" and asset.revision is None
        ):
            raise ValueError("Duplicate or reserved ISO-IR graphic designation")
        result[key] = _GraphicSet("", width, extended, table=asset.characters)
    return result


class _ExtensionDecoder:
    def __init__(
        self,
        source: bytes,
        service: ServiceChars,
        charset: Charset,
        graphics: Mapping[_Designation, _GraphicSet],
    ) -> None:
        self.source = source
        self.service = service
        self.level = charset
        self.graphics = graphics
        self.position = 0
        self.in_data = True  # S001 has already been consumed.
        self.released = False
        self.marked = False
        self.slots: list[_GraphicSet | None] = [_ASCII, None, None, None]
        self.left = 0
        self.right = 1
        self.once: int | None = None
        self.separators = service.separators()

    def take(self) -> int:
        if self.position >= len(self.source):
            raise EdifactError(EdifactCode.SYNTAX)
        byte = self.source[self.position]
        self.position += 1
        return byte

    def _escape(self) -> str:
        if not self.in_data or self.released or self.once is not None:
            raise EdifactError(EdifactCode.SYNTAX)
        prefix = self.take()
        if prefix == ord("%"):
            return self._other_coding_system()
        if self.level is Charset.UNOW:
            raise EdifactError(EdifactCode.PROFILE)
        if prefix in _SHIFT_LEFT:
            self.left = _SHIFT_LEFT[prefix]
        elif prefix in _SHIFT_RIGHT:
            self.right = _SHIFT_RIGHT[prefix]
        elif prefix in _SHIFT_ONCE:
            self.once = _SHIFT_ONCE[prefix]
        else:
            self._designate(prefix)
        return ""

    def _other_coding_system(self) -> str:
        token = self.take()
        standard = token == _UTF8_ENTER[0]
        designator = self.take() if token == ord("/") else token
        codec = "utf-8" if standard else _DOSC_WITHOUT_STANDARD_RETURN.get(designator)
        if (
            codec is None
            or (not standard and token != ord("/"))
            or (self.level is Charset.UNOW and codec != "utf-8")
        ):
            raise EdifactError(EdifactCode.PROFILE)
        start = self.position
        marker = _UNICODE_RETURN.encode(codec)
        size = len(marker) // len(_UNICODE_RETURN)
        stop = self.source.find(marker, start)
        while stop >= 0 and (stop - start) % size:
            stop = self.source.find(marker, stop + 1)
        if stop < 0:
            raise EdifactError(EdifactCode.SYNTAX)
        value = self.source[start:stop].decode(codec)
        if not standard and designator in b"@CE":
            _check_ucs2(_Encoding.UCS2, value)
        if not standard and (
            (designator in _LEVEL_ONE_FINALS and not _LEVEL_ONE_EXCLUDED.isdisjoint(value))
            or (designator in _LEVEL_TWO_FINALS and not _LEVEL_TWO_EXCLUDED.isdisjoint(value))
        ):
            raise EdifactError(EdifactCode.SYNTAX)
        if not value or any(
            char in self.separators | {self.service.release, _EXTENSION_MARKER} for char in value
        ):
            raise EdifactError(EdifactCode.SYNTAX)
        self.position = stop + len(marker)
        if not standard:
            # ECMA-35 15.4.2, return via the newly invoked coding system.
            self.slots = [_ASCII, None, None, None]
            self.left, self.right = 0, 1
        return self._mark(value)

    def _designate(self, prefix: int) -> None:
        revision = None
        if prefix == ord("&"):
            revision = bytes([self.take()])
            if not _REVISED.fullmatch(revision) or self.take() != _ESC:
                raise EdifactError(EdifactCode.SYNTAX)
            prefix = self.take()
        multibyte = prefix == ord("$")
        selector = self.take() if multibyte else prefix
        if multibyte and selector in _SHORT_MULTI_G0:
            slot, extended, tail = 0, False, bytes([selector])
        elif selector in _SLOTS_94:
            slot, extended, tail = _SLOTS_94.index(selector), False, self._designation_tail()
        elif selector in _SLOTS_96:
            slot, extended, tail = 1 + _SLOTS_96.index(selector), True, self._designation_tail()
        else:
            raise EdifactError(EdifactCode.PROFILE)
        key = _Designation(extended, multibyte, tail, revision)
        graphic = self.graphics.get(key)
        if graphic is None and revision is None and len(tail) == 1:
            if extended and not multibyte:
                graphic = _SINGLE_96.get(tail[0])
            elif not extended:
                graphic = (_MULTI_94 if multibyte else _SINGLE_94).get(tail[0])
        if graphic is None:
            raise EdifactError(EdifactCode.PROFILE)
        self.slots[slot] = graphic

    def _designation_tail(self) -> bytes:
        start = self.position
        while (byte := self.take()) in range(0x20, 0x30):
            pass
        if byte not in _FINAL_BYTE_RANGE:
            raise EdifactError(EdifactCode.SYNTAX)
        return self.source[start : self.position]

    def _ascii(self, char: str) -> str:
        if self.released:
            self.released = False
        elif char == self.service.release:
            self.released = True
        elif char == self.service.terminator:
            self.in_data = False
            self.marked = False
        elif char == self.service.element:
            self.in_data = True
            self.marked = False
        elif char in self.separators:
            self.marked = False
        return char

    def _mark(self, value: str) -> str:
        if self.marked:
            return value
        self.marked = True
        return _EXTENSION_MARKER + value

    def _invoke(self, byte: int) -> None:
        if not self.in_data or self.released or self.once is not None:
            raise EdifactError(EdifactCode.SYNTAX)
        if byte in (_SHIFT_OUT, _SHIFT_IN):
            self.left = int(byte == _SHIFT_OUT)
        else:
            self.once = 2 if byte == _SS2 else 3

    def _graphic(self, byte: int) -> str:
        right = byte >= _HIGH_BIT
        slot = self.once if self.once is not None else (self.right if right else self.left)
        graphic = self.slots[slot]
        if graphic is _ASCII and not right and self.once is None:
            return self._ascii(chr(byte))
        if graphic is None or not self.in_data or self.released:
            raise EdifactError(EdifactCode.SYNTAX)
        if byte == _GL_FIRST and not graphic.extended and self.once is None:
            return " "
        value = graphic.decode(self.source, self.position - 1, right=right)
        if value in self.separators or value == self.service.release:
            raise EdifactError(EdifactCode.SYNTAX)
        self.position += graphic.width - 1
        self.once = None
        return self._mark(value)

    def decode(self) -> Iterator[str]:
        while self.position < len(self.source):
            byte = self.take()
            if byte == _ESC:
                yield self._escape()
            elif self.level is Charset.UNOW:
                if byte >= _HIGH_BIT:
                    raise EdifactError(EdifactCode.SYNTAX)
                yield self._ascii(chr(byte))
            elif byte in (_SHIFT_OUT, _SHIFT_IN, _SS2, _SS3):
                self._invoke(byte)
            else:
                yield self._graphic(byte)
        if self.once is not None or self.released:
            raise EdifactError(EdifactCode.SYNTAX)


def _decoded(
    source: bytes, *, max_segment_chars: int, graphics: Mapping[_Designation, _GraphicSet]
) -> Iterator[str]:
    # ISO 9735-1 section 6 bootstraps the service advice and S001 in ISO 646.
    prefix = _Characters((source[:max_segment_chars].decode("latin-1"),))
    prefix.line_breaks(preserve=False)
    syntax = _setup(prefix, preserve_layout=False)
    header = prefix.position
    start = header + _SYNTAX_PREFIX_LENGTH
    for stop in range(start, min(start + _S001_OPTIONAL_BYTES + 1, len(source))):
        optional = source[start:stop]
        if optional and not optional.startswith(syntax.service.component.encode("ascii")):
            break
        identifier = source[header + len(b"UNB+") : stop]
        try:
            components = tuple(identifier.decode("ascii").split(syntax.service.component))
            code = _syntax_encoding(components, syntax.version)
        except (EdifactError, UnicodeDecodeError):
            continue
        if (
            suffix := _body_encoding(source, stop, syntax.charset, code, syntax.service, graphics)
        ) is not None:
            yield source[:stop].decode("ascii")
            yield from suffix
            return
    raise EdifactError(EdifactCode.SYNTAX)


def _body_encoding(
    source: bytes,
    stop: int,
    charset: Charset,
    code: str,
    service: ServiceChars,
    graphics: Mapping[_Designation, _GraphicSet],
) -> Iterator[str] | None:
    try:
        encoding = _Encoding(code)
    except ValueError:
        if source.startswith(service.element.encode("ascii"), stop):
            raise EdifactError(EdifactCode.PROFILE) from None
        return None
    codec = _wire_codec(encoding, charset)
    for bom, unicode_codec in _BOMS.get(encoding, ()):
        if source.startswith(bom, stop):
            stop += len(bom)
            codec = unicode_codec
            break
    if not source.startswith(service.element.encode(codec or "ascii"), stop):
        return None
    if codec is None:
        return _ExtensionDecoder(source[stop:], service, charset, graphics).decode()
    return _decode_body(source, stop, codec, encoding)


def _decode_body(source: bytes, stop: int, codec: str, encoding: _Encoding) -> Iterator[str]:
    decoded = source[stop:].decode(codec)
    _check_ucs2(encoding, decoded)
    if _EXTENSION_MARKER in decoded:
        raise EdifactError(EdifactCode.SYNTAX)
    yield decoded


def read_encoded_interchange(
    source: bytes,
    *,
    limits: EdifactLimits = EdifactLimits(),
    preserve_layout: bool = False,
    graphic_sets: tuple[Iso2022GraphicSet, ...] = (),
) -> Interchange:
    """Decode and validate the envelopes of exactly one byte interchange."""
    if len(source) > limits.max_interchange_bytes:
        raise EdifactError(EdifactCode.LIMIT)
    try:
        stream = _read_interchanges(
            _decoded(
                source,
                max_segment_chars=limits.max_segment_chars,
                graphics=_local_graphics(graphic_sets),
            ),
            limits,
            preserve_layout=preserve_layout,
            extension_marks=True,
        )
        document = next(stream, None)
        if document is None or next(stream, None) is not None:
            raise EdifactError(EdifactCode.SYNTAX)
    except UnicodeDecodeError:
        raise EdifactError(EdifactCode.SYNTAX) from None
    if preserve_layout:
        digest = sha256("".join(serialize_interchange(document)).encode()).digest()
        return replace(document, _wire=_WireEncoding(source, digest))
    return document


def serialize_encoded_interchange(document: Interchange) -> bytes:
    """Write the declared repertoire, retaining original bytes for unedited input."""
    text = "".join(serialize_interchange(document))
    original = document._wire
    if original is not None and sha256(text.encode()).digest() == original.decoded_digest:
        return original.octets
    try:
        code = _syntax_encoding(document.header.composite(0), document.version)
        try:
            encoding = _Encoding(code)
        except ValueError:
            raise EdifactError(EdifactCode.PROFILE) from None
        codec = _wire_codec(encoding, document.charset)
        if codec is None:
            return _NON_ASCII_BYTES.sub(
                lambda match: b"\x1b%" + _UTF8_ENTER + match[0] + _UNICODE_RETURN.encode(),
                text.encode(),
            )
        start = _Characters((text,))
        start.line_breaks(preserve=False)
        _setup(start, preserve_layout=False)
        split = text.index(document.service.element, start.position + _SYNTAX_PREFIX_LENGTH)
        body = text[split:]
        _check_ucs2(encoding, body)
        return text[:split].encode("ascii") + body.encode(codec)
    except UnicodeEncodeError:
        raise EdifactError(EdifactCode.SYNTAX) from None

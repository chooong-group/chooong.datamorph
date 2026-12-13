"""Decode an EDIFACT interchange with its declared ISO 9735 repertoire."""

import re
from collections.abc import Iterator
from dataclasses import dataclass, replace
from hashlib import sha256
from typing import Final

from chooong.datamorph_specialized.edifact import (
    _ENCODINGS,
    _EXTENSION_MARKER,
    Charset,
    EdifactCode,
    EdifactError,
    EdifactLimits,
    Interchange,
    ServiceChars,
    _Characters,
    _read_interchanges,
    _setup,
    _WireEncoding,
    serialize_interchange,
)

_ESC: Final = 0x1B
_UTF8_ENTER: Final = b"%G"
_UTF8_RETURN: Final = b"\x1b%@"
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


@dataclass(frozen=True, slots=True)
class _GraphicSet:
    codec: str
    width: int = 1
    extended: bool = False
    prefix: bytes = b""
    substitutions: str | None = None

    def decode(self, raw: bytes, offset: int, *, right: bool) -> str:
        first, last = (_GR_FIRST, _GR_LAST) if right else (_GL_FIRST, _GL_LAST)
        if not self.extended:
            first += 1
            last -= 1
        encoded = raw[offset : offset + self.width]
        if len(encoded) != self.width or any(not first <= octet <= last for octet in encoded):
            raise EdifactError(EdifactCode.SYNTAX)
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
_SLOTS_96: Final = b",-./"
_SHIFT_LEFT: Final = {ord("n"): 2, ord("o"): 3}
_SHIFT_RIGHT: Final = {ord("~"): 1, ord("}"): 2, ord("|"): 3}
_SHIFT_ONCE: Final = {ord("N"): 2, ord("O"): 3}


class _ExtensionDecoder:
    def __init__(self, source: bytes, service: ServiceChars, charset: Charset) -> None:
        self.source = source
        self.service = service
        self.level = charset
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
        if self.source.startswith(_UTF8_ENTER, self.position):
            start = self.position + len(_UTF8_ENTER)
            stop = self.source.find(_UTF8_RETURN, start)
            if stop < 0:
                raise EdifactError(EdifactCode.SYNTAX)
            value = self.source[start:stop].decode("utf-8")
            if not value or any(char in value for char in self.separators | {self.service.release}):
                raise EdifactError(EdifactCode.SYNTAX)
            self.position = stop + len(_UTF8_RETURN)
            if _EXTENSION_MARKER in value:
                raise EdifactError(EdifactCode.SYNTAX)
            return self._mark(value)
        if self.level is Charset.UNOW:
            raise EdifactError(EdifactCode.PROFILE)
        prefix = self.take()
        if prefix in _SHIFT_LEFT:
            self.left = _SHIFT_LEFT[prefix]
        elif prefix in _SHIFT_RIGHT:
            self.right = _SHIFT_RIGHT[prefix]
        elif prefix in _SHIFT_ONCE:
            self.once = _SHIFT_ONCE[prefix]
        else:
            self._designate(prefix)
        return ""

    def _designate(self, prefix: int) -> None:
        if prefix == ord("$"):
            middle = self.take()
            if middle in _SLOTS_94:
                slot, last = _SLOTS_94.index(middle), self.take()
            else:
                slot, last = 0, middle
            graphic = _MULTI_94.get(last)
        elif prefix in _SLOTS_94:
            slot, graphic = _SLOTS_94.index(prefix), _SINGLE_94.get(self.take())
        elif prefix in _SLOTS_96:
            slot, graphic = _SLOTS_96.index(prefix), _SINGLE_96.get(self.take())
        else:
            raise EdifactError(EdifactCode.PROFILE)
        if graphic is None:
            raise EdifactError(EdifactCode.PROFILE)
        self.slots[slot] = graphic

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


def _decoded(source: bytes, *, max_segment_chars: int) -> Iterator[str]:
    # ISO 9735-1 section 6 bootstraps the service advice and S001 in ISO 646.
    prefix = _Characters((source[:max_segment_chars].decode("latin-1"),))
    prefix.line_breaks(preserve=False)
    syntax = _setup(prefix, preserve_layout=False)
    header = prefix.position
    separator = syntax.service.element.encode("ascii")
    stop = source.find(separator, header + len(b"UNB+"), header + max_segment_chars)
    if stop < 0:
        raise EdifactError(EdifactCode.SYNTAX)
    yield source[: stop + 1].decode("ascii")
    remainder = source[stop + 1 :]
    if syntax.charset in (Charset.UNOW, Charset.UNOX):
        yield from _ExtensionDecoder(remainder, syntax.service, syntax.charset).decode()
    else:
        decoded = remainder.decode(_ENCODINGS.get(syntax.charset, "ascii"))
        if _EXTENSION_MARKER in decoded:
            raise EdifactError(EdifactCode.SYNTAX)
        yield decoded


def read_encoded_interchange(
    source: bytes, *, limits: EdifactLimits = EdifactLimits(), preserve_layout: bool = False
) -> Interchange:
    """Decode and validate the envelopes of exactly one byte interchange."""
    if len(source) > limits.max_interchange_chars * 4:
        raise EdifactError(EdifactCode.LIMIT)
    try:
        stream = _read_interchanges(
            _decoded(source, max_segment_chars=limits.max_segment_chars),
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
        if document.charset in (Charset.UNOW, Charset.UNOX):
            return _NON_ASCII_BYTES.sub(
                lambda match: b"\x1b%G" + match[0] + _UTF8_RETURN, text.encode()
            )
        return text.encode(_ENCODINGS.get(document.charset, "ascii"))
    except UnicodeEncodeError:
        raise EdifactError(EdifactCode.SYNTAX) from None

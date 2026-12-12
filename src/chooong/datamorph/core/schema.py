"""Lossless scalar mappings between text files and Polars."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from types import MappingProxyType
from typing import Final, Literal, cast

import polars as pl
from polars.datatypes import DataTypeClass
from polars.exceptions import PolarsError

from chooong.datamorph.core.config import _TextColumn
from chooong.datamorph.core.errors import SchemaError

_INTEGER_TYPES = MappingProxyType(
    {
        dtype.__name__: dtype
        for dtype in (
            pl.Int8,
            pl.Int16,
            pl.Int32,
            pl.Int64,
            pl.Int128,
            pl.UInt8,
            pl.UInt16,
            pl.UInt32,
            pl.UInt64,
            pl.UInt128,
        )
    }
)
_SCALAR_TYPES = MappingProxyType(
    {**_INTEGER_TYPES, "String": pl.String, "Boolean": pl.Boolean, "Null": pl.Null}
)
_DECIMAL_TYPE = re.compile(r"Decimal\(([0-9]{1,2}),\s*([0-9]{1,2})\)")
_DATETIME_TYPE = re.compile(r"Datetime\((ms|us|ns),\s*([^,()\s]+)\)")
_INTEGER_VALUE = re.compile(r"[+-]?[0-9]{1,39}")
_DECIMAL_VALUE = re.compile(r"[+-]?([0-9]+)(?:\.([0-9]+))?")
_DATETIME_VALUE = re.compile(
    r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})"
    r"(?:\.([0-9]{1,9}))?(Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])"
)
_UNIT_DIGITS = MappingProxyType({"ms": 3, "us": 6, "ns": 9})
_TICKS_PER_SECOND: Final = MappingProxyType({"ms": 1000, "us": 1_000_000, "ns": 1_000_000_000})
_MAX_DECIMAL_PRECISION: Final = 38
_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_FIRST_SECOND: Final = -62_135_596_800  # 0001-01-01T00:00:00Z
_LAST_SECOND: Final = 253_402_300_799  # 9999-12-31T23:59:59Z
_DATETIME_LIMIT: Final = 2**63


def _text_dtype(name: str) -> pl.DataType | type[pl.DataType]:
    if name in _SCALAR_TYPES:
        return _SCALAR_TYPES[name]
    if match := _DECIMAL_TYPE.fullmatch(name):
        precision, scale = map(int, match.groups())
        if 1 <= precision <= _MAX_DECIMAL_PRECISION and 0 <= scale <= precision:
            return pl.Decimal(precision, scale)
    if match := _DATETIME_TYPE.fullmatch(name):
        unit = cast(Literal["ms", "us", "ns"], match[1])
        dtype = pl.Datetime(unit, match[2])
        # Validate the time zone with the runtime that will decode the batches.
        pl.Series(dtype=dtype)
        return dtype
    raise ValueError(f"unsupported text type {name!r}")


def _decimal(value: object, dtype: pl.Decimal, *, trim_trailing_zeros: bool = False) -> Decimal:
    if isinstance(value, str) and (match := _DECIMAL_VALUE.fullmatch(value)):
        whole = match[1].lstrip("0")
        fraction = match[2] or ""
        if trim_trailing_zeros:
            fraction = fraction.rstrip("0")
        precision = dtype.precision if dtype.precision is not None else _MAX_DECIMAL_PRECISION
        if len(whole) <= precision - dtype.scale and len(fraction) <= dtype.scale:
            # Remove leading zeros before constructing large coefficients.
            unsigned = (whole or "0") + ("." + fraction if fraction else "")
            return Decimal(("-" if value.startswith("-") else "") + unsigned)
    raise ValueError("expected a fixed-point string within the declared precision and scale")


def _timestamp(value: object, dtype: pl.Datetime) -> int:
    if isinstance(value, str) and (match := _DATETIME_VALUE.fullmatch(value)):
        digits = _UNIT_DIGITS[dtype.time_unit]
        fraction = match[2] or ""
        if match[3] != "-00:00" and not fraction[digits:].rstrip("0"):
            try:
                instant = datetime.fromisoformat(match[1] + match[3]) - _EPOCH
            except ValueError:
                raise ValueError("invalid ISO 8601 date or time") from None
            seconds = instant.days * 86_400 + instant.seconds
            ticks = seconds * _TICKS_PER_SECOND[dtype.time_unit]
            ticks += int(fraction[:digits].ljust(digits, "0"))
            if (
                _FIRST_SECOND <= seconds <= _LAST_SECOND
                and -_DATETIME_LIMIT <= ticks < _DATETIME_LIMIT
            ):
                return ticks
    raise ValueError("expected a representable ISO 8601 timestamp with an explicit UTC offset")


@dataclass(frozen=True, slots=True)
class _IntegerBounds:
    minimum: int
    maximum: int

    @classmethod
    def for_type(cls, name: str) -> _IntegerBounds:
        if name.startswith("UInt"):
            return cls(0, 2 ** int(name[4:]) - 1)
        limit = 2 ** (int(name[3:]) - 1)
        return cls(-limit, limit - 1)

    def parse(self, value: object, *, csv: bool) -> int:
        if csv and isinstance(value, str) and _INTEGER_VALUE.fullmatch(value):
            value = int(value)
        if (
            isinstance(value, int)
            and not isinstance(value, bool)
            and (self.minimum <= value <= self.maximum)
        ):
            return value
        raise ValueError("expected an integer in the declared range")


def _boolean(value: object, *, csv: bool) -> bool:
    if isinstance(value, bool):
        return value
    if csv and value in ("true", "false"):
        return value == "true"
    raise ValueError("expected true or false")


def _string(value: object) -> str:
    if isinstance(value, str):
        if not value.isascii():
            try:
                value.encode("utf-8")
            except UnicodeEncodeError:
                raise ValueError("expected a string of Unicode scalar values") from None
        return value
    raise ValueError("expected a string")


type _Scalar = str | int | bool | Decimal | None


@dataclass(frozen=True, slots=True)
class _Column:
    name: str
    dtype: pl.DataType | type[pl.DataType]
    bounds: _IntegerBounds | None

    @classmethod
    def from_config(cls, column: _TextColumn) -> _Column:
        _valid_name(column.name)
        try:
            dtype = _text_dtype(column.dtype)
        except (ValueError, PolarsError):
            raise SchemaError(
                f"column {column.name!r}: unsupported text type {column.dtype!r}"
            ) from None
        bounds = _IntegerBounds.for_type(column.dtype) if dtype.is_integer() else None
        return cls(column.name, dtype, bounds)

    @property
    def storage_dtype(self) -> pl.DataType | type[pl.DataType]:
        return pl.Int64 if isinstance(self.dtype, pl.Datetime) else self.dtype

    def parse(self, value: object, *, csv: bool) -> _Scalar:
        if value is None:
            return None
        if self.dtype is pl.String:
            return _string(value)
        if self.dtype is pl.Boolean:
            return _boolean(value, csv=csv)
        if self.bounds is not None:
            return self.bounds.parse(value, csv=csv)
        if isinstance(self.dtype, pl.Decimal):
            return _decimal(value, self.dtype)
        if isinstance(self.dtype, pl.Datetime):
            return _timestamp(value, self.dtype)
        raise ValueError("expected null")


def _valid_name(name: str) -> None:
    if not name or "\0" in name:
        raise ValueError(f"invalid text column name {name!r}")
    name.encode("utf-8")


def _check_parquet_type(name: str, dtype: pl.DataType | DataTypeClass) -> None:
    if (
        isinstance(dtype, pl.Decimal)
        and dtype.precision is not None
        and dtype.precision > _MAX_DECIMAL_PRECISION
    ):
        # The reader can expose Decimal256 metadata but cannot decode its values.
        raise SchemaError(f"column {name!r}: unsupported Parquet type {dtype}")
    if isinstance(dtype, pl.Struct):
        for field in dtype.fields:
            _check_parquet_type(f"{name}.{field.name}", field.dtype)
    elif isinstance(dtype, (pl.Array, pl.List)):
        _check_parquet_type(f"{name}[]", dtype.inner)

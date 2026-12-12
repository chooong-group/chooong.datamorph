"""Lossless scalar mappings between text files and Polars."""

from __future__ import annotations

import base64
import math
import re
import struct
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from types import MappingProxyType
from typing import Final

import polars as pl
from polars.datatypes import DataTypeClass
from polars.exceptions import PolarsError

from chooong.datamorph.core.config import TextColumn
from chooong.datamorph.core.dtypes import MAX_DECIMAL_PRECISION, parse_dtype
from chooong.datamorph.core.errors import ResourceLimitError, SchemaError

MAX_PRECISION: Final = MAX_DECIMAL_PRECISION
INTEGER_VALUE = re.compile(r"[+-]?[0-9]{1,39}")
DECIMAL_VALUE = re.compile(r"[+-]?([0-9]+)(?:\.([0-9]+))?")
DATETIME_VALUE = re.compile(
    r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})"
    r"(?:\.([0-9]{1,9}))?(Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])?"
)
UNIT_DIGITS = MappingProxyType({"ms": 3, "us": 6, "ns": 9})
TICKS_PER_SECOND: Final = MappingProxyType({"ms": 1000, "us": 1_000_000, "ns": 1_000_000_000})
EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
FIRST_SECOND: Final = -62_135_596_800  # 0001-01-01T00:00:00Z
LAST_SECOND: Final = 253_402_300_799  # 9999-12-31T23:59:59Z
DATETIME_LIMIT: Final = 2**63


def decimal(value: object, dtype: pl.Decimal, *, trim_trailing_zeros: bool = False) -> Decimal:
    if isinstance(value, str) and (match := DECIMAL_VALUE.fullmatch(value)):
        whole = match[1].lstrip("0")
        fraction = match[2] or ""
        if trim_trailing_zeros:
            fraction = fraction.rstrip("0")
        precision = dtype.precision if dtype.precision is not None else MAX_PRECISION
        if len(whole) <= precision - dtype.scale and len(fraction) <= dtype.scale:
            # Remove leading zeros before constructing large coefficients.
            unsigned = (whole or "0") + ("." + fraction if fraction else "")
            return Decimal(("-" if value.startswith("-") else "") + unsigned)
    raise ValueError("expected a fixed-point string within the declared precision and scale")


def timestamp(value: object, dtype: pl.Datetime) -> int:
    if isinstance(value, str) and (match := DATETIME_VALUE.fullmatch(value)):
        offset = match[3]
        if (offset is None) != (dtype.time_zone is None):
            raise ValueError("timestamp offset must match the declared timezone policy")
        digits = UNIT_DIGITS[dtype.time_unit]
        fraction = match[2] or ""
        if match[3] != "-00:00" and not fraction[digits:].rstrip("0"):
            try:
                instant = datetime.fromisoformat(match[1] + (offset or "Z")) - EPOCH
            except ValueError:
                raise ValueError("invalid ISO 8601 date or time") from None
            seconds = instant.days * 86_400 + instant.seconds
            ticks = seconds * TICKS_PER_SECOND[dtype.time_unit]
            ticks += int(fraction[:digits].ljust(digits, "0"))
            if FIRST_SECOND <= seconds <= LAST_SECOND and -DATETIME_LIMIT <= ticks < DATETIME_LIMIT:
                return ticks
    raise ValueError("expected a representable ISO 8601 timestamp")


@dataclass(frozen=True, slots=True)
class IntegerBounds:
    minimum: int
    maximum: int

    @classmethod
    def for_type(cls, name: str) -> IntegerBounds:
        if name.startswith("UInt"):
            return cls(0, 2 ** int(name[4:]) - 1)
        limit = 2 ** (int(name[3:]) - 1)
        return cls(-limit, limit - 1)

    def parse(self, value: object, *, csv: bool) -> int:
        if csv and isinstance(value, str) and INTEGER_VALUE.fullmatch(value):
            value = int(value)
        if (
            isinstance(value, int)
            and not isinstance(value, bool)
            and (self.minimum <= value <= self.maximum)
        ):
            return value
        raise ValueError("expected an integer in the declared range")


def boolean(value: object, *, csv: bool) -> bool:
    if isinstance(value, bool):
        return value
    if csv and value in ("true", "false"):
        return value == "true"
    raise ValueError("expected true or false")


def string(value: object) -> str:
    if isinstance(value, str):
        if not value.isascii():
            try:
                value.encode("utf-8")
            except UnicodeEncodeError:
                raise ValueError("expected a string of Unicode scalar values") from None
        return value
    raise ValueError("expected a string")


type Scalar = str | int | bool | float | bytes | date | Decimal | None
type Cell = Scalar | list[Cell] | dict[str, Cell]

FLOAT_VALUE = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]+)?)(?:[eE][+-]?[0-9]+)?")
DATE_VALUE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
TIME_VALUE = re.compile(r"([01][0-9]|2[0-3]):([0-5][0-9]):([0-5][0-9])(?:\.([0-9]{1,9}))?")


def parse_float(value: object, *, csv: bool, narrow: bool) -> float:
    if csv and isinstance(value, str) and FLOAT_VALUE.fullmatch(value):
        value = Decimal(value)
    if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
        try:
            number = float(value)
            if narrow:
                number = struct.unpack("=f", struct.pack("=f", number))[0]
        except (OverflowError, struct.error):
            number = math.inf
        if math.isfinite(number) and (number or not value):
            return number
    raise ValueError("expected a finite float without overflow or underflow to zero")


def time(value: object) -> int:
    if isinstance(value, str) and (match := TIME_VALUE.fullmatch(value)):
        hour, minute, second = map(int, match.groups()[:3])
        return ((hour * 60 + minute) * 60 + second) * 10**9 + int((match[4] or "").ljust(9, "0"))
    raise ValueError("expected a time in HH:MM:SS with optional nanoseconds")


def binary(value: object) -> bytes:
    text = string(value)
    try:
        data = base64.b64decode(text, validate=True)
    except ValueError:
        raise ValueError("expected canonical base64") from None
    if base64.b64encode(data).decode("ascii") != text:
        raise ValueError("expected canonical base64")
    return data


def storage(dtype: pl.DataType | DataTypeClass) -> pl.DataType | DataTypeClass:
    match dtype:
        case pl.Datetime() | pl.Duration() | pl.Time():
            return pl.Int64()
        case pl.List(inner=inner):
            return pl.List(storage(inner))
        case pl.Array(inner=inner, size=size):
            return pl.Array(storage(inner), size)
        case pl.Struct(fields=fields):
            return pl.Struct({field.name: storage(field.dtype) for field in fields})
        case _:
            return dtype


def parse_date(value: object) -> date:
    if isinstance(value, str) and DATE_VALUE.fullmatch(value):
        return date.fromisoformat(value)
    raise ValueError("expected a date in YYYY-MM-DD format")


TEXT_PARSERS: MappingProxyType[DataTypeClass, Callable[[object], Scalar]] = MappingProxyType(
    {
        pl.String().base_type(): string,
        pl.Date().base_type(): parse_date,
        pl.Time().base_type(): time,
        pl.Binary().base_type(): binary,
    }
)


def scalar(value: object, dtype: pl.DataType | DataTypeClass, *, csv: bool) -> Scalar:
    if parser := TEXT_PARSERS.get(dtype.base_type()):
        return parser(value)
    if dtype == pl.Boolean:
        return boolean(value, csv=csv)
    if dtype.is_integer() or isinstance(dtype, pl.Duration):
        name = "Int64" if isinstance(dtype, pl.Duration) else dtype.base_type().__name__
        return IntegerBounds.for_type(name).parse(value, csv=csv)
    if dtype.is_float():
        return parse_float(value, csv=csv, narrow=dtype == pl.Float32)
    if isinstance(dtype, pl.Decimal):
        return decimal(value, dtype)
    if isinstance(dtype, pl.Datetime):
        return timestamp(value, dtype)
    raise ValueError("expected null")


def record_field(values: dict[str, object], name: str, *, missing_error: bool) -> object:
    if name not in values and missing_error:
        raise ValueError("missing field")
    return values.get(name)


def decode(
    value: object,
    dtype: pl.DataType | DataTypeClass,
    *,
    csv: bool,
    missing_error: bool,
    unknown_error: bool,
) -> Cell:
    if value is None:
        return None
    if isinstance(dtype, (pl.List, pl.Array)):
        if not isinstance(value, list) or (
            isinstance(dtype, pl.Array) and len(value) != dtype.size
        ):
            raise ValueError("expected an array with the declared length")
        return [
            decode(
                item,
                dtype.inner,
                csv=False,
                missing_error=missing_error,
                unknown_error=unknown_error,
            )
            for item in value
        ]
    if isinstance(dtype, pl.Struct):
        if not isinstance(value, dict):
            raise ValueError("expected an object")
        fields = {field.name: field.dtype for field in dtype.fields}
        if unknown_error and value.keys() - fields.keys():
            raise ValueError("unknown field")
        return {
            name: decode(
                record_field(value, name, missing_error=missing_error),
                child,
                csv=False,
                missing_error=missing_error,
                unknown_error=unknown_error,
            )
            for name, child in fields.items()
        }
    return scalar(value, dtype, csv=csv)


@dataclass(frozen=True, slots=True)
class Column:
    name: str
    dtype: pl.DataType
    bounds: IntegerBounds | None
    is_string: bool

    @classmethod
    def from_config(cls, column: TextColumn) -> Column:
        valid_name(column.name)
        try:
            dtype = parse_dtype(column.dtype)
        except (ValueError, PolarsError):
            raise SchemaError(
                f"column {column.name!r}: unsupported text type {column.dtype!r}"
            ) from None
        bounds = IntegerBounds.for_type(column.dtype) if dtype.is_integer() else None
        return cls(column.name, dtype, bounds, dtype == pl.String)

    @property
    def storage_dtype(self) -> pl.DataType | DataTypeClass:
        return storage(self.dtype)

    def parse(
        self, value: object, *, csv: bool, missing_error: bool = False, unknown_error: bool = True
    ) -> Cell:
        if value is None:
            return None
        if self.is_string:
            return string(value)
        if self.bounds is not None:
            return self.bounds.parse(value, csv=csv)
        return decode(
            value, self.dtype, csv=csv, missing_error=missing_error, unknown_error=unknown_error
        )


def check_json_structure(value: object, max_depth: int, max_nodes: int) -> None:
    stack = [iter((value,))]
    nodes = 0
    while stack:
        for item in stack[-1]:
            nodes += 1
            if nodes > max_nodes or len(stack) > max_depth + 1:
                raise ResourceLimitError("JSON structure exceeds its depth or node budget")
            if isinstance(item, dict):
                stack.append(iter(item.values()))
                break
            if isinstance(item, list):
                stack.append(iter(item))
                break
        else:
            stack.pop()


def valid_name(name: str) -> None:
    if not name or "\0" in name:
        raise ValueError(f"invalid text column name {name!r}")
    name.encode("utf-8")


def check_parquet_type(name: str, dtype: pl.DataType | DataTypeClass) -> None:
    if (
        isinstance(dtype, pl.Decimal)
        and dtype.precision is not None
        and dtype.precision > MAX_PRECISION
    ):
        # The reader can expose Decimal256 metadata but cannot decode its values.
        raise SchemaError(f"column {name!r}: unsupported Parquet type {dtype}")
    if isinstance(dtype, pl.Struct):
        for field in dtype.fields:
            check_parquet_type(f"{name}.{field.name}", field.dtype)
    elif isinstance(dtype, (pl.Array, pl.List)):
        check_parquet_type(f"{name}[]", dtype.inner)


def encode_scalar(expr: pl.Expr, dtype: pl.DataType | DataTypeClass) -> pl.Expr:
    if isinstance(dtype, pl.Datetime):
        fraction = UNIT_DIGITS[dtype.time_unit]
        suffix = "Z" if dtype.time_zone is not None else ""
        if suffix:
            expr = expr.dt.convert_time_zone("UTC")
        return expr.dt.to_string(f"%Y-%m-%dT%H:%M:%S%.{fraction}f{suffix}")
    if dtype == pl.Time:
        return expr.dt.to_string("%H:%M:%S%.9f")
    if dtype == pl.Binary:
        return expr.bin.encode("base64")
    if isinstance(dtype, pl.Duration):
        return expr.to_physical()
    if dtype in (pl.Decimal, pl.Date):
        return expr.cast(pl.String)
    return expr

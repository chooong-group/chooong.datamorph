"""Names shared by text schemas and the cast plugin."""

import json
import re
from typing import Final

import polars as pl
from polars.exceptions import PolarsError

MAX_DECIMAL_PRECISION: Final = 38
MAX_TYPE_DEPTH: Final = 32
SCALARS = {
    dtype.__name__: dtype
    for dtype in (
        pl.String,
        pl.Boolean,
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
        pl.Float32,
        pl.Float64,
        pl.Date,
        pl.Time,
        pl.Binary,
        pl.Null,
    )
}
PARAMETERIZED = re.compile(r"([A-Za-z]+)\((.+)\)")


def decode_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
    fields = dict(pairs)
    if len(fields) != len(pairs) or any(not name or "\0" in name for name in fields):
        raise ValueError("invalid or duplicate struct field")
    return fields


def struct(spec: str, depth: int) -> pl.Struct:
    value: object = json.loads(spec, object_pairs_hook=decode_fields)
    if not isinstance(value, dict) or not value:
        raise ValueError("expected named struct fields")
    fields: list[pl.Field] = []
    for name, dtype in value.items():
        if not isinstance(name, str) or not isinstance(dtype, str):
            raise ValueError("struct field types must be strings")
        name.encode("utf-8")
        fields.append(pl.Field(name, parse_type_expression(dtype, depth)))
    return pl.Struct(fields)


def decimal_type(spec: str) -> pl.Decimal:
    if match := re.fullmatch(r"([0-9]{1,2}),\s*([0-9]{1,2})", spec):
        precision, scale = map(int, match.groups())
        if 1 <= precision <= MAX_DECIMAL_PRECISION and 0 <= scale <= precision:
            return pl.Decimal(precision, scale)
    raise ValueError("expected Decimal(precision, scale), with precision from 1 to 38")


def temporal(kind: str, spec: str) -> pl.Datetime | pl.Duration:
    raw_unit, separator, zone = spec.partition(",")
    match raw_unit:
        case "ms" | "us" | "ns":
            unit = raw_unit
        case _:
            raise ValueError("expected time unit ms, us or ns")
    if kind == "Duration":
        if separator:
            raise ValueError("Duration takes a single time unit")
        return pl.Duration(unit)
    zone = zone.strip()
    if separator and not re.fullmatch(r"[^,()\s]+", zone):
        raise ValueError("invalid time zone")
    return pl.Datetime(unit, zone if separator else None)


def parse_type_expression(name: str, depth: int) -> pl.DataType:
    if depth > MAX_TYPE_DEPTH:
        raise ValueError("type nesting exceeds 32 levels")
    if name in SCALARS:
        return SCALARS[name]()
    match = PARAMETERIZED.fullmatch(name)
    if match is None:
        raise ValueError("unknown dtype")
    kind, spec = match.groups()
    match kind:
        case "Decimal":
            return decimal_type(spec)
        case "Datetime" | "Duration":
            return temporal(kind, spec)
        case "List":
            return pl.List(parse_type_expression(spec.strip(), depth + 1))
        case "Array":
            child, _, width = spec.rpartition(",")
            if not re.fullmatch(r"[1-9][0-9]{0,8}", width.strip()):
                raise ValueError("Array requires a positive width")
            return pl.Array(parse_type_expression(child.strip(), depth + 1), int(width))
        case "Struct":
            return struct(spec, depth + 1)
        case _:
            raise ValueError("unknown dtype")


def parse_dtype(name: str) -> pl.DataType:
    try:
        dtype = parse_type_expression(name, 0)
        pl.Series(dtype=dtype)
    except (ValueError, PolarsError, RecursionError, OverflowError):
        raise ValueError(f"unsupported dtype {name!r}") from None
    return dtype

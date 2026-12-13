"""Lossless casts between declared column types."""

from collections.abc import Mapping
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Final

import polars as pl
from polars.datatypes import DataTypeClass
from pydantic import Field, field_validator

from chooong.datamorph.core.dtypes import parse_dtype
from chooong.datamorph.core.plugin_api import (
    ExpressionResult,
    PluginBindingError,
    SchemaExpressionPlugin,
)
from chooong.datamorph.core.schema import FLOAT_VALUE, decimal, encode_scalar, scalar, storage
from chooong.datamorph.plugins.common import VALUE, Params, checked, expression_manifest

type DType = pl.DataType | DataTypeClass

CAST_INVALID: Final = "CAST_INVALID"
MAX_CAST_DEPTH: Final = 32


class FloatRounding(StrEnum):
    EXACT = "exact"
    NEAREST = "nearest"


class CastParams(Params):
    dtype: Annotated[str, Field(min_length=1)]
    strict: bool = True
    float_rounding: Annotated[FloatRounding, Field(strict=False)] = FloatRounding.EXACT

    @field_validator("dtype")
    @classmethod
    def supported(cls, value: str) -> str:
        parse_dtype(value)
        return value


def parse_string(expr: pl.Expr, target: DType, rounding: FloatRounding) -> pl.Expr:
    if target.is_integer():
        return expr.cast(target, strict=False)
    if target.is_float() and rounding is FloatRounding.NEAREST:
        # Parse directly at the target width. A Float64 intermediate can round a
        # literal onto a Float32 midpoint before the second rounding takes place.
        value = expr.cast(target, strict=False)
        spelled = expr.str.contains(r"\A" + FLOAT_VALUE.pattern + r"\z")
        zero = expr.str.contains(r"\A[+-]?0+(?:\.0+)?(?:[eE][+-]?[0-9]+)?\z")
        return pl.when(spelled & value.is_finite() & ((value != 0) | zero)).then(value)

    def convert(text: str) -> object:
        try:
            if isinstance(target, pl.Decimal):
                return decimal(text, target, trim_trailing_zeros=True)
            result = scalar(text, target, csv=True)
            if (
                isinstance(result, float)
                and rounding is FloatRounding.EXACT
                and Decimal.from_float(result) != Decimal(text)
            ):
                return None
            return result
        except (ValueError, ArithmeticError):
            return None

    # Polars receives Python float objects as Float64, even when the value has
    # already been checked for exact representability in Float32.
    intermediate = pl.Float64() if target == pl.Float32 else storage(target)
    return expr.map_elements(convert, return_dtype=intermediate).cast(target)


def exact_native(expr: pl.Expr, source: DType, target: DType) -> pl.Expr:
    converted = expr.cast(target, strict=False)
    restored = converted.cast(source, strict=False)
    valid = expr.eq_missing(restored)
    if source.is_float() and not target.is_float():
        # A non-floating target has no negative zero.
        valid &= (expr != 0) | (1.0 / expr > 0) | expr.is_null()
    return pl.when(valid).then(converted)


def numeric_pair(source: DType, target: DType) -> bool:
    if (source == pl.Boolean and target.is_decimal()) or (
        source.is_decimal() and target == pl.Boolean
    ):
        return False
    if (source.is_float() and target.is_decimal()) or (source.is_decimal() and target.is_float()):
        return False
    return (source.is_numeric() or source == pl.Boolean) and (
        target.is_numeric() or target == pl.Boolean
    )


def temporal_pair(source: DType, target: DType) -> bool:
    if isinstance(source, pl.Duration) and isinstance(target, pl.Duration):
        return True
    if isinstance(source, pl.Datetime) and isinstance(target, pl.Datetime):
        return (source.time_zone is None) == (target.time_zone is None)
    if isinstance(source, pl.Datetime):
        return source.time_zone is None and target == pl.Date
    return source == pl.Date and isinstance(target, pl.Datetime) and target.time_zone is None


def cast_scalar(expr: pl.Expr, source: DType, target: DType, rounding: FloatRounding) -> pl.Expr:
    if source == pl.String and not target.is_nested():
        return parse_string(expr, target, rounding)
    if target == pl.String and not source.is_nested():
        return encode_scalar(expr, source).cast(pl.String, strict=False)
    if numeric_pair(source, target) or temporal_pair(source, target):
        return exact_native(expr, source, target)
    raise PluginBindingError(f"unsupported cast from {source} to {target}")


def cast_list(
    expr: pl.Expr,
    source: pl.List | pl.Array,
    target: pl.List | pl.Array,
    rounding: FloatRounding,
    depth: int,
) -> pl.Expr:
    values = expr.arr.to_list() if isinstance(source, pl.Array) else expr
    child = pl.element()
    converted = convert(child, source.inner, target.inner, rounding, depth)
    invalid = values.list.eval(child.is_not_null() & converted.is_null()).list.any()
    if isinstance(target, pl.Array):
        invalid |= values.list.len() != target.size
    valid = pl.when(~invalid).then(values.list.eval(converted))
    return valid.cast(target)


def cast_struct(
    expr: pl.Expr, source: pl.Struct, target: pl.Struct, rounding: FloatRounding, depth: int
) -> pl.Expr:
    source_types = {field.name: field.dtype for field in source.fields}
    if set(source_types) != {field.name for field in target.fields}:
        raise PluginBindingError("struct casts require the same field names")
    columns: list[pl.Expr] = []
    valid = expr.is_not_null()
    for field in target.fields:
        child = expr.struct.field(field.name)
        converted = convert(child, source_types[field.name], field.dtype, rounding, depth)
        valid &= child.is_null() | converted.is_not_null()
        columns.append(converted.alias(field.name))
    return pl.when(valid).then(pl.struct(columns))


def convert(
    expr: pl.Expr, source: DType, target: DType, rounding: FloatRounding, depth: int = 0
) -> pl.Expr:
    if depth > MAX_CAST_DEPTH:
        raise PluginBindingError("cast nesting exceeds 32 levels")
    if source == target or pl.Null in (source, target):
        return expr.cast(target, strict=False)
    if isinstance(source, (pl.List, pl.Array)) and isinstance(target, (pl.List, pl.Array)):
        return cast_list(expr, source, target, rounding, depth + 1)
    if isinstance(source, pl.Struct) and isinstance(target, pl.Struct):
        return cast_struct(expr, source, target, rounding, depth + 1)
    return cast_scalar(expr, source, target, rounding)


def cast(inputs: Mapping[str, pl.Expr], params: CastParams, schema: pl.Schema) -> ExpressionResult:
    source = inputs[VALUE]
    source_type = schema[source.meta.output_name()]
    value = convert(source, source_type, parse_dtype(params.dtype), params.float_rounding)
    if not params.strict:
        return ExpressionResult(value)
    return checked(
        source,
        value,
        source.is_not_null() & value.is_null(),
        CAST_INVALID,
        f"Non-null value cannot be cast to {params.dtype} without loss",
    )


PLUGINS = (
    SchemaExpressionPlugin(expression_manifest("core.cast", CastParams, emits_issues=True), cast),
)

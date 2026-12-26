"""Strict, ordered text readers and writers for the streaming engine."""

from __future__ import annotations

from typing import NoReturn

import polars as pl
import polars.selectors as cs
from polars.datatypes import DataTypeClass

from chooong.datamorph.core.config import (
    CsvNested,
    CsvSink,
    CsvSource,
    TextSinkConfig,
    TextSourceConfig,
)
from chooong.datamorph.core.errors import (
    SchemaError,
)
from chooong.datamorph.core.schema import (
    FIRST_SECOND,
    LAST_SECOND,
    TICKS_PER_SECOND,
    Column,
    encode_scalar,
    valid_name,
)


def json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate key")
        result[key] = value
    return result


def invalid_constant(value: str) -> NoReturn:
    raise ValueError(f"{value} is not valid JSON")


def text_source_schema(source: TextSourceConfig) -> pl.Schema:
    columns = tuple(Column.from_config(column) for column in source.columns)
    if (
        isinstance(source, CsvSource)
        and source.nested is CsvNested.REJECT
        and any(column.dtype.is_nested() for column in columns)
    ):
        raise SchemaError("nested CSV source types require nested='json'")
    return pl.Schema({column.name: column.dtype for column in columns})


def check_text_type(name: str, dtype: pl.DataType | DataTypeClass) -> None:
    if isinstance(dtype, (pl.List, pl.Array)):
        check_text_type(f"{name}[]", dtype.inner)
    elif isinstance(dtype, pl.Struct):
        for field in dtype.fields:
            valid_name(field.name)
            check_text_type(f"{name}.{field.name}", field.dtype)
    elif not (
        dtype.is_numeric()
        or dtype.is_temporal()
        or dtype in (pl.String, pl.Boolean, pl.Binary, pl.Null)
    ):
        raise SchemaError(f"text output column {name!r}: unsupported type {dtype}")


def check_text_schema(schema: pl.Schema, sink: TextSinkConfig) -> None:
    for name, dtype in schema.items():
        valid_name(name)
        if isinstance(sink, CsvSink) and sink.nested is CsvNested.REJECT and dtype.is_nested():
            raise SchemaError(
                f"CSV output column {name!r}: unsupported type {dtype} without nested='json'"
            )
        check_text_type(name, dtype)


def text_container(expr: pl.Expr, dtype: pl.Struct) -> pl.Expr:
    return pl.when(expr.is_not_null()).then(
        pl.struct(
            text_value(expr.struct.field(field.name), field.dtype).alias(field.name)
            for field in dtype.fields
        )
    )


def text_value(expr: pl.Expr, dtype: pl.DataType | DataTypeClass) -> pl.Expr:
    if isinstance(dtype, (pl.List, pl.Array)):
        values = expr.arr.to_list() if isinstance(dtype, pl.Array) else expr
        return values.list.eval(text_value(pl.element(), dtype.inner))
    if isinstance(dtype, pl.Struct):
        return text_container(expr, dtype)
    return encode_scalar(expr, dtype)


def unrepresentable(expr: pl.Expr, dtype: pl.DataType | DataTypeClass) -> pl.Expr:
    if isinstance(dtype, (pl.List, pl.Array)):
        values = expr.arr.to_list() if isinstance(dtype, pl.Array) else expr
        return values.list.eval(unrepresentable(pl.element(), dtype.inner)).list.any()
    if isinstance(dtype, pl.Struct):
        return expr.is_not_null() & pl.any_horizontal(
            unrepresentable(expr.struct.field(field.name), field.dtype) for field in dtype.fields
        )
    if isinstance(dtype, pl.Datetime) and dtype.time_unit != "ns":
        scale = TICKS_PER_SECOND[dtype.time_unit]
        return ~expr.to_physical().is_between(FIRST_SECOND * scale, (LAST_SECOND + 1) * scale - 1)
    if dtype.is_float():
        return ~expr.is_finite()
    if dtype == pl.Date:
        return ~expr.to_physical().is_between(FIRST_SECOND // 86_400, LAST_SECOND // 86_400)
    return expr.is_null() & pl.lit(False)


def csv_value(expr: pl.Expr, dtype: pl.DataType | DataTypeClass) -> pl.Expr:
    if dtype.is_nested():
        # The single-field wrapper lets Polars encode either a list or an object.
        encoded = pl.struct(expr.alias("v")).struct.json_encode()
        return pl.when(expr.is_not_null()).then(encoded.str.slice(5).str.strip_suffix("}"))
    return expr.cast(pl.String)


def output_value_error(name: str, dtype: pl.DataType) -> ValueError:
    return ValueError(
        f"output column {name!r} ({dtype}): "
        "timestamp is outside UTC years 0001–9999, "
        "date is out of range, or float is non-finite"
    )


def encoded(batch: pl.DataFrame, schema: pl.Schema, *, csv: bool) -> pl.DataFrame:
    expressions: list[pl.Expr] = []
    invalid: list[pl.Expr] = []
    for name, dtype in schema.items():
        column = cs.by_name(name).as_expr()
        if dtype.is_nested() or dtype.is_temporal() or dtype.is_float():
            invalid.append(unrepresentable(column, dtype).any().alias(name))
        encoded = text_value(column, dtype)
        expressions.append((csv_value(encoded, dtype) if csv else encoded).alias(name))
    if invalid:
        for name, hit in batch.select(invalid).row(0, named=True).items():
            if hit:
                raise output_value_error(name, schema[name])
    return batch.select(expressions)

"""Null marker normalization and typed default values."""

from collections.abc import Mapping
from typing import Annotated

import polars as pl
from pydantic import Field, FiniteFloat

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    PluginBindingError,
    SchemaExpressionPlugin,
)
from chooong.datamorph.core.schema import boolean, string, timestamp
from chooong.datamorph.plugins.common import (
    STRING_INPUT,
    VALUE,
    Params,
    expression_manifest,
)
from chooong.datamorph.plugins.number.literals import DType, Number, number
from chooong.datamorph.rust import FILL_NULL_ID, NULL_NORMALIZE_ID

type Literal = Number | str | bool


class FillParams(Params):
    value: str | bool | int | FiniteFloat


def replacement_literal(value: object, dtype: DType) -> Literal:
    if dtype.is_numeric():
        return number(value, dtype)
    if dtype == pl.String:
        return string(value)
    if dtype == pl.Boolean:
        return boolean(value, csv=False)
    if isinstance(dtype, pl.Datetime) and dtype.time_zone is not None:
        return timestamp(value, dtype)
    raise ValueError(f"replacements for {dtype} are unsupported")


def fill_null(
    inputs: Mapping[str, pl.Expr], params: FillParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[VALUE]
    name = source.meta.output_name()
    dtype = schema[name]
    try:
        replacement = replacement_literal(params.value, dtype)
    except ValueError as exc:
        raise PluginBindingError(f"params.value for column {name!r} ({dtype}): {exc}") from exc
    return ExpressionResult(source.fill_null(pl.lit(replacement, dtype=dtype)))


class NullParams(Params):
    values: Annotated[list[str], Field(min_length=1)]


def normalize_null(inputs: Mapping[str, pl.Expr], params: NullParams) -> ExpressionResult:
    source = inputs[VALUE]
    markers = pl.Series([string(value) for value in params.values], dtype=pl.String)
    return ExpressionResult(pl.when(source.is_in(markers.implode())).then(None).otherwise(source))


PLUGINS = (
    SchemaExpressionPlugin(expression_manifest(FILL_NULL_ID, FillParams), fill_null),
    ExpressionPlugin(
        expression_manifest(NULL_NORMALIZE_ID, NullParams, input_dtypes=STRING_INPUT),
        normalize_null,
    ),
)

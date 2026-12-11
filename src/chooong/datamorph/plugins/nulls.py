"""Null marker normalization and typed default values."""

from collections.abc import Mapping
from typing import Annotated

import polars as pl
from pydantic import Field, FiniteFloat

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    _PluginBindingError,
    _SchemaExpressionPlugin,
)
from chooong.datamorph.core.schema import _boolean, _string, _timestamp
from chooong.datamorph.plugins.common import (
    _STRING_INPUT,
    _VALUE,
    _manifest,
    _Params,
)
from chooong.datamorph.plugins.number.literals import _DType, _Number, _number

type _Literal = _Number | str | bool


class _FillParams(_Params):
    value: str | bool | int | FiniteFloat


def _replacement(value: object, dtype: _DType) -> _Literal:
    if dtype.is_numeric():
        return _number(value, dtype)
    if dtype == pl.String:
        return _string(value)
    if dtype == pl.Boolean:
        return _boolean(value, csv=False)
    if isinstance(dtype, pl.Datetime) and dtype.time_zone is not None:
        return _timestamp(value, dtype)
    raise ValueError(f"replacements for {dtype} are unsupported")


def _fill_null(
    inputs: Mapping[str, pl.Expr], params: _FillParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[_VALUE]
    name = source.meta.output_name()
    dtype = schema[name]
    try:
        replacement = _replacement(params.value, dtype)
    except ValueError as exc:
        raise _PluginBindingError(f"params.value for column {name!r} ({dtype}): {exc}") from exc
    return ExpressionResult(source.fill_null(pl.lit(replacement, dtype=dtype)))


class _NullParams(_Params):
    values: Annotated[list[str], Field(min_length=1)]


def _normalize_null(inputs: Mapping[str, pl.Expr], params: _NullParams) -> ExpressionResult:
    source = inputs[_VALUE]
    markers = pl.Series([_string(value) for value in params.values], dtype=pl.String)
    return ExpressionResult(pl.when(source.is_in(markers.implode())).then(None).otherwise(source))


PLUGINS = (
    _SchemaExpressionPlugin(_manifest("core.fill_null", _FillParams), _fill_null),
    ExpressionPlugin(
        _manifest("core.null.normalize", _NullParams, input_dtypes=_STRING_INPUT), _normalize_null
    ),
)

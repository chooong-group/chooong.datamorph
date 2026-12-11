"""Exact replacement and versioned reference lookup."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated

import polars as pl
from pydantic import Field

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    _Identifier,
)
from chooong.datamorph.core.schema import _string
from chooong.datamorph.plugins.common import (
    _STRING_INPUT,
    _VALUE,
    _checked,
    _manifest,
    _Params,
)


class _MappingParams(_Params):
    mapping: Annotated[dict[str, str], Field(min_length=1)]


class _LookupParams(_MappingParams):
    version: _Identifier


def _reference_value(source: pl.Expr, mapping: Mapping[str, str], default: pl.Expr) -> pl.Expr:
    keys = pl.Series([_string(key) for key in mapping], dtype=pl.String)
    values = pl.Series([_string(value) for value in mapping.values()], dtype=pl.String)
    return source.replace_strict(keys, values, default=default, return_dtype=pl.String)


def _replace_mapping(inputs: Mapping[str, pl.Expr], params: _MappingParams) -> ExpressionResult:
    source = inputs[_VALUE]
    return ExpressionResult(_reference_value(source, params.mapping, source))


def _lookup(inputs: Mapping[str, pl.Expr], params: _LookupParams) -> ExpressionResult:
    source = inputs[_VALUE]
    value = _reference_value(source, params.mapping, pl.lit(None, dtype=pl.String))
    return _checked(
        source,
        value,
        source.is_not_null() & value.is_null(),
        _IssueCode.LOOKUP_KEY_UNKNOWN,
        "Key is absent from the configured reference data",
    )


class _IssueCode(StrEnum):
    LOOKUP_KEY_UNKNOWN = "LOOKUP_KEY_UNKNOWN"


PLUGINS = (
    ExpressionPlugin(
        _manifest("core.mapping.replace", _MappingParams, input_dtypes=_STRING_INPUT),
        _replace_mapping,
    ),
    ExpressionPlugin(
        _manifest("core.lookup", _LookupParams, input_dtypes=_STRING_INPUT, emits_issues=True),
        _lookup,
    ),
)

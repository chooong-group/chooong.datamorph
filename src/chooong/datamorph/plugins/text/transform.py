"""String cleanup, normalization, replacement and concatenation."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated, Literal

import polars as pl
import polars.selectors as cs
from pydantic import Field

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    _PluginBindingError,
    _SchemaExpressionPlugin,
)
from chooong.datamorph.core.schema import _string
from chooong.datamorph.plugins.common import (
    _STRING_INPUT,
    _VALUE,
    _check_pattern,
    _ColumnsParams,
    _manifest,
    _NoParams,
    _Params,
    _PatternParams,
)


class _ConcatParams(_ColumnsParams):
    separator: str = ""


def _strip(inputs: Mapping[str, pl.Expr], params: _NoParams) -> ExpressionResult:
    return ExpressionResult(inputs[_VALUE].str.strip_chars())


def _upper(inputs: Mapping[str, pl.Expr], params: _NoParams) -> ExpressionResult:
    return ExpressionResult(inputs[_VALUE].str.to_uppercase())


def _concat(
    inputs: Mapping[str, pl.Expr], params: _ConcatParams, schema: pl.Schema
) -> ExpressionResult:
    for name in params.columns:
        if name not in schema:
            raise _PluginBindingError(f"params.columns: missing input column {name!r}")
        if schema[name] != pl.String:
            raise _PluginBindingError(f"input column {name!r} requires String, got {schema[name]}")
    try:
        separator = _string(params.separator)
    except ValueError as exc:
        raise _PluginBindingError(f"params.separator: {exc}") from exc
    values = [cs.by_name(name).as_expr() for name in params.columns]
    return ExpressionResult(pl.concat_str(values, separator=separator))


class _UnicodeForm(StrEnum):
    NFC = "NFC"
    NFD = "NFD"
    NFKC = "NFKC"
    NFKD = "NFKD"


class _NormalizeParams(_Params):
    form: Annotated[_UnicodeForm, Field(strict=False)] = _UnicodeForm.NFC


class _ReplaceParams(_PatternParams):
    replacement: str
    regex: bool = False


def _lower(inputs: Mapping[str, pl.Expr], params: _NoParams) -> ExpressionResult:
    return ExpressionResult(inputs[_VALUE].str.to_lowercase())


def _normalize(inputs: Mapping[str, pl.Expr], params: _NormalizeParams) -> ExpressionResult:
    form: Literal["NFC", "NFD", "NFKC", "NFKD"] = params.form.value
    return ExpressionResult(inputs[_VALUE].str.normalize(form))


def _replace(inputs: Mapping[str, pl.Expr], params: _ReplaceParams) -> ExpressionResult:
    if params.regex:
        _check_pattern(params.pattern)
    return ExpressionResult(
        inputs[_VALUE].str.replace_all(
            _string(params.pattern), _string(params.replacement), literal=not params.regex
        )
    )


PLUGINS = (
    ExpressionPlugin(_manifest("core.text.strip", _NoParams, input_dtypes=_STRING_INPUT), _strip),
    ExpressionPlugin(_manifest("core.text.upper", _NoParams, input_dtypes=_STRING_INPUT), _upper),
    _SchemaExpressionPlugin(_manifest("core.text.concat", _ConcatParams, input_roles=()), _concat),
    ExpressionPlugin(_manifest("core.text.lower", _NoParams, input_dtypes=_STRING_INPUT), _lower),
    ExpressionPlugin(
        _manifest("core.text.normalize", _NormalizeParams, input_dtypes=_STRING_INPUT), _normalize
    ),
    ExpressionPlugin(
        _manifest("core.text.replace", _ReplaceParams, input_dtypes=_STRING_INPUT), _replace
    ),
)

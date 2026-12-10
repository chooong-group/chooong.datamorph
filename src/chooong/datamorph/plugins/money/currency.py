"""Currency codes and alias normalization."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated

import polars as pl
from pydantic import Field

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    _PluginBindingError,
)
from chooong.datamorph.core.schema import _string
from chooong.datamorph.plugins.common import (
    _STRING_INPUT,
    _VALUE,
    _checked,
    _manifest,
    _Params,
)

type _Code = Annotated[str, Field(pattern=r"\A[A-Z]{3}\z")]


class _CurrencyParams(_Params):
    aliases: Annotated[dict[str, _Code], Field(min_length=1)]


def _normalize_currency(inputs: Mapping[str, pl.Expr], params: _CurrencyParams) -> ExpressionResult:
    source = inputs[_VALUE]
    codes = {code: code for code in params.aliases.values()}
    for alias, code in params.aliases.items():
        key = _string(alias).strip().upper()
        if not key or codes.get(key, code) != code:
            raise _PluginBindingError("params.aliases contains an empty or conflicting alias")
        codes[key] = code
    value = (
        source.str.strip_chars()
        .str.to_uppercase()
        .replace_strict(codes, default=None, return_dtype=pl.String)
    )
    return _checked(
        source,
        value,
        source.is_not_null() & value.is_null(),
        _IssueCode.CURRENCY_UNKNOWN,
        "Currency is absent from the configured aliases and codes",
    )


class _IssueCode(StrEnum):
    CURRENCY_UNKNOWN = "CURRENCY_UNKNOWN"


PLUGINS = (
    ExpressionPlugin(
        _manifest(
            "core.currency.normalize",
            _CurrencyParams,
            input_dtypes=_STRING_INPUT,
            emits_issues=True,
        ),
        _normalize_currency,
    ),
)

"""Currency codes and alias normalization."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated

import polars as pl
from pydantic import Field

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    PluginBindingError,
)
from chooong.datamorph.core.schema import string
from chooong.datamorph.plugins.common import (
    STRING_INPUT,
    VALUE,
    Params,
    checked,
    expression_manifest,
)

type CurrencyCode = Annotated[str, Field(pattern=r"\A[A-Z]{3}\z")]


class CurrencyParams(Params):
    aliases: Annotated[dict[str, CurrencyCode], Field(min_length=1)]


def normalize_currency(inputs: Mapping[str, pl.Expr], params: CurrencyParams) -> ExpressionResult:
    source = inputs[VALUE]
    codes = {code: code for code in params.aliases.values()}
    for alias, code in params.aliases.items():
        key = string(alias).strip().upper()
        if not key or codes.get(key, code) != code:
            raise PluginBindingError("params.aliases contains an empty or conflicting alias")
        codes[key] = code
    value = (
        source.str.strip_chars()
        .str.to_uppercase()
        .replace_strict(codes, default=None, return_dtype=pl.String)
    )
    return checked(
        source,
        value,
        source.is_not_null() & value.is_null(),
        IssueCode.CURRENCY_UNKNOWN,
        "Currency is absent from the configured aliases and codes",
    )


class IssueCode(StrEnum):
    CURRENCY_UNKNOWN = "CURRENCY_UNKNOWN"


PLUGINS = (
    ExpressionPlugin(
        expression_manifest(
            "core.currency.normalize",
            CurrencyParams,
            input_dtypes=STRING_INPUT,
            emits_issues=True,
        ),
        normalize_currency,
    ),
)

"""Currency codes and alias normalization."""

from collections.abc import Mapping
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
from chooong.datamorph.rust import (
    CURRENCY_NORMALIZE_ID,
    CURRENCY_UNKNOWN,
    CURRENCY_UNKNOWN_MESSAGE,
    bind_currency_aliases,
)

type CurrencyCode = Annotated[str, Field(pattern=r"\A[A-Z]{3}\z")]


class CurrencyParams(Params):
    aliases: Annotated[dict[str, CurrencyCode], Field(min_length=1)]


def normalize_currency(inputs: Mapping[str, pl.Expr], params: CurrencyParams) -> ExpressionResult:
    source = inputs[VALUE]
    aliases = [(string(alias).strip().upper(), code) for alias, code in params.aliases.items()]
    try:
        codes = bind_currency_aliases(aliases)
    except ValueError as exc:
        raise PluginBindingError(str(exc)) from exc
    value = (
        source.str.strip_chars()
        .str.to_uppercase()
        .replace_strict(codes, default=None, return_dtype=pl.String)
    )
    return checked(
        source,
        value,
        source.is_not_null() & value.is_null(),
        CURRENCY_UNKNOWN,
        CURRENCY_UNKNOWN_MESSAGE,
    )


PLUGINS = (
    ExpressionPlugin(
        expression_manifest(
            CURRENCY_NORMALIZE_ID,
            CurrencyParams,
            input_dtypes=STRING_INPUT,
            emits_issues=True,
        ),
        normalize_currency,
    ),
)

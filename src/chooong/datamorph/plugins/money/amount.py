"""Money parsing, formatting and exact rounding."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated

import polars as pl
from pydantic import Field

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    PluginBindingError,
    SchemaExpressionPlugin,
)
from chooong.datamorph.core.schema import MAX_PRECISION, string
from chooong.datamorph.plugins.common import (
    STRING_INPUT,
    VALUE,
    Params,
    checked,
    expression_manifest,
)
from chooong.datamorph.plugins.money.currency import CurrencyCode
from chooong.datamorph.plugins.money.fixed_point import (
    Rounding,
    decimal_from_coefficient,
    round_coefficient,
)
from chooong.datamorph.plugins.number.decimal import (
    DecimalParams,
    RegionalParams,
    Scale,
    parse_fixed_point,
)
from chooong.datamorph.rust import (
    MONEY_FORMAT_ID,
    MONEY_INVALID,
    MONEY_INVALID_MESSAGE,
    MONEY_PARSE_ID,
    MONEY_ROUND_ID,
    MONEY_ROUND_SCALE_ERROR,
)

AMOUNT = "amount"

CURRENCY = "currency"


class Placement(StrEnum):
    PREFIX = "prefix"
    SUFFIX = "suffix"


class MoneyFormatParams(RegionalParams):
    currency: CurrencyCode
    symbol: Annotated[str, Field(min_length=1)] | None = None
    placement: Annotated[Placement, Field(strict=False)]
    separator: Annotated[str, Field(pattern=r"\A[ \x{00A0}\x{202F}]*\z")] = " "

    @property
    def affix(self) -> str:
        token = self.currency if self.symbol is None else string(self.symbol)
        if token.strip() != token:
            raise PluginBindingError("params.symbol must not start or end with whitespace")
        if self.placement is Placement.PREFIX:
            return token + self.separator
        return self.separator + token


class MoneyParseParams(DecimalParams, MoneyFormatParams):
    pass


class RoundParams(Params):
    scale: Scale
    mode: Annotated[Rounding, Field(strict=False)]


def parse_money(inputs: Mapping[str, pl.Expr], params: MoneyParseParams) -> ExpressionResult:
    source = inputs[VALUE]
    text = source.str.strip_chars()
    affix = params.affix
    if params.placement is Placement.PREFIX:
        amount = pl.when(text.str.starts_with(affix)).then(text.str.strip_prefix(affix))
    else:
        amount = pl.when(text.str.ends_with(affix)).then(text.str.strip_suffix(affix))
    parsed = parse_fixed_point(amount, params)
    value = pl.when(parsed.is_not_null()).then(
        pl.struct(parsed.alias(AMOUNT), pl.lit(params.currency).alias(CURRENCY))
    )
    return checked(
        source,
        value,
        source.is_not_null() & parsed.is_null(),
        MONEY_INVALID,
        MONEY_INVALID_MESSAGE,
    )


def decimal_dtype(source: pl.Expr, schema: pl.Schema) -> pl.Decimal:
    dtype = schema[source.meta.output_name()]
    if not isinstance(dtype, pl.Decimal):
        raise PluginBindingError("input requires Decimal")
    return dtype


def format_money(
    inputs: Mapping[str, pl.Expr], params: MoneyFormatParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[VALUE]
    dtype = decimal_dtype(source, schema)
    text = source.cast(pl.String)
    integer = text.str.extract(r"\A-?([0-9]+)", 1)
    if params.grouping_separator is not None:
        mark = params.grouping_separator
        integer = (
            integer.str.reverse()
            .str.replace_all(r"([0-9]{3})", "${1}" + mark)
            .str.strip_suffix(mark)
            .str.reverse()
        )
    sign = pl.when(text.str.starts_with("-")).then(pl.lit("-")).otherwise(pl.lit(""))
    amount = pl.concat_str(sign, integer)
    if dtype.scale:
        amount = pl.concat_str(
            amount, pl.lit(params.decimal_separator), text.str.split(".").list.last()
        )
    affix = pl.lit(params.affix)
    value = (
        pl.concat_str(affix, amount)
        if params.placement is Placement.PREFIX
        else pl.concat_str(amount, affix)
    )
    return ExpressionResult(value)


def round_money(
    inputs: Mapping[str, pl.Expr], params: RoundParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[VALUE]
    scale = decimal_dtype(source, schema).scale
    target = pl.Decimal(MAX_PRECISION, params.scale)
    if params.scale > scale:
        raise PluginBindingError(MONEY_ROUND_SCALE_ERROR)
    if params.scale == scale:
        return ExpressionResult(source.cast(target))

    # Round the unscaled integer first so a carry never creates a 39-digit
    # intermediate Decimal at the input scale.
    coefficient = round_coefficient(source.to_physical(), scale - params.scale, params.mode)
    return ExpressionResult(decimal_from_coefficient(coefficient, target))


PLUGINS = (
    ExpressionPlugin(
        expression_manifest(
            MONEY_PARSE_ID, MoneyParseParams, input_dtypes=STRING_INPUT, emits_issues=True
        ),
        parse_money,
    ),
    SchemaExpressionPlugin(expression_manifest(MONEY_FORMAT_ID, MoneyFormatParams), format_money),
    SchemaExpressionPlugin(expression_manifest(MONEY_ROUND_ID, RoundParams), round_money),
)

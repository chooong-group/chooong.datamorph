"""Money parsing, formatting and exact rounding."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated

import polars as pl
from pydantic import Field

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    _PluginBindingError,
    _SchemaExpressionPlugin,
)
from chooong.datamorph.core.schema import _MAX_DECIMAL_PRECISION, _string
from chooong.datamorph.plugins.common import (
    _STRING_INPUT,
    _VALUE,
    _checked,
    _manifest,
    _Params,
)
from chooong.datamorph.plugins.money.currency import _Code
from chooong.datamorph.plugins.number.decimal import (
    _DecimalParams,
    _parse_fixed_point,
    _RegionalParams,
    _Scale,
)

_AMOUNT = "amount"

_CURRENCY = "currency"


class _Placement(StrEnum):
    PREFIX = "prefix"
    SUFFIX = "suffix"


class _Rounding(StrEnum):
    HALF_TO_EVEN = "half_to_even"
    HALF_AWAY_FROM_ZERO = "half_away_from_zero"


class _MoneyFormatParams(_RegionalParams):
    currency: _Code
    symbol: Annotated[str, Field(min_length=1)] | None = None
    placement: Annotated[_Placement, Field(strict=False)]
    separator: Annotated[str, Field(pattern=r"\A[ \x{00A0}\x{202F}]*\z")] = " "

    @property
    def affix(self) -> str:
        token = self.currency if self.symbol is None else _string(self.symbol)
        if token.strip() != token:
            raise _PluginBindingError("params.symbol must not start or end with whitespace")
        if self.placement is _Placement.PREFIX:
            return token + self.separator
        return self.separator + token


class _MoneyParseParams(_DecimalParams, _MoneyFormatParams):
    pass


class _RoundParams(_Params):
    scale: _Scale
    mode: Annotated[_Rounding, Field(strict=False)]


def _parse_money(inputs: Mapping[str, pl.Expr], params: _MoneyParseParams) -> ExpressionResult:
    source = inputs[_VALUE]
    text = source.str.strip_chars()
    affix = params.affix
    if params.placement is _Placement.PREFIX:
        amount = pl.when(text.str.starts_with(affix)).then(text.str.strip_prefix(affix))
    else:
        amount = pl.when(text.str.ends_with(affix)).then(text.str.strip_suffix(affix))
    parsed = _parse_fixed_point(amount, params)
    value = pl.when(parsed.is_not_null()).then(
        pl.struct(parsed.alias(_AMOUNT), pl.lit(params.currency).alias(_CURRENCY))
    )
    return _checked(
        source,
        value,
        source.is_not_null() & parsed.is_null(),
        _IssueCode.MONEY_INVALID,
        "Amount or currency does not match the configured money format",
    )


def _decimal_dtype(source: pl.Expr, schema: pl.Schema) -> pl.Decimal:
    dtype = schema[source.meta.output_name()]
    if not isinstance(dtype, pl.Decimal):
        raise _PluginBindingError("input requires Decimal")
    return dtype


def _format_money(
    inputs: Mapping[str, pl.Expr], params: _MoneyFormatParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[_VALUE]
    dtype = _decimal_dtype(source, schema)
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
        if params.placement is _Placement.PREFIX
        else pl.concat_str(amount, affix)
    )
    return ExpressionResult(value)


def _round_money(
    inputs: Mapping[str, pl.Expr], params: _RoundParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[_VALUE]
    scale = _decimal_dtype(source, schema).scale
    target = pl.Decimal(_MAX_DECIMAL_PRECISION, params.scale)
    if params.scale > scale:
        raise _PluginBindingError("params.scale must not exceed the input scale")
    if params.scale == scale:
        return ExpressionResult(source.cast(target))

    # Round the unscaled integer first so a carry never creates a 39-digit
    # intermediate Decimal at the input scale.
    coefficient = source.to_physical()
    divisor = pl.lit(10 ** (scale - params.scale), dtype=pl.Int128)
    magnitude = coefficient.abs()
    quotient = magnitude // divisor
    remainder = magnitude % divisor
    half = divisor // 2
    ties_up = quotient % 2 == 1 if params.mode is _Rounding.HALF_TO_EVEN else pl.lit(True)
    round_up = (remainder > half) | ((remainder == half) & ties_up)
    digits = (quotient + round_up.cast(pl.Int128)).cast(pl.String)
    if params.scale:
        padded = digits.str.pad_start(params.scale + 1, "0")
        digits = pl.concat_str(
            padded.str.slice(0, padded.str.len_bytes() - params.scale),
            pl.lit("."),
            padded.str.slice(-params.scale),
        )
    sign = pl.when(coefficient < 0).then(pl.lit("-")).otherwise(pl.lit(""))
    return ExpressionResult(pl.concat_str(sign, digits).cast(target))


class _IssueCode(StrEnum):
    MONEY_INVALID = "MONEY_INVALID"


PLUGINS = (
    ExpressionPlugin(
        _manifest(
            "core.money.parse", _MoneyParseParams, input_dtypes=_STRING_INPUT, emits_issues=True
        ),
        _parse_money,
    ),
    _SchemaExpressionPlugin(_manifest("core.money.format", _MoneyFormatParams), _format_money),
    _SchemaExpressionPlugin(_manifest("core.money.round", _RoundParams), _round_money),
)

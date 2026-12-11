"""Exact conversion at a row's historical rate date."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from enum import StrEnum
from typing import Annotated, Final, Self

import polars as pl
from chooong.datamorph_finance.currency import AMOUNT, CURRENCY, MAX_EXPONENT, currency_lookup
from pydantic import Field, model_validator

from chooong.datamorph.core.plugin_api import (
    _Identifier,
    _PluginBindingError,
    _SchemaExpressionPlugin,
)
from chooong.datamorph.core.schema import _MAX_DECIMAL_PRECISION
from chooong.datamorph.plugins import ExpressionResult, InputDType, IssueRule
from chooong.datamorph.plugins.common import _IsoDate, _manifest, _Params
from chooong.datamorph.plugins.money.amount import _decimal_dtype
from chooong.datamorph.plugins.money.currency import _Code
from chooong.datamorph.plugins.money.exchange import (
    _INT128_MAX,
    _CurrencySnapshot,
    _decimal_limit,
    _exponent,
    _RateEntry,
)
from chooong.datamorph.plugins.money.fixed_point import (
    _bounded,
    _from_coefficient,
    _round_with_divisor,
    _Rounding,
    _wide,
)

_SOURCE_CURRENCY: Final = "source_currency"
_RATE_DATE: Final = "rate_date"
_SNAPSHOT_VERSION: Final = "snapshot_version"
_MAX_QUOTES: Final = 16_384
_EPOCH: Final = date(1970, 1, 1)
_OUTPUT_AMOUNT: Final = pl.Decimal(_MAX_DECIMAL_PRECISION, MAX_EXPONENT)
_OUTPUT_LIMIT: Final = _decimal_limit(_OUTPUT_AMOUNT)


class _IssueCode(StrEnum):
    UNSUPPORTED = "FX_CURRENCY_UNSUPPORTED"
    MISSING = "FX_RATE_MISSING"
    OVERFLOW = "FX_AMOUNT_OVERFLOW"


class _HistoricalRate(_RateEntry):
    rate_date: _IsoDate


class _RateSnapshot(_Params):
    source: _Identifier
    version: _Identifier
    rate_type: _Identifier
    entries: Annotated[list[_HistoricalRate], Field(max_length=_MAX_QUOTES)]

    @model_validator(mode="after")
    def _unique_keys(self) -> Self:
        keys = {
            (entry.source_currency, entry.target_currency, entry.rate_date)
            for entry in self.entries
        }
        if len(keys) != len(self.entries):
            raise ValueError("the rate snapshot contains duplicate currency pair and date keys")
        return self


class _FxParams(_Params):
    target_currency: _Code
    mode: Annotated[_Rounding, Field(strict=False)]
    currencies: _CurrencySnapshot
    rates: _RateSnapshot


@dataclass(frozen=True, slots=True)
class _Quote:
    key: str
    coefficient: int
    divisor: int | None
    multiplier: int


@dataclass(frozen=True, slots=True, eq=False)
class _RateExpressions:
    coefficient: pl.Expr
    divisor: pl.Expr
    multiplier: pl.Expr


def _target_quotes(
    params: _FxParams, exponents: Mapping[str, int | None], dtype: pl.Decimal
) -> list[_Quote]:
    exponent = _exponent(params.target_currency, exponents)
    quotes: list[_Quote] = []
    limit = _decimal_limit(dtype)
    for entry in params.rates.entries:
        _exponent(entry.source_currency, exponents)
        _exponent(entry.target_currency, exponents)
        try:
            rate = entry.fixed_point()
        except ValueError as exc:
            raise _PluginBindingError(f"params.rates: {exc}") from exc
        if entry.target_currency != params.target_currency:
            continue
        if rate.coefficient * limit > _INT128_MAX:
            raise _PluginBindingError(
                "input Decimal precision and rate coefficient exceed the exact Int128 range"
            )
        shift = dtype.scale + rate.scale - exponent
        # A divisor above 10**38 rounds any supported Int128 product to zero.
        divisor = 10 ** max(0, shift) if shift <= _MAX_DECIMAL_PRECISION else None
        multiplier = 10 ** (MAX_EXPONENT - exponent + max(0, -shift))
        day = (entry.rate_date - _EPOCH).days
        quotes.append(
            _Quote(f"{entry.source_currency}:{day}", rate.coefficient, divisor, multiplier)
        )
    return quotes


def _lookup_rate(code: pl.Expr, day: pl.Expr, quotes: list[_Quote]) -> _RateExpressions:
    if not quotes:
        missing = pl.lit(None, dtype=pl.Int128())
        return _RateExpressions(missing, missing, missing)
    key = pl.concat_str(code, day.to_physical(), separator=":")
    index = key.cast(pl.Enum([quote.key for quote in quotes]), strict=False).to_physical()
    coefficients = pl.lit([quote.coefficient for quote in quotes], dtype=pl.List(pl.Int128))
    divisors = pl.lit([quote.divisor for quote in quotes], dtype=pl.List(pl.Int128))
    multipliers = pl.lit([quote.multiplier for quote in quotes], dtype=pl.List(pl.Int128))
    return _RateExpressions(
        coefficients.list.get(index, null_on_oob=True),
        divisors.list.get(index, null_on_oob=True),
        multipliers.list.get(index, null_on_oob=True),
    )


def _converted_amount(
    amount: pl.Expr, dtype: pl.Decimal, rate: _RateExpressions, mode: _Rounding
) -> pl.Expr:
    limit = _decimal_limit(dtype)
    safe = _bounded(amount.to_physical(), -limit, limit)
    product = safe * rate.coefficient
    rounded = _round_with_divisor(product, rate.divisor, mode)
    units = (
        pl.when(product.is_not_null() & rate.divisor.is_null()).then(_wide(0)).otherwise(rounded)
    )
    limit_before_rescaling = _wide(_OUTPUT_LIMIT) // rate.multiplier
    coefficient = pl.when(units.abs() <= limit_before_rescaling).then(units) * rate.multiplier
    return _from_coefficient(coefficient, _OUTPUT_AMOUNT)


def _convert(
    inputs: Mapping[str, pl.Expr], params: _FxParams, schema: pl.Schema
) -> ExpressionResult:
    amount, code, day = inputs[AMOUNT], inputs[_SOURCE_CURRENCY], inputs[_RATE_DATE]
    dtype = _decimal_dtype(amount, schema)
    exponents = params.currencies.exponents()
    currency = currency_lookup(code, exponents)
    rate = _lookup_rate(currency.canonical, day, _target_quotes(params, exponents, dtype))
    converted = _converted_amount(amount, dtype, rate, params.mode)
    present = amount.is_not_null() & code.is_not_null() & day.is_not_null()
    supported = currency.exponent.is_not_null()
    found = rate.coefficient.is_not_null()
    value = pl.when(converted.is_not_null()).then(
        pl.struct(
            converted.alias(AMOUNT),
            pl.lit(params.target_currency).alias(CURRENCY),
            day.alias(_RATE_DATE),
            pl.lit(params.rates.version).alias(_SNAPSHOT_VERSION),
        )
    )
    return ExpressionResult(
        value,
        (
            IssueRule(
                present & ~supported,
                _IssueCode.UNSUPPORTED,
                "Source currency is absent or has no defined minor units",
                code.meta.output_name(),
            ),
            IssueRule(
                present & supported & ~found,
                _IssueCode.MISSING,
                "No directed exchange rate for the exact date",
                day.meta.output_name(),
            ),
            IssueRule(
                present & found & converted.is_null(),
                _IssueCode.OVERFLOW,
                "Rounded amount exceeds the supported result range",
                amount.meta.output_name(),
            ),
        ),
    )


CONVERT = _SchemaExpressionPlugin(
    _manifest(
        "finance.fx.convert",
        _FxParams,
        input_roles=(AMOUNT, _SOURCE_CURRENCY, _RATE_DATE),
        input_dtypes=(InputDType(_SOURCE_CURRENCY, pl.String()), InputDType(_RATE_DATE, pl.Date())),
        emits_issues=True,
    ),
    _convert,
)

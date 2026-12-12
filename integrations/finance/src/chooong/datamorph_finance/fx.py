"""Exact conversion at a row's historical rate date."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from enum import StrEnum
from typing import Annotated, Final, Self

import polars as pl
from chooong.datamorph_finance.currency import AMOUNT, CURRENCY, MAX_EXPONENT, currency_lookup
from pydantic import Field, model_validator

from chooong.datamorph.plugins import (
    ExpressionResult,
    InputDType,
    IssueRule,
    PluginBindingError,
    SchemaExpressionPlugin,
)
from chooong.datamorph.plugins.authoring import (
    INT128_MAX,
    MAX_DECIMAL_PRECISION,
    CurrencyCode,
    CurrencySnapshot,
    Identifier,
    IsoDate,
    Params,
    RateQuote,
    Rounding,
    bounded_coefficient,
    decimal_dtype,
    decimal_from_coefficient,
    decimal_limit,
    expression_manifest,
    int128_literal,
    minor_units_exponent,
    round_coefficient,
)

SOURCE_CURRENCY: Final = "source_currency"
RATE_DATE: Final = "rate_date"
SNAPSHOT_VERSION: Final = "snapshot_version"
MAX_QUOTES: Final = 16_384
EPOCH: Final = date(1970, 1, 1)
OUTPUT_AMOUNT: Final = pl.Decimal(MAX_DECIMAL_PRECISION, MAX_EXPONENT)
OUTPUT_LIMIT: Final = decimal_limit(OUTPUT_AMOUNT)


class IssueCode(StrEnum):
    UNSUPPORTED = "FX_CURRENCY_UNSUPPORTED"
    MISSING = "FX_RATE_MISSING"
    OVERFLOW = "FX_AMOUNT_OVERFLOW"


class HistoricalRate(RateQuote):
    rate_date: IsoDate


class RateSnapshot(Params):
    source: Identifier
    version: Identifier
    rate_type: Identifier
    entries: Annotated[list[HistoricalRate], Field(max_length=MAX_QUOTES)]

    @model_validator(mode="after")
    def unique_keys(self) -> Self:
        keys = {
            (entry.source_currency, entry.target_currency, entry.rate_date)
            for entry in self.entries
        }
        if len(keys) != len(self.entries):
            raise ValueError("the rate snapshot contains duplicate currency pair and date keys")
        return self


class FxParams(Params):
    target_currency: CurrencyCode
    mode: Annotated[Rounding, Field(strict=False)]
    currencies: CurrencySnapshot
    rates: RateSnapshot


@dataclass(frozen=True, slots=True)
class Quote:
    key: str
    coefficient: int
    divisor: int | None
    multiplier: int


@dataclass(frozen=True, slots=True, eq=False)
class RateExpressions:
    coefficient: pl.Expr
    divisor: pl.Expr
    multiplier: pl.Expr


def target_quotes(
    params: FxParams, exponents: Mapping[str, int | None], dtype: pl.Decimal
) -> list[Quote]:
    exponent = minor_units_exponent(params.target_currency, exponents)
    quotes: list[Quote] = []
    limit = decimal_limit(dtype)
    for entry in params.rates.entries:
        minor_units_exponent(entry.source_currency, exponents)
        minor_units_exponent(entry.target_currency, exponents)
        try:
            rate = entry.fixed_point()
        except ValueError as exc:
            raise PluginBindingError(f"params.rates: {exc}") from exc
        if entry.target_currency != params.target_currency:
            continue
        if rate.coefficient * limit > INT128_MAX:
            raise PluginBindingError(
                "input Decimal precision and rate coefficient exceed the exact Int128 range"
            )
        shift = dtype.scale + rate.scale - exponent
        # A divisor above 10**38 rounds any supported Int128 product to zero.
        divisor = 10 ** max(0, shift) if shift <= MAX_DECIMAL_PRECISION else None
        multiplier = 10 ** (MAX_EXPONENT - exponent + max(0, -shift))
        day = (entry.rate_date - EPOCH).days
        quotes.append(
            Quote(f"{entry.source_currency}:{day}", rate.coefficient, divisor, multiplier)
        )
    return quotes


def lookup_rate(code: pl.Expr, day: pl.Expr, quotes: list[Quote]) -> RateExpressions:
    if not quotes:
        missing = pl.lit(None, dtype=pl.Int128())
        return RateExpressions(missing, missing, missing)
    key = pl.concat_str(code, day.to_physical(), separator=":")
    index = key.cast(pl.Enum([quote.key for quote in quotes]), strict=False).to_physical()
    coefficients = pl.lit([quote.coefficient for quote in quotes], dtype=pl.List(pl.Int128))
    divisors = pl.lit([quote.divisor for quote in quotes], dtype=pl.List(pl.Int128))
    multipliers = pl.lit([quote.multiplier for quote in quotes], dtype=pl.List(pl.Int128))
    return RateExpressions(
        coefficients.list.get(index, null_on_oob=True),
        divisors.list.get(index, null_on_oob=True),
        multipliers.list.get(index, null_on_oob=True),
    )


def converted_amount(
    amount: pl.Expr, dtype: pl.Decimal, rate: RateExpressions, mode: Rounding
) -> pl.Expr:
    limit = decimal_limit(dtype)
    safe = bounded_coefficient(amount.to_physical(), -limit, limit)
    product = safe * rate.coefficient
    rounded = round_coefficient(product, rate.divisor, mode)
    units = (
        pl.when(product.is_not_null() & rate.divisor.is_null())
        .then(int128_literal(0))
        .otherwise(rounded)
    )
    limit_before_rescaling = int128_literal(OUTPUT_LIMIT) // rate.multiplier
    coefficient = pl.when(units.abs() <= limit_before_rescaling).then(units) * rate.multiplier
    return decimal_from_coefficient(coefficient, OUTPUT_AMOUNT)


def convert(inputs: Mapping[str, pl.Expr], params: FxParams, schema: pl.Schema) -> ExpressionResult:
    amount, code, day = inputs[AMOUNT], inputs[SOURCE_CURRENCY], inputs[RATE_DATE]
    dtype = decimal_dtype(amount, schema)
    exponents = params.currencies.exponents()
    currency = currency_lookup(code, exponents)
    rate = lookup_rate(currency.canonical, day, target_quotes(params, exponents, dtype))
    converted = converted_amount(amount, dtype, rate, params.mode)
    present = amount.is_not_null() & code.is_not_null() & day.is_not_null()
    supported = currency.exponent.is_not_null()
    found = rate.coefficient.is_not_null()
    value = pl.when(converted.is_not_null()).then(
        pl.struct(
            converted.alias(AMOUNT),
            pl.lit(params.target_currency).alias(CURRENCY),
            day.alias(RATE_DATE),
            pl.lit(params.rates.version).alias(SNAPSHOT_VERSION),
        )
    )
    return ExpressionResult(
        value,
        (
            IssueRule(
                present & ~supported,
                IssueCode.UNSUPPORTED,
                "Source currency is absent or has no defined minor units",
                code.meta.output_name(),
            ),
            IssueRule(
                present & supported & ~found,
                IssueCode.MISSING,
                "No directed exchange rate for the exact date",
                day.meta.output_name(),
            ),
            IssueRule(
                present & found & converted.is_null(),
                IssueCode.OVERFLOW,
                "Rounded amount exceeds the supported result range",
                amount.meta.output_name(),
            ),
        ),
    )


CONVERT = SchemaExpressionPlugin(
    expression_manifest(
        "finance.fx.convert",
        FxParams,
        input_roles=(AMOUNT, SOURCE_CURRENCY, RATE_DATE),
        input_dtypes=(InputDType(SOURCE_CURRENCY, pl.String()), InputDType(RATE_DATE, pl.Date())),
        emits_issues=True,
    ),
    convert,
)

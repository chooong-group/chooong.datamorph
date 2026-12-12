"""Exact minor units and directed exchange rates from inline snapshots."""

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Annotated, Final, Self

import polars as pl
from pydantic import Field, model_validator

from chooong.datamorph.core.plugin_api import (
    ExpressionResult,
    Identifier,
    InputDType,
    IssueRule,
    PluginBindingError,
    SchemaExpressionPlugin,
)
from chooong.datamorph.core.schema import MAX_PRECISION, decimal
from chooong.datamorph.plugins.common import VALUE, IsoDate, Params, expression_manifest
from chooong.datamorph.plugins.money.amount import decimal_dtype
from chooong.datamorph.plugins.money.currency import CurrencyCode
from chooong.datamorph.plugins.money.fixed_point import (
    Rounding,
    bounded_coefficient,
    decimal_from_coefficient,
    int128_literal,
    round_coefficient,
)

AMOUNT: Final = "amount"
SOURCE_CURRENCY: Final = "source_currency"
INT64_MIN: Final = -(2**63)
INT64_MAX: Final = 2**63 - 1
INT128_MAX: Final = 2**127 - 1
MAX_CURRENCY_CODES: Final = 26**3

type Precision = Annotated[int, Field(ge=1, le=MAX_PRECISION)]


class IssueCode(StrEnum):
    UNKNOWN = "CURRENCY_UNKNOWN"
    UNDEFINED = "CURRENCY_MINOR_UNITS_UNDEFINED"
    RATE_MISSING = "CURRENCY_RATE_MISSING"
    INEXACT = "CURRENCY_AMOUNT_INEXACT"
    OVERFLOW = "CURRENCY_AMOUNT_OVERFLOW"


class Direction(StrEnum):
    TO_MINOR = "to_minor"
    TO_MAJOR = "to_major"


class CurrencyEntry(Params):
    code: CurrencyCode
    exponent: Annotated[int, Field(ge=0, le=4)] | None


class CurrencySnapshot(Params):
    source: Identifier
    version: Identifier
    entries: Annotated[list[CurrencyEntry], Field(min_length=1, max_length=MAX_CURRENCY_CODES)]

    @model_validator(mode="after")
    def unique_codes(self) -> Self:
        if len({entry.code for entry in self.entries}) != len(self.entries):
            raise ValueError("the currency snapshot contains duplicate codes")
        return self

    def exponents(self) -> dict[str, int | None]:
        return {entry.code: entry.exponent for entry in self.entries}


class RateQuote(Params):
    source_currency: CurrencyCode
    target_currency: CurrencyCode
    rate: Annotated[str, Field(pattern=r"\A[0-9]+(?:\.[0-9]+)?\z", max_length=128)]

    def fixed_point(self) -> "Rate":
        scale = len(self.rate.partition(".")[2].rstrip("0"))
        if scale > MAX_PRECISION:
            raise ValueError("exchange rate scale exceeds the maximum Decimal precision")
        amount = decimal(self.rate, pl.Decimal(MAX_PRECISION, scale), trim_trailing_zeros=True)
        if amount <= 0:
            raise ValueError("exchange rates must be positive")
        if self.source_currency == self.target_currency and amount != 1:
            raise ValueError("same-currency rates must equal one")
        coefficient = int("".join(str(digit) for digit in amount.as_tuple().digits))
        return Rate(coefficient, scale)


class RateSnapshot(Params):
    source: Identifier
    version: Identifier
    as_of: IsoDate
    entries: list[RateQuote]

    @model_validator(mode="after")
    def unique_pairs(self) -> Self:
        pairs = {(entry.source_currency, entry.target_currency) for entry in self.entries}
        if len(pairs) != len(self.entries):
            raise ValueError("the rate snapshot contains duplicate directed pairs")
        return self


class MinorParams(Params):
    currency: CurrencyCode
    direction: Annotated[Direction, Field(strict=False)]
    currencies: CurrencySnapshot
    precision: Precision | None = None

    @model_validator(mode="after")
    def precision_for_major(self) -> Self:
        if (self.direction is Direction.TO_MAJOR) != (self.precision is not None):
            raise ValueError("precision is required for to_major and forbidden for to_minor")
        return self


class ConvertParams(Params):
    target_currency: CurrencyCode
    precision: Precision
    mode: Annotated[Rounding, Field(strict=False)]
    currencies: CurrencySnapshot
    rates: RateSnapshot


@dataclass(frozen=True, slots=True)
class Rate:
    coefficient: int
    scale: int


@dataclass(frozen=True, slots=True)
class TargetRates:
    coefficients: Mapping[str, int]
    scale: int

    def lookup(self, index: pl.Expr, currencies: list[str]) -> pl.Expr:
        if not self.coefficients:
            return pl.lit(None, dtype=pl.Int128())
        table = pl.lit(
            [self.coefficients.get(code) for code in currencies], dtype=pl.List(pl.Int128)
        )
        return table.list.get(index, null_on_oob=True)


def minor_units_exponent(code: str, exponents: Mapping[str, int | None]) -> int:
    if code not in exponents:
        raise PluginBindingError("configured currency is absent from the currency snapshot")
    exponent = exponents[code]
    if exponent is None:
        raise PluginBindingError("configured currency has no defined minor units")
    return exponent


def target_type(precision: int, scale: int) -> pl.Decimal:
    if scale > precision:
        raise PluginBindingError("precision must be at least the currency exponent")
    return pl.Decimal(precision, scale)


def decimal_limit(dtype: pl.Decimal) -> int:
    precision = dtype.precision if dtype.precision is not None else MAX_PRECISION
    limit: int = 10**precision - 1
    return limit


def rule(source: pl.Expr, failed: pl.Expr, code: IssueCode, message: str) -> IssueRule:
    return IssueRule(failed.fill_null(False), code, message, source.meta.output_name())


def overflow(source: pl.Expr, failed: pl.Expr) -> IssueRule:
    return rule(source, failed, IssueCode.OVERFLOW, "Amount exceeds the supported result range")


def to_minor(source: pl.Expr, scale: int, exponent: int) -> ExpressionResult:
    coefficient = source.to_physical()
    shift = exponent - scale
    if shift >= 0:
        factor = 10**shift
        lower = -((-INT64_MIN) // factor)
        scaled = bounded_coefficient(coefficient, lower, INT64_MAX // factor) * int128_literal(
            factor
        )
        inexact = pl.lit(False)
    else:
        divisor = int128_literal(10**-shift)
        inexact = (coefficient % divisor != 0).fill_null(False)
        scaled = pl.when(~inexact).then(coefficient // divisor)
    value = scaled.cast(pl.Int64, strict=False)
    return ExpressionResult(
        value,
        (
            rule(source, inexact, IssueCode.INEXACT, "Amount is not a whole number of minor units"),
            overflow(source, source.is_not_null() & ~inexact & value.is_null()),
        ),
    )


def to_major(source: pl.Expr, target: pl.Decimal, schema: pl.Schema) -> ExpressionResult:
    if schema[source.meta.output_name()] != pl.Int64():
        raise PluginBindingError("to_major requires Int64")
    limit = decimal_limit(target)
    coefficient = bounded_coefficient(source.cast(pl.Int128), -limit, limit)
    value = decimal_from_coefficient(coefficient, target)
    return ExpressionResult(value, (overflow(source, source.is_not_null() & value.is_null()),))


def minor_units(
    inputs: Mapping[str, pl.Expr], params: MinorParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[VALUE]
    exponent = minor_units_exponent(params.currency, params.currencies.exponents())
    if params.direction is Direction.TO_MINOR:
        return to_minor(source, decimal_dtype(source, schema).scale, exponent)
    assert params.precision is not None  # Required by the parameter model for to_major.
    return to_major(source, target_type(params.precision, exponent), schema)


def bind_rates(
    params: ConvertParams, exponents: Mapping[str, int | None], source_limit: int
) -> TargetRates:
    rates: dict[str, Rate] = {}
    for entry in params.rates.entries:
        minor_units_exponent(entry.source_currency, exponents)
        minor_units_exponent(entry.target_currency, exponents)
        try:
            rate = entry.fixed_point()
        except ValueError as exc:
            raise PluginBindingError(f"params.rates: {exc}") from exc
        if entry.target_currency == params.target_currency:
            rates[entry.source_currency] = rate
    scale = max((rate.scale for rate in rates.values()), default=0)
    coefficients = {
        source: rate.coefficient * 10 ** (scale - rate.scale) for source, rate in rates.items()
    }
    if max(coefficients.values(), default=0) * source_limit > INT128_MAX:
        raise PluginBindingError(
            "input Decimal precision and target rates at their common scale exceed "
            "the exact Int128 intermediate range"
        )
    return TargetRates(coefficients, scale)


def scale_product(
    product: pl.Expr, source_scale: int, target: pl.Decimal, mode: Rounding
) -> pl.Expr:
    shift = target.scale - source_scale
    limit = decimal_limit(target)
    if shift > 0:
        factor = 10**shift
        bound = limit // factor
        coefficient = bounded_coefficient(product, -bound, bound) * int128_literal(factor)
    elif shift < -MAX_PRECISION:
        # Even the largest supported signed coefficient rounds to zero here.
        coefficient = pl.when(product.is_not_null()).then(int128_literal(0))
    else:
        rounded = round_coefficient(product, -shift, mode) if shift else product
        coefficient = bounded_coefficient(rounded, -limit, limit)
    return decimal_from_coefficient(coefficient, target)


def convert(
    inputs: Mapping[str, pl.Expr], params: ConvertParams, schema: pl.Schema
) -> ExpressionResult:
    amount, code = inputs[AMOUNT], inputs[SOURCE_CURRENCY]
    dtype = decimal_dtype(amount, schema)
    exponents = params.currencies.exponents()
    target = target_type(params.precision, minor_units_exponent(params.target_currency, exponents))
    source_limit = decimal_limit(dtype)
    rates = bind_rates(params, exponents, source_limit)
    currencies = list(exponents)
    # Use one row-wise index for membership and lookup. Independent membership
    # joins can make the streaming engine buffer branches of the source.
    index = code.cast(pl.Enum(currencies), strict=False).to_physical()
    has_exponent = pl.lit(
        [exponent is not None for exponent in exponents.values()], dtype=pl.List(pl.Boolean)
    )
    defined = has_exponent.list.get(index, null_on_oob=True).fill_null(False)
    rate = rates.lookup(index, currencies)
    coefficient = bounded_coefficient(amount.to_physical(), -source_limit, source_limit)
    value = scale_product(coefficient * rate, dtype.scale + rates.scale, target, params.mode)
    present = amount.is_not_null() & code.is_not_null()
    known = index.is_not_null()
    return ExpressionResult(
        value,
        (
            rule(code, present & ~known, IssueCode.UNKNOWN, "Currency is absent from the snapshot"),
            rule(
                code,
                present & known & ~defined,
                IssueCode.UNDEFINED,
                "Currency has no minor units",
            ),
            rule(
                code,
                present & defined & rate.is_null(),
                IssueCode.RATE_MISSING,
                "No directed exchange rate is configured",
            ),
            overflow(amount, present & rate.is_not_null() & value.is_null()),
        ),
    )


PLUGINS = (
    SchemaExpressionPlugin(
        expression_manifest("core.currency.minor_units", MinorParams, emits_issues=True),
        minor_units,
    ),
    SchemaExpressionPlugin(
        expression_manifest(
            "core.currency.convert",
            ConvertParams,
            input_roles=(AMOUNT, SOURCE_CURRENCY),
            input_dtypes=(InputDType(SOURCE_CURRENCY, pl.String()),),
            emits_issues=True,
        ),
        convert,
    ),
)

"""Exact minor units and directed exchange rates from inline snapshots."""

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Annotated, Final, Self

import polars as pl
from pydantic import Field, model_validator

from chooong.datamorph.core.plugin_api import (
    ExpressionResult,
    InputDType,
    IssueRule,
    _Identifier,
    _PluginBindingError,
    _SchemaExpressionPlugin,
)
from chooong.datamorph.core.schema import _MAX_DECIMAL_PRECISION, _decimal
from chooong.datamorph.plugins.common import _VALUE, _IsoDate, _manifest, _Params
from chooong.datamorph.plugins.money.amount import _decimal_dtype
from chooong.datamorph.plugins.money.currency import _Code
from chooong.datamorph.plugins.money.fixed_point import (
    _bounded,
    _from_coefficient,
    _round_coefficient,
    _Rounding,
    _wide,
)

_AMOUNT: Final = "amount"
_SOURCE_CURRENCY: Final = "source_currency"
_INT64_MIN: Final = -(2**63)
_INT64_MAX: Final = 2**63 - 1
_INT128_MAX: Final = 2**127 - 1
_MAX_CURRENCY_CODES: Final = 26**3

type _Precision = Annotated[int, Field(ge=1, le=_MAX_DECIMAL_PRECISION)]


class _IssueCode(StrEnum):
    UNKNOWN = "CURRENCY_UNKNOWN"
    UNDEFINED = "CURRENCY_MINOR_UNITS_UNDEFINED"
    RATE_MISSING = "CURRENCY_RATE_MISSING"
    INEXACT = "CURRENCY_AMOUNT_INEXACT"
    OVERFLOW = "CURRENCY_AMOUNT_OVERFLOW"


class _Direction(StrEnum):
    TO_MINOR = "to_minor"
    TO_MAJOR = "to_major"


class _CurrencyEntry(_Params):
    code: _Code
    exponent: Annotated[int, Field(ge=0, le=4)] | None


class _CurrencySnapshot(_Params):
    source: _Identifier
    version: _Identifier
    entries: Annotated[list[_CurrencyEntry], Field(min_length=1, max_length=_MAX_CURRENCY_CODES)]

    @model_validator(mode="after")
    def _unique_codes(self) -> Self:
        if len({entry.code for entry in self.entries}) != len(self.entries):
            raise ValueError("the currency snapshot contains duplicate codes")
        return self

    def exponents(self) -> dict[str, int | None]:
        return {entry.code: entry.exponent for entry in self.entries}


class _RateEntry(_Params):
    source_currency: _Code
    target_currency: _Code
    rate: Annotated[str, Field(pattern=r"\A[0-9]+(?:\.[0-9]+)?\z", max_length=128)]

    def fixed_point(self) -> "_Rate":
        scale = len(self.rate.partition(".")[2].rstrip("0"))
        if scale > _MAX_DECIMAL_PRECISION:
            raise ValueError("exchange rate scale exceeds the maximum Decimal precision")
        amount = _decimal(
            self.rate, pl.Decimal(_MAX_DECIMAL_PRECISION, scale), trim_trailing_zeros=True
        )
        if amount <= 0:
            raise ValueError("exchange rates must be positive")
        if self.source_currency == self.target_currency and amount != 1:
            raise ValueError("same-currency rates must equal one")
        coefficient = int("".join(str(digit) for digit in amount.as_tuple().digits))
        return _Rate(coefficient, scale)


class _RateSnapshot(_Params):
    source: _Identifier
    version: _Identifier
    as_of: _IsoDate
    entries: list[_RateEntry]

    @model_validator(mode="after")
    def _unique_pairs(self) -> Self:
        pairs = {(entry.source_currency, entry.target_currency) for entry in self.entries}
        if len(pairs) != len(self.entries):
            raise ValueError("the rate snapshot contains duplicate directed pairs")
        return self


class _MinorParams(_Params):
    currency: _Code
    direction: Annotated[_Direction, Field(strict=False)]
    currencies: _CurrencySnapshot
    precision: _Precision | None = None

    @model_validator(mode="after")
    def _precision_for_major(self) -> Self:
        if (self.direction is _Direction.TO_MAJOR) != (self.precision is not None):
            raise ValueError("precision is required for to_major and forbidden for to_minor")
        return self


class _ConvertParams(_Params):
    target_currency: _Code
    precision: _Precision
    mode: Annotated[_Rounding, Field(strict=False)]
    currencies: _CurrencySnapshot
    rates: _RateSnapshot


@dataclass(frozen=True, slots=True)
class _Rate:
    coefficient: int
    scale: int


@dataclass(frozen=True, slots=True)
class _TargetRates:
    coefficients: Mapping[str, int]
    scale: int

    def lookup(self, index: pl.Expr, currencies: list[str]) -> pl.Expr:
        if not self.coefficients:
            return pl.lit(None, dtype=pl.Int128())
        table = pl.lit(
            [self.coefficients.get(code) for code in currencies], dtype=pl.List(pl.Int128)
        )
        return table.list.get(index, null_on_oob=True)


def _exponent(code: str, exponents: Mapping[str, int | None]) -> int:
    if code not in exponents:
        raise _PluginBindingError("configured currency is absent from the currency snapshot")
    exponent = exponents[code]
    if exponent is None:
        raise _PluginBindingError("configured currency has no defined minor units")
    return exponent


def _target_type(precision: int, scale: int) -> pl.Decimal:
    if scale > precision:
        raise _PluginBindingError("precision must be at least the currency exponent")
    return pl.Decimal(precision, scale)


def _decimal_limit(dtype: pl.Decimal) -> int:
    precision = dtype.precision if dtype.precision is not None else _MAX_DECIMAL_PRECISION
    limit: int = 10**precision - 1
    return limit


def _rule(source: pl.Expr, failed: pl.Expr, code: _IssueCode, message: str) -> IssueRule:
    return IssueRule(failed.fill_null(False), code, message, source.meta.output_name())


def _overflow(source: pl.Expr, failed: pl.Expr) -> IssueRule:
    return _rule(source, failed, _IssueCode.OVERFLOW, "Amount exceeds the supported result range")


def _to_minor(source: pl.Expr, scale: int, exponent: int) -> ExpressionResult:
    coefficient = source.to_physical()
    shift = exponent - scale
    if shift >= 0:
        factor = 10**shift
        lower = -((-_INT64_MIN) // factor)
        scaled = _bounded(coefficient, lower, _INT64_MAX // factor) * _wide(factor)
        inexact = pl.lit(False)
    else:
        divisor = _wide(10**-shift)
        inexact = (coefficient % divisor != 0).fill_null(False)
        scaled = pl.when(~inexact).then(coefficient // divisor)
    value = scaled.cast(pl.Int64, strict=False)
    return ExpressionResult(
        value,
        (
            _rule(
                source, inexact, _IssueCode.INEXACT, "Amount is not a whole number of minor units"
            ),
            _overflow(source, source.is_not_null() & ~inexact & value.is_null()),
        ),
    )


def _to_major(source: pl.Expr, target: pl.Decimal, schema: pl.Schema) -> ExpressionResult:
    if schema[source.meta.output_name()] != pl.Int64():
        raise _PluginBindingError("to_major requires Int64")
    limit = _decimal_limit(target)
    coefficient = _bounded(source.cast(pl.Int128), -limit, limit)
    value = _from_coefficient(coefficient, target)
    return ExpressionResult(value, (_overflow(source, source.is_not_null() & value.is_null()),))


def _minor_units(
    inputs: Mapping[str, pl.Expr], params: _MinorParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[_VALUE]
    exponent = _exponent(params.currency, params.currencies.exponents())
    if params.direction is _Direction.TO_MINOR:
        return _to_minor(source, _decimal_dtype(source, schema).scale, exponent)
    assert params.precision is not None  # Required by the parameter model for to_major.
    return _to_major(source, _target_type(params.precision, exponent), schema)


def _bind_rates(
    params: _ConvertParams, exponents: Mapping[str, int | None], source_limit: int
) -> _TargetRates:
    rates: dict[str, _Rate] = {}
    for entry in params.rates.entries:
        _exponent(entry.source_currency, exponents)
        _exponent(entry.target_currency, exponents)
        try:
            rate = entry.fixed_point()
        except ValueError as exc:
            raise _PluginBindingError(f"params.rates: {exc}") from exc
        if entry.target_currency == params.target_currency:
            rates[entry.source_currency] = rate
    scale = max((rate.scale for rate in rates.values()), default=0)
    coefficients = {
        source: rate.coefficient * 10 ** (scale - rate.scale) for source, rate in rates.items()
    }
    if max(coefficients.values(), default=0) * source_limit > _INT128_MAX:
        raise _PluginBindingError(
            "input Decimal precision and target rates at their common scale exceed "
            "the exact Int128 intermediate range"
        )
    return _TargetRates(coefficients, scale)


def _scale_product(
    product: pl.Expr, source_scale: int, target: pl.Decimal, mode: _Rounding
) -> pl.Expr:
    shift = target.scale - source_scale
    limit = _decimal_limit(target)
    if shift > 0:
        factor = 10**shift
        bound = limit // factor
        coefficient = _bounded(product, -bound, bound) * _wide(factor)
    elif shift < -_MAX_DECIMAL_PRECISION:
        # Even the largest supported signed coefficient rounds to zero here.
        coefficient = pl.when(product.is_not_null()).then(_wide(0))
    else:
        rounded = _round_coefficient(product, -shift, mode) if shift else product
        coefficient = _bounded(rounded, -limit, limit)
    return _from_coefficient(coefficient, target)


def _convert(
    inputs: Mapping[str, pl.Expr], params: _ConvertParams, schema: pl.Schema
) -> ExpressionResult:
    amount, code = inputs[_AMOUNT], inputs[_SOURCE_CURRENCY]
    dtype = _decimal_dtype(amount, schema)
    exponents = params.currencies.exponents()
    target = _target_type(params.precision, _exponent(params.target_currency, exponents))
    source_limit = _decimal_limit(dtype)
    rates = _bind_rates(params, exponents, source_limit)
    currencies = list(exponents)
    # Use one row-wise index for membership and lookup. Independent membership
    # joins can make the streaming engine buffer branches of the source.
    index = code.cast(pl.Enum(currencies), strict=False).to_physical()
    has_exponent = pl.lit(
        [exponent is not None for exponent in exponents.values()], dtype=pl.List(pl.Boolean)
    )
    defined = has_exponent.list.get(index, null_on_oob=True).fill_null(False)
    rate = rates.lookup(index, currencies)
    coefficient = _bounded(amount.to_physical(), -source_limit, source_limit)
    value = _scale_product(coefficient * rate, dtype.scale + rates.scale, target, params.mode)
    present = amount.is_not_null() & code.is_not_null()
    known = index.is_not_null()
    return ExpressionResult(
        value,
        (
            _rule(
                code, present & ~known, _IssueCode.UNKNOWN, "Currency is absent from the snapshot"
            ),
            _rule(
                code,
                present & known & ~defined,
                _IssueCode.UNDEFINED,
                "Currency has no minor units",
            ),
            _rule(
                code,
                present & defined & rate.is_null(),
                _IssueCode.RATE_MISSING,
                "No directed exchange rate is configured",
            ),
            _overflow(amount, present & rate.is_not_null() & value.is_null()),
        ),
    )


PLUGINS = (
    _SchemaExpressionPlugin(
        _manifest("core.currency.minor_units", _MinorParams, emits_issues=True),
        _minor_units,
    ),
    _SchemaExpressionPlugin(
        _manifest(
            "core.currency.convert",
            _ConvertParams,
            input_roles=(_AMOUNT, _SOURCE_CURRENCY),
            input_dtypes=(InputDType(_SOURCE_CURRENCY, pl.String()),),
            emits_issues=True,
        ),
        _convert,
    ),
)

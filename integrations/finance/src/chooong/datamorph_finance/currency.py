"""Resolve currency scales and check the representability of exact amounts."""

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Final

import polars as pl

from chooong.datamorph.core.plugin_api import _SchemaExpressionPlugin
from chooong.datamorph.plugins import ExpressionPlugin, ExpressionResult, InputDType, IssueRule
from chooong.datamorph.plugins.common import _manifest, _Params
from chooong.datamorph.plugins.money.amount import _decimal_dtype
from chooong.datamorph.plugins.money.exchange import _CurrencySnapshot

AMOUNT: Final = "amount"
CURRENCY: Final = "currency"
MAX_EXPONENT: Final = 4


class _Code(StrEnum):
    UNKNOWN = "CURRENCY_UNKNOWN"
    UNDEFINED = "CURRENCY_MINOR_UNITS_UNDEFINED"
    SCALE = "AMOUNT_SCALE_EXCEEDED"


class CurrencyParams(_Params):
    currencies: _CurrencySnapshot


@dataclass(frozen=True, slots=True, eq=False)
class CurrencyLookup:
    canonical: pl.Expr
    exponent: pl.Expr

    def issues(self, source: pl.Expr, present: pl.Expr) -> tuple[IssueRule, ...]:
        field = source.meta.output_name()
        known = self.canonical.is_not_null()
        return (
            IssueRule(
                present & ~known, _Code.UNKNOWN, "Currency is absent from the snapshot", field
            ),
            IssueRule(
                present & known & self.exponent.is_null(),
                _Code.UNDEFINED,
                "Currency has no defined minor units",
                field,
            ),
        )


def currency_lookup(source: pl.Expr, exponents: Mapping[str, int | None]) -> CurrencyLookup:
    canonical = source.cast(pl.Enum(list(exponents)), strict=False)
    table = pl.lit(list(exponents.values()), dtype=pl.List(pl.Int8))
    exponent = table.list.get(canonical.to_physical(), null_on_oob=True)
    return CurrencyLookup(canonical.cast(pl.String), exponent)


def _minor_units(inputs: Mapping[str, pl.Expr], params: CurrencyParams) -> ExpressionResult:
    code = inputs[CURRENCY]
    lookup = currency_lookup(code, params.currencies.exponents())
    return ExpressionResult(lookup.exponent, lookup.issues(code, code.is_not_null()))


def _validate_scale(
    inputs: Mapping[str, pl.Expr], params: CurrencyParams, schema: pl.Schema
) -> ExpressionResult:
    amount, code = inputs[AMOUNT], inputs[CURRENCY]
    scale = _decimal_dtype(amount, schema).scale
    lookup = currency_lookup(code, params.currencies.exponents())
    factors = pl.lit(
        [10 ** max(scale - exponent, 0) for exponent in range(MAX_EXPONENT + 1)],
        dtype=pl.List(pl.Int128),
    )
    divisor = factors.list.get(lookup.exponent, null_on_oob=True)
    exact = amount.to_physical() % divisor == 0
    present = amount.is_not_null() & code.is_not_null()
    return ExpressionResult(
        pl.when(exact).then(amount),
        (
            *lookup.issues(code, present),
            IssueRule(
                (~exact).fill_null(False),
                _Code.SCALE,
                "Amount has nonzero digits below its currency minor unit",
                amount.meta.output_name(),
            ),
        ),
    )


_CURRENCY_INPUT = (InputDType(CURRENCY, pl.String()),)

MINOR_UNITS = ExpressionPlugin(
    _manifest(
        "finance.currency.minor_units",
        CurrencyParams,
        input_roles=(CURRENCY,),
        input_dtypes=_CURRENCY_INPUT,
        emits_issues=True,
    ),
    _minor_units,
)
VALIDATE_SCALE = _SchemaExpressionPlugin(
    _manifest(
        "finance.amount.validate_scale",
        CurrencyParams,
        input_roles=(AMOUNT, CURRENCY),
        input_dtypes=_CURRENCY_INPUT,
        emits_issues=True,
    ),
    _validate_scale,
)

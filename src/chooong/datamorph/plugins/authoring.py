"""Shared, versioned building blocks for integration plugin packages."""

from chooong.datamorph.core.dtypes import MAX_DECIMAL_PRECISION
from chooong.datamorph.core.plugin_api import Identifier
from chooong.datamorph.plugins.common import (
    IsoDate,
    NoParams,
    Params,
    check_pattern,
    expression_manifest,
)
from chooong.datamorph.plugins.money.amount import decimal_dtype
from chooong.datamorph.plugins.money.currency import CurrencyCode
from chooong.datamorph.plugins.money.exchange import (
    INT128_MAX,
    CurrencySnapshot,
    RateQuote,
    decimal_limit,
    minor_units_exponent,
)
from chooong.datamorph.plugins.money.fixed_point import (
    Rounding,
    bounded_coefficient,
    decimal_from_coefficient,
    int128_literal,
)
from chooong.datamorph.plugins.money.fixed_point import round_with_divisor as round_coefficient

__all__ = [
    "CurrencyCode",
    "CurrencySnapshot",
    "INT128_MAX",
    "Identifier",
    "IsoDate",
    "MAX_DECIMAL_PRECISION",
    "NoParams",
    "Params",
    "RateQuote",
    "Rounding",
    "bounded_coefficient",
    "check_pattern",
    "decimal_dtype",
    "decimal_from_coefficient",
    "decimal_limit",
    "expression_manifest",
    "int128_literal",
    "minor_units_exponent",
    "round_coefficient",
]

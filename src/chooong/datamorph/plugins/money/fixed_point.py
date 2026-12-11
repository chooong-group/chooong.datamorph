"""Exact conversion and rounding of signed Decimal coefficients."""

from enum import StrEnum

import polars as pl


class _Rounding(StrEnum):
    HALF_TO_EVEN = "half_to_even"
    HALF_AWAY_FROM_ZERO = "half_away_from_zero"


def _wide(value: int) -> pl.Expr:
    return pl.lit(value, dtype=pl.Int128())


def _bounded(coefficient: pl.Expr, lower: int, upper: int) -> pl.Expr:
    return pl.when(coefficient.is_between(_wide(lower), _wide(upper))).then(coefficient)


def _round_coefficient(coefficient: pl.Expr, dropped_places: int, mode: _Rounding) -> pl.Expr:
    return _round_with_divisor(coefficient, _wide(10**dropped_places), mode)


def _round_with_divisor(coefficient: pl.Expr, divisor: pl.Expr, mode: _Rounding) -> pl.Expr:
    magnitude = coefficient.abs()
    quotient = magnitude // divisor
    remainder = magnitude % divisor
    distance_to_next = divisor - remainder
    ties_up = quotient % 2 == 1 if mode is _Rounding.HALF_TO_EVEN else pl.lit(True)
    round_up = (remainder > distance_to_next) | ((remainder == distance_to_next) & ties_up)
    units = quotient + round_up.cast(pl.Int128)
    sign = pl.when(coefficient < 0).then(-1).otherwise(1)
    return units * sign


def _from_coefficient(coefficient: pl.Expr, target: pl.Decimal) -> pl.Expr:
    digits = coefficient.abs().cast(pl.String)
    if target.scale:
        padded = digits.str.pad_start(target.scale + 1, "0")
        digits = pl.concat_str(
            padded.str.slice(0, padded.str.len_bytes() - target.scale),
            pl.lit("."),
            padded.str.slice(-target.scale),
        )
    sign = pl.when(coefficient < 0).then(pl.lit("-")).otherwise(pl.lit(""))
    return pl.concat_str(sign, digits).cast(target)

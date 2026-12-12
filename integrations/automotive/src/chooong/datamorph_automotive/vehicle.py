"""VIN checks and exact odometer handling for imported vehicle records."""

from collections.abc import Mapping
from enum import StrEnum
from math import gcd
from typing import Annotated, Final

import polars as pl
from pydantic import Field

from chooong.datamorph.core.plugin_api import _PluginBindingError, _SchemaExpressionPlugin
from chooong.datamorph.plugins import ExpressionPlugin, ExpressionResult, InputDType, IssueRule
from chooong.datamorph.plugins.common import _manifest, _NoParams, _Params
from chooong.datamorph.plugins.money.amount import _decimal_dtype
from chooong.datamorph.plugins.money.fixed_point import _bounded, _from_coefficient, _wide

_VIN: Final = "vin"
_READING: Final = "reading"
_UNIT: Final = "unit"
_PREVIOUS_AT: Final = "previous_at"
_CURRENT_AT: Final = "current_at"
_PREVIOUS_KM: Final = "previous_km"
_CURRENT_KM: Final = "current_km"
_COMPARE_ROLES: Final = (_PREVIOUS_AT, _PREVIOUS_KM, _CURRENT_AT, _CURRENT_KM)
_VIN_PATTERN: Final = r"\A[A-HJ-NPR-Z0-9]{17}\z"
_US_NINTH_POSITION: Final = 8
_REMAINDER_X: Final = 10
_WEIGHTS: Final = (8, 7, 6, 5, 4, 3, 2, 10, 0, 9, 8, 7, 6, 5, 4, 3, 2)
_TRANSLITERATION: Final = dict(
    zip("ABCDEFGHJKLMNPRSTUVWXYZ", "12345678123457923456789", strict=True)
)
_KM: Final = pl.Decimal(38, 12)
_MAX_COEFFICIENT: Final = 10**38 - 1
_MI_TO_KM_UNSCALED: Final = 1_609_344
_MI_SCALE: Final = 6


class _Code(StrEnum):
    VIN_FORMAT = "VIN_FORMAT_INVALID"
    VIN_CHECKSUM = "VIN_CHECKSUM_INVALID"
    UNIT = "ODOMETER_UNIT_UNKNOWN"
    NEGATIVE = "ODOMETER_NEGATIVE"
    OVERFLOW = "ODOMETER_OVERFLOW"
    TIMESTAMP = "ODOMETER_TIMESTAMP_ORDER_INVALID"
    DECREASED = "ODOMETER_READING_DECREASED"


class _Separator(StrEnum):
    NONE = "none"
    SPACE = "space"
    HYPHEN = "hyphen"


class _NormalizeParams(_Params):
    separator: Annotated[_Separator, Field(strict=False)] = _Separator.NONE


class _VinProfile(StrEnum):
    FORMAT = "format"
    US = "us"


class _ValidateParams(_Params):
    profile: Annotated[_VinProfile, Field(strict=False)]


def _normalize(inputs: Mapping[str, pl.Expr], params: _NormalizeParams) -> ExpressionResult:
    raw = inputs[_VIN]
    text = raw.str.strip_chars(" \t\r\n")
    if params.separator is _Separator.SPACE:
        text = text.str.replace_all(" ", "", literal=True)
    elif params.separator is _Separator.HYPHEN:
        text = text.str.replace_all("-", "", literal=True)
    # Match ASCII before uppercase so Unicode case expansion cannot create a valid VIN.
    valid = text.str.contains(r"\A[A-HJ-NPR-Za-hj-npr-z0-9]{17}\z")
    return ExpressionResult(
        pl.when(valid).then(text.str.to_uppercase()),
        (
            IssueRule(
                (~valid).fill_null(False),
                _Code.VIN_FORMAT,
                "VIN must contain 17 permitted ASCII characters",
                raw.meta.output_name(),
            ),
        ),
    )


def _checksum_invalid(vin: pl.Expr, valid: pl.Expr) -> pl.Expr:
    digits = pl.when(valid).then(vin).str.replace_many(_TRANSLITERATION)
    weight_sum = pl.sum_horizontal(
        (
            digits.str.slice(index, 1).cast(pl.UInt16, strict=False) * weight
            for index, weight in enumerate(_WEIGHTS)
            if weight
        ),
        ignore_nulls=False,
    )
    check_digit = weight_sum % 11
    expected = (
        pl.when(check_digit == _REMAINDER_X)
        .then(pl.lit("X"))
        .otherwise(check_digit.cast(pl.String))
    )
    return (vin.str.slice(_US_NINTH_POSITION, 1) != expected).fill_null(False)


def _validate(inputs: Mapping[str, pl.Expr], params: _ValidateParams) -> ExpressionResult:
    vin = inputs[_VIN]
    us = params.profile is _VinProfile.US
    valid = vin.str.contains(_VIN_PATTERN)
    if us:
        valid &= vin.str.slice(_US_NINTH_POSITION, 1).str.contains(r"\A[0-9X]\z")
    field = vin.meta.output_name()
    issue = IssueRule(
        (~valid).fill_null(False), _Code.VIN_FORMAT, "VIN does not match the selected format", field
    )
    if not us:
        return ExpressionResult(pl.when(valid).then(vin), (issue,))
    wrong_check = _checksum_invalid(vin, valid)
    return ExpressionResult(
        pl.when(valid & ~wrong_check).then(vin),
        (
            issue,
            IssueRule(wrong_check, _Code.VIN_CHECKSUM, "US VIN check digit does not match", field),
        ),
    )


def _target_coefficient(
    coefficient: pl.Expr, scale: int, factor: int, factor_scale: int
) -> pl.Expr:
    shift = _KM.scale - scale - factor_scale
    if shift >= 0:
        divisor = 1
        multiplier = factor * 10**shift
    else:
        denominator = 10**-shift
        common = gcd(factor, denominator)
        divisor = denominator // common
        multiplier = factor // common
    quotient = coefficient // _wide(divisor)
    bounded = _bounded(quotient, 0, _MAX_COEFFICIENT // multiplier)
    return pl.when(coefficient % _wide(divisor) == 0).then(bounded * _wide(multiplier))


def _convert(
    inputs: Mapping[str, pl.Expr], params: _NoParams, schema: pl.Schema
) -> ExpressionResult:
    reading, unit = inputs[_READING], inputs[_UNIT]
    dtype = _decimal_dtype(reading, schema)
    present = reading.is_not_null() & unit.is_not_null()
    known = unit.is_in(("km", "mi")).fill_null(False)
    negative = (reading < 0).fill_null(False)
    coefficient = reading.to_physical()
    target = (
        pl.when(unit == "km")
        .then(_target_coefficient(coefficient, dtype.scale, 1, 0))
        .when(unit == "mi")
        .then(_target_coefficient(coefficient, dtype.scale, _MI_TO_KM_UNSCALED, _MI_SCALE))
    )
    return ExpressionResult(
        _from_coefficient(target, _KM),
        (
            IssueRule(
                present & ~known,
                _Code.UNIT,
                "Use km or international land miles (mi)",
                unit.meta.output_name(),
            ),
            IssueRule(
                present & negative,
                _Code.NEGATIVE,
                "Odometer reading must be nonnegative",
                reading.meta.output_name(),
            ),
            IssueRule(
                present & known & ~negative & target.is_null(),
                _Code.OVERFLOW,
                "Kilometres cannot be represented exactly as Decimal(38,12)",
                reading.meta.output_name(),
            ),
        ),
    )


def _compare(
    inputs: Mapping[str, pl.Expr], params: _NoParams, schema: pl.Schema
) -> ExpressionResult:
    previous_at, previous_km, current_at, current_km = (inputs[role] for role in _COMPARE_ROLES)
    if _decimal_dtype(previous_km, schema) != _decimal_dtype(current_km, schema):
        raise _PluginBindingError("odometer reading inputs require the same Decimal dtype")
    previous_dtype = schema[previous_at.meta.output_name()]
    if (
        not isinstance(previous_dtype, pl.Datetime)
        or previous_dtype != schema[current_at.meta.output_name()]
    ):
        raise _PluginBindingError(
            "odometer timestamps require the same Datetime dtype and time zone"
        )
    time_ok = (current_at > previous_at).fill_null(False)
    bad_order = (current_at <= previous_at).fill_null(False)
    decreased = time_ok & (current_km < previous_km).fill_null(False)
    return ExpressionResult(
        pl.when(time_ok & previous_km.is_not_null() & ~decreased).then(current_km),
        (
            IssueRule(
                bad_order,
                _Code.TIMESTAMP,
                "Current timestamp must be after the previous timestamp",
                current_at.meta.output_name(),
            ),
            IssueRule(
                decreased,
                _Code.DECREASED,
                "Current odometer reading is below the previous reading",
                current_km.meta.output_name(),
            ),
        ),
    )


_VIN_INPUTS: Final = (InputDType(_VIN, pl.String()),)
NORMALIZE_VIN = ExpressionPlugin(
    _manifest(
        "automotive.vin.normalize",
        _NormalizeParams,
        input_roles=(_VIN,),
        input_dtypes=_VIN_INPUTS,
        emits_issues=True,
    ),
    _normalize,
)
VALIDATE_VIN = ExpressionPlugin(
    _manifest(
        "automotive.vin.validate",
        _ValidateParams,
        input_roles=(_VIN,),
        input_dtypes=_VIN_INPUTS,
        emits_issues=True,
    ),
    _validate,
)
CONVERT_ODOMETER = _SchemaExpressionPlugin(
    _manifest(
        "automotive.odometer.convert",
        _NoParams,
        input_roles=(_READING, _UNIT),
        input_dtypes=(InputDType(_UNIT, pl.String()),),
        emits_issues=True,
    ),
    _convert,
)
COMPARE_ODOMETER = _SchemaExpressionPlugin(
    _manifest(
        "automotive.odometer.compare", _NoParams, input_roles=_COMPARE_ROLES, emits_issues=True
    ),
    _compare,
)

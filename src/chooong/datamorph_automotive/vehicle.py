"""VIN checks and exact odometer handling for imported vehicle records."""

from collections.abc import Mapping
from enum import StrEnum
from math import gcd
from typing import Annotated, Final

import polars as pl
from pydantic import Field

from chooong.datamorph.plugins import (
    ExpressionPlugin,
    ExpressionResult,
    InputDType,
    IssueRule,
    PluginBindingError,
    SchemaExpressionPlugin,
)
from chooong.datamorph.plugins.authoring import (
    NoParams,
    Params,
    bounded_coefficient,
    decimal_dtype,
    decimal_from_coefficient,
    expression_manifest,
    int128_literal,
)

VIN: Final = "vin"
READING: Final = "reading"
UNIT: Final = "unit"
PREVIOUS_AT: Final = "previous_at"
CURRENT_AT: Final = "current_at"
PREVIOUS_KM: Final = "previous_km"
CURRENT_KM: Final = "current_km"
COMPARE_ROLES: Final = (PREVIOUS_AT, PREVIOUS_KM, CURRENT_AT, CURRENT_KM)
VIN_PATTERN: Final = r"\A[A-HJ-NPR-Z0-9]{17}\z"
US_NINTH_POSITION: Final = 8
REMAINDER_X: Final = 10
WEIGHTS: Final = (8, 7, 6, 5, 4, 3, 2, 10, 0, 9, 8, 7, 6, 5, 4, 3, 2)
TRANSLITERATION: Final = dict(
    zip("ABCDEFGHJKLMNPRSTUVWXYZ", "12345678123457923456789", strict=True)
)
KM: Final = pl.Decimal(38, 12)
MAX_COEFFICIENT: Final = 10**38 - 1
MI_TO_KM_UNSCALED: Final = 1_609_344
MI_SCALE: Final = 6


class CurrencyCode(StrEnum):
    VIN_FORMAT = "VIN_FORMAT_INVALID"
    VIN_CHECKSUM = "VIN_CHECKSUM_INVALID"
    UNIT = "ODOMETER_UNIT_UNKNOWN"
    NEGATIVE = "ODOMETER_NEGATIVE"
    OVERFLOW = "ODOMETER_OVERFLOW"
    TIMESTAMP = "ODOMETER_TIMESTAMP_ORDER_INVALID"
    DECREASED = "ODOMETER_READING_DECREASED"


class Separator(StrEnum):
    NONE = "none"
    SPACE = "space"
    HYPHEN = "hyphen"


class NormalizeParams(Params):
    separator: Annotated[Separator, Field(strict=False)] = Separator.NONE


class VinProfile(StrEnum):
    FORMAT = "format"
    US = "us"


class ValidateParams(Params):
    profile: Annotated[VinProfile, Field(strict=False)]


def normalize(inputs: Mapping[str, pl.Expr], params: NormalizeParams) -> ExpressionResult:
    raw = inputs[VIN]
    text = raw.str.strip_chars(" \t\r\n")
    if params.separator is Separator.SPACE:
        text = text.str.replace_all(" ", "", literal=True)
    elif params.separator is Separator.HYPHEN:
        text = text.str.replace_all("-", "", literal=True)
    # Match ASCII before uppercase so Unicode case expansion cannot create a valid VIN.
    valid = text.str.contains(r"\A[A-HJ-NPR-Za-hj-npr-z0-9]{17}\z")
    return ExpressionResult(
        pl.when(valid).then(text.str.to_uppercase()),
        (
            IssueRule(
                (~valid).fill_null(False),
                CurrencyCode.VIN_FORMAT,
                "VIN must contain 17 permitted ASCII characters",
                raw.meta.output_name(),
            ),
        ),
    )


def checksum_invalid(vin: pl.Expr, valid: pl.Expr) -> pl.Expr:
    digits = pl.when(valid).then(vin).str.replace_many(TRANSLITERATION)
    weight_sum = pl.sum_horizontal(
        (
            digits.str.slice(index, 1).cast(pl.UInt16, strict=False) * weight
            for index, weight in enumerate(WEIGHTS)
            if weight
        ),
        ignore_nulls=False,
    )
    check_digit = weight_sum % 11
    expected = (
        pl.when(check_digit == REMAINDER_X).then(pl.lit("X")).otherwise(check_digit.cast(pl.String))
    )
    return (vin.str.slice(US_NINTH_POSITION, 1) != expected).fill_null(False)


def validate(inputs: Mapping[str, pl.Expr], params: ValidateParams) -> ExpressionResult:
    vin = inputs[VIN]
    us = params.profile is VinProfile.US
    valid = vin.str.contains(VIN_PATTERN)
    if us:
        valid &= vin.str.slice(US_NINTH_POSITION, 1).str.contains(r"\A[0-9X]\z")
    field = vin.meta.output_name()
    issue = IssueRule(
        (~valid).fill_null(False),
        CurrencyCode.VIN_FORMAT,
        "VIN does not match the selected format",
        field,
    )
    if not us:
        return ExpressionResult(pl.when(valid).then(vin), (issue,))
    wrong_check = checksum_invalid(vin, valid)
    return ExpressionResult(
        pl.when(valid & ~wrong_check).then(vin),
        (
            issue,
            IssueRule(
                wrong_check, CurrencyCode.VIN_CHECKSUM, "US VIN check digit does not match", field
            ),
        ),
    )


def target_coefficient(coefficient: pl.Expr, scale: int, factor: int, factor_scale: int) -> pl.Expr:
    shift = KM.scale - scale - factor_scale
    if shift >= 0:
        divisor = 1
        multiplier = factor * 10**shift
    else:
        denominator = 10**-shift
        common = gcd(factor, denominator)
        divisor = denominator // common
        multiplier = factor // common
    quotient = coefficient // int128_literal(divisor)
    bounded = bounded_coefficient(quotient, 0, MAX_COEFFICIENT // multiplier)
    return pl.when(coefficient % int128_literal(divisor) == 0).then(
        bounded * int128_literal(multiplier)
    )


def convert(inputs: Mapping[str, pl.Expr], params: NoParams, schema: pl.Schema) -> ExpressionResult:
    reading, unit = inputs[READING], inputs[UNIT]
    dtype = decimal_dtype(reading, schema)
    present = reading.is_not_null() & unit.is_not_null()
    known = unit.is_in(("km", "mi")).fill_null(False)
    negative = (reading < 0).fill_null(False)
    coefficient = reading.to_physical()
    target = (
        pl.when(unit == "km")
        .then(target_coefficient(coefficient, dtype.scale, 1, 0))
        .when(unit == "mi")
        .then(target_coefficient(coefficient, dtype.scale, MI_TO_KM_UNSCALED, MI_SCALE))
    )
    return ExpressionResult(
        decimal_from_coefficient(target, KM),
        (
            IssueRule(
                present & ~known,
                CurrencyCode.UNIT,
                "Use km or international land miles (mi)",
                unit.meta.output_name(),
            ),
            IssueRule(
                present & negative,
                CurrencyCode.NEGATIVE,
                "Odometer reading must be nonnegative",
                reading.meta.output_name(),
            ),
            IssueRule(
                present & known & ~negative & target.is_null(),
                CurrencyCode.OVERFLOW,
                "Kilometres cannot be represented exactly as Decimal(38,12)",
                reading.meta.output_name(),
            ),
        ),
    )


def compare(inputs: Mapping[str, pl.Expr], params: NoParams, schema: pl.Schema) -> ExpressionResult:
    previous_at, previous_km, current_at, current_km = (inputs[role] for role in COMPARE_ROLES)
    if decimal_dtype(previous_km, schema) != decimal_dtype(current_km, schema):
        raise PluginBindingError("odometer reading inputs require the same Decimal dtype")
    previous_dtype = schema[previous_at.meta.output_name()]
    if (
        not isinstance(previous_dtype, pl.Datetime)
        or previous_dtype != schema[current_at.meta.output_name()]
    ):
        raise PluginBindingError(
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
                CurrencyCode.TIMESTAMP,
                "Current timestamp must be after the previous timestamp",
                current_at.meta.output_name(),
            ),
            IssueRule(
                decreased,
                CurrencyCode.DECREASED,
                "Current odometer reading is below the previous reading",
                current_km.meta.output_name(),
            ),
        ),
    )


VIN_INPUTS: Final = (InputDType(VIN, pl.String()),)
NORMALIZE_VIN = ExpressionPlugin(
    expression_manifest(
        "automotive.vin.normalize",
        NormalizeParams,
        input_roles=(VIN,),
        input_dtypes=VIN_INPUTS,
        emits_issues=True,
    ),
    normalize,
)
VALIDATE_VIN = ExpressionPlugin(
    expression_manifest(
        "automotive.vin.validate",
        ValidateParams,
        input_roles=(VIN,),
        input_dtypes=VIN_INPUTS,
        emits_issues=True,
    ),
    validate,
)
CONVERT_ODOMETER = SchemaExpressionPlugin(
    expression_manifest(
        "automotive.odometer.convert",
        NoParams,
        input_roles=(READING, UNIT),
        input_dtypes=(InputDType(UNIT, pl.String()),),
        emits_issues=True,
    ),
    convert,
)
COMPARE_ODOMETER = SchemaExpressionPlugin(
    expression_manifest(
        "automotive.odometer.compare", NoParams, input_roles=COMPARE_ROLES, emits_issues=True
    ),
    compare,
)

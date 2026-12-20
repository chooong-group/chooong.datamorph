"""Exact fixed-point parsing with explicit regional separators."""

import re
from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated, Self

import polars as pl
from pydantic import Field, model_validator

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
)
from chooong.datamorph.core.schema import MAX_PRECISION
from chooong.datamorph.plugins.common import (
    STRING_INPUT,
    VALUE,
    Params,
    checked,
    expression_manifest,
)
from chooong.datamorph.rust import (
    NUMBER_INVALID,
    NUMBER_INVALID_MESSAGE,
    PARSE_DECIMAL_ID,
    SAME_DECIMAL_SEPARATORS,
    SCALE_EXCEEDS_PRECISION,
)

type Scale = Annotated[int, Field(ge=0, le=MAX_PRECISION)]


class DecimalMark(StrEnum):
    DOT = "."
    COMMA = ","


class GroupingMark(StrEnum):
    DOT = "."
    COMMA = ","
    SPACE = " "
    NO_BREAK_SPACE = "\u00a0"
    NARROW_NO_BREAK_SPACE = "\u202f"
    APOSTROPHE = "'"


class RegionalParams(Params):
    decimal_separator: Annotated[DecimalMark, Field(strict=False)]
    grouping_separator: Annotated[GroupingMark, Field(strict=False)] | None = None

    @model_validator(mode="after")
    def distinct_separators(self) -> Self:
        if (
            self.grouping_separator is not None
            and self.decimal_separator.value == self.grouping_separator.value
        ):
            raise ValueError(SAME_DECIMAL_SEPARATORS)
        return self


class DecimalParams(RegionalParams):
    precision: Annotated[int, Field(ge=1, le=MAX_PRECISION)]
    scale: Scale

    @model_validator(mode="after")
    def fits_precision(self) -> Self:
        if self.scale > self.precision:
            raise ValueError(SCALE_EXCEEDS_PRECISION)
        return self


def parse_fixed_point(source: pl.Expr, params: DecimalParams) -> pl.Expr:
    decimal = re.escape(params.decimal_separator)
    grouping = params.grouping_separator
    integer_pattern = r"[0-9]+"
    canonical = source
    if grouping is not None:
        mark = re.escape(grouping)
        integer_pattern = rf"(?:[0-9]+|[0-9]{{1,3}}(?:{mark}[0-9]{{3}})+)"
        canonical = canonical.str.replace_all(grouping, "", literal=True)
    pattern = rf"\A[+-]?{integer_pattern}(?:{decimal}[0-9]+)?\z"
    canonical = canonical.str.replace_all(params.decimal_separator, ".", literal=True)
    # Check significant lengths before casting. Polars otherwise rounds excess
    # fractional digits, and a binary float cannot represent the coefficients.
    whole = canonical.str.extract(r"\A[+-]?0*([0-9]*)", 1)
    fraction = canonical.str.extract(r"\.([0-9]+)\z", 1).str.strip_chars_end("0")
    fits = (whole.str.len_bytes() <= params.precision - params.scale) & (
        fraction.str.len_bytes().fill_null(0) <= params.scale
    )
    valid = source.str.contains(pattern) & fits
    canonical = canonical.str.replace(r"\A([+-]?)0+([0-9])", "${1}${2}")
    canonical = canonical.str.replace(r"(\.[0-9]*?)0+\z", "${1}").str.strip_suffix(".")
    return (
        pl.when(valid)
        .then(canonical)
        .cast(pl.Decimal(params.precision, params.scale), strict=False)
    )


def parse_decimal(inputs: Mapping[str, pl.Expr], params: DecimalParams) -> ExpressionResult:
    source = inputs[VALUE]
    value = parse_fixed_point(source.str.strip_chars(), params)
    return checked(
        source,
        value,
        source.is_not_null() & value.is_null(),
        NUMBER_INVALID,
        NUMBER_INVALID_MESSAGE,
    )


PLUGINS = (
    ExpressionPlugin(
        expression_manifest(
            PARSE_DECIMAL_ID,
            DecimalParams,
            input_dtypes=STRING_INPUT,
            emits_issues=True,
        ),
        parse_decimal,
    ),
)

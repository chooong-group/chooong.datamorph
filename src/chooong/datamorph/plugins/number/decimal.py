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
from chooong.datamorph.core.schema import _MAX_DECIMAL_PRECISION
from chooong.datamorph.plugins.common import (
    _STRING_INPUT,
    _VALUE,
    _checked,
    _manifest,
    _Params,
)

type _Scale = Annotated[int, Field(ge=0, le=_MAX_DECIMAL_PRECISION)]


class _DecimalMark(StrEnum):
    DOT = "."
    COMMA = ","


class _GroupingMark(StrEnum):
    DOT = "."
    COMMA = ","
    SPACE = " "
    NO_BREAK_SPACE = "\u00a0"
    NARROW_NO_BREAK_SPACE = "\u202f"
    APOSTROPHE = "'"


class _RegionalParams(_Params):
    decimal_separator: Annotated[_DecimalMark, Field(strict=False)]
    grouping_separator: Annotated[_GroupingMark, Field(strict=False)] | None = None

    @model_validator(mode="after")
    def _distinct_separators(self) -> Self:
        if (
            self.grouping_separator is not None
            and self.decimal_separator.value == self.grouping_separator.value
        ):
            raise ValueError("decimal and grouping separators must differ")
        return self


class _DecimalParams(_RegionalParams):
    precision: Annotated[int, Field(ge=1, le=_MAX_DECIMAL_PRECISION)]
    scale: _Scale

    @model_validator(mode="after")
    def _fits_precision(self) -> Self:
        if self.scale > self.precision:
            raise ValueError("scale must not exceed precision")
        return self


def _parse_fixed_point(source: pl.Expr, params: _DecimalParams) -> pl.Expr:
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


def _parse_decimal(inputs: Mapping[str, pl.Expr], params: _DecimalParams) -> ExpressionResult:
    source = inputs[_VALUE]
    value = _parse_fixed_point(source.str.strip_chars(), params)
    return _checked(
        source,
        value,
        source.is_not_null() & value.is_null(),
        _IssueCode.NUMBER_INVALID,
        "Expected a regional decimal within the declared precision and scale",
    )


class _IssueCode(StrEnum):
    NUMBER_INVALID = "NUMBER_INVALID"


PLUGINS = (
    ExpressionPlugin(
        _manifest(
            "core.number.parse_decimal",
            _DecimalParams,
            input_dtypes=_STRING_INPUT,
            emits_issues=True,
        ),
        _parse_decimal,
    ),
)

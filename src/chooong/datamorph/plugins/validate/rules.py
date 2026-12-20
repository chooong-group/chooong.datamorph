"""Required values, ranges, patterns and cross-field validation."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated, Self

import polars as pl
from pydantic import Field, FiniteFloat, model_validator

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    PluginBindingError,
    SchemaExpressionPlugin,
)
from chooong.datamorph.plugins.common import (
    STRING_INPUT,
    VALUE,
    NoParams,
    Params,
    PatternParams,
    check_pattern,
    checked,
    expression_manifest,
)
from chooong.datamorph.plugins.number.literals import DType, number
from chooong.datamorph.rust import (
    MISSING_RANGE_BOUNDS_MESSAGE,
    REGEX_MISMATCH,
    REGEX_MISMATCH_MESSAGE,
    REQUIRED_ID,
    REQUIRED_VALUE_MISSING,
    REQUIRED_VALUE_MISSING_MESSAGE,
    REVERSED_RANGE_BOUNDS_MESSAGE,
    VALIDATE_RANGE_ID,
    VALIDATE_REGEX_ID,
    VALUE_OUT_OF_RANGE,
    VALUE_OUT_OF_RANGE_MESSAGE,
)


class RangeParams(Params):
    minimum: int | FiniteFloat | str | None = None
    maximum: int | FiniteFloat | str | None = None

    @model_validator(mode="after")
    def has_bound(self) -> Self:
        if self.minimum is None and self.maximum is None:
            raise ValueError(MISSING_RANGE_BOUNDS_MESSAGE)
        return self


def required(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    source = inputs[VALUE]
    return checked(
        source,
        source,
        source.is_null(),
        REQUIRED_VALUE_MISSING,
        REQUIRED_VALUE_MISSING_MESSAGE,
    )


def range_mask(source: pl.Expr, dtype: DType, params: RangeParams) -> pl.Expr:
    lower = number(params.minimum, dtype) if params.minimum is not None else None
    upper = number(params.maximum, dtype) if params.maximum is not None else None
    if lower is not None and upper is not None and lower > upper:
        raise ValueError(REVERSED_RANGE_BOUNDS_MESSAGE)
    masks = []
    if lower is not None:
        masks.append(source < pl.lit(lower, dtype=dtype))
    if upper is not None:
        masks.append(source > pl.lit(upper, dtype=dtype))
    if dtype.is_float():
        masks.append(source.is_nan())
    return pl.any_horizontal(masks).fill_null(False)


def range(
    inputs: Mapping[str, pl.Expr], params: RangeParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[VALUE]
    name = source.meta.output_name()
    dtype = schema[name]
    try:
        invalid = range_mask(source, dtype, params)
    except ValueError as exc:
        raise PluginBindingError(f"params for column {name!r} ({dtype}): {exc}") from exc
    return checked(
        source,
        source,
        invalid,
        VALUE_OUT_OF_RANGE,
        VALUE_OUT_OF_RANGE_MESSAGE,
    )


class Comparison(StrEnum):
    EQ = "eq"
    NE = "ne"
    LT = "lt"
    LE = "le"
    GT = "gt"
    GE = "ge"

    def matches(self, left: pl.Expr, right: pl.Expr) -> pl.Expr:
        match self:
            case self.EQ:
                return left.eq(right)
            case self.NE:
                return left.ne(right)
            case self.LT:
                return left.lt(right)
            case self.LE:
                return left.le(right)
            case self.GT:
                return left.gt(right)
            case self.GE:
                return left.ge(right)


class CompareParams(Params):
    operator: Annotated[Comparison, Field(strict=False)]


def validate_regex(inputs: Mapping[str, pl.Expr], params: PatternParams) -> ExpressionResult:
    check_pattern(params.pattern)
    source = inputs[VALUE]
    return checked(
        source,
        source,
        ~source.str.contains(params.pattern).fill_null(True),
        REGEX_MISMATCH,
        REGEX_MISMATCH_MESSAGE,
    )


def compare(
    inputs: Mapping[str, pl.Expr], params: CompareParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[VALUE]
    other = inputs["other"]
    dtype = schema[source.meta.output_name()]
    if dtype != schema[other.meta.output_name()]:
        raise PluginBindingError("value and other must have the same dtype")
    if not (dtype.is_numeric() or dtype.is_temporal() or dtype in (pl.String, pl.Boolean)):
        raise PluginBindingError("comparison requires numeric, temporal, String or Boolean inputs")
    invalid = ~params.operator.matches(source, other)
    if dtype.is_float():
        invalid |= source.is_nan() | other.is_nan()
    return checked(
        source,
        source,
        (source.is_not_null() & other.is_not_null() & invalid).fill_null(False),
        IssueCode.COMPARISON_FAILED,
        "Values fail the configured comparison",
    )


class IssueCode(StrEnum):
    COMPARISON_FAILED = "COMPARISON_FAILED"


PLUGINS = (
    ExpressionPlugin(expression_manifest(REQUIRED_ID, NoParams, emits_issues=True), required),
    SchemaExpressionPlugin(
        expression_manifest(VALIDATE_RANGE_ID, RangeParams, emits_issues=True), range
    ),
    ExpressionPlugin(
        expression_manifest(
            VALIDATE_REGEX_ID, PatternParams, input_dtypes=STRING_INPUT, emits_issues=True
        ),
        validate_regex,
    ),
    SchemaExpressionPlugin(
        expression_manifest(
            "core.validate.compare",
            CompareParams,
            input_roles=(VALUE, "other"),
            emits_issues=True,
        ),
        compare,
    ),
)

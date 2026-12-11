"""Required values, ranges, patterns and cross-field validation."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated, Self

import polars as pl
from pydantic import Field, FiniteFloat, model_validator

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    _PluginBindingError,
    _SchemaExpressionPlugin,
)
from chooong.datamorph.plugins.common import (
    _STRING_INPUT,
    _VALUE,
    _check_pattern,
    _checked,
    _manifest,
    _NoParams,
    _Params,
    _PatternParams,
)
from chooong.datamorph.plugins.number.literals import _DType, _number


class _RangeParams(_Params):
    minimum: int | FiniteFloat | str | None = None
    maximum: int | FiniteFloat | str | None = None

    @model_validator(mode="after")
    def _has_bound(self) -> Self:
        if self.minimum is None and self.maximum is None:
            raise ValueError("specify at least one of minimum and maximum")
        return self


def _required(inputs: Mapping[str, pl.Expr], params: _NoParams) -> ExpressionResult:
    source = inputs[_VALUE]
    return _checked(
        source,
        source,
        source.is_null(),
        _IssueCode.REQUIRED_VALUE_MISSING,
        "Required value is null",
    )


def _range_mask(source: pl.Expr, dtype: _DType, params: _RangeParams) -> pl.Expr:
    lower = _number(params.minimum, dtype) if params.minimum is not None else None
    upper = _number(params.maximum, dtype) if params.maximum is not None else None
    if lower is not None and upper is not None and lower > upper:
        raise ValueError("minimum must be less than or equal to maximum")
    masks = []
    if lower is not None:
        masks.append(source < pl.lit(lower, dtype=dtype))
    if upper is not None:
        masks.append(source > pl.lit(upper, dtype=dtype))
    if dtype.is_float():
        masks.append(source.is_nan())
    return pl.any_horizontal(masks).fill_null(False)


def _range(
    inputs: Mapping[str, pl.Expr], params: _RangeParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[_VALUE]
    name = source.meta.output_name()
    dtype = schema[name]
    try:
        invalid = _range_mask(source, dtype, params)
    except ValueError as exc:
        raise _PluginBindingError(f"params for column {name!r} ({dtype}): {exc}") from exc
    return _checked(
        source,
        source,
        invalid,
        _IssueCode.VALUE_OUT_OF_RANGE,
        "Value is outside the inclusive range",
    )


class _Comparison(StrEnum):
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


class _CompareParams(_Params):
    operator: Annotated[_Comparison, Field(strict=False)]


def _validate_regex(inputs: Mapping[str, pl.Expr], params: _PatternParams) -> ExpressionResult:
    _check_pattern(params.pattern)
    source = inputs[_VALUE]
    return _checked(
        source,
        source,
        ~source.str.contains(params.pattern).fill_null(True),
        _IssueCode.REGEX_MISMATCH,
        "Value does not match the configured pattern",
    )


def _compare(
    inputs: Mapping[str, pl.Expr], params: _CompareParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[_VALUE]
    other = inputs["other"]
    dtype = schema[source.meta.output_name()]
    if dtype != schema[other.meta.output_name()]:
        raise _PluginBindingError("value and other must have the same dtype")
    if not (dtype.is_numeric() or dtype.is_temporal() or dtype in (pl.String, pl.Boolean)):
        raise _PluginBindingError("comparison requires numeric, temporal, String or Boolean inputs")
    invalid = ~params.operator.matches(source, other)
    if dtype.is_float():
        invalid |= source.is_nan() | other.is_nan()
    return _checked(
        source,
        source,
        (source.is_not_null() & other.is_not_null() & invalid).fill_null(False),
        _IssueCode.COMPARISON_FAILED,
        "Values fail the configured comparison",
    )


class _IssueCode(StrEnum):
    REQUIRED_VALUE_MISSING = "REQUIRED_VALUE_MISSING"
    VALUE_OUT_OF_RANGE = "VALUE_OUT_OF_RANGE"
    REGEX_MISMATCH = "REGEX_MISMATCH"
    COMPARISON_FAILED = "COMPARISON_FAILED"


PLUGINS = (
    ExpressionPlugin(_manifest("core.validate.required", _NoParams, emits_issues=True), _required),
    _SchemaExpressionPlugin(
        _manifest("core.validate.range", _RangeParams, emits_issues=True), _range
    ),
    ExpressionPlugin(
        _manifest(
            "core.validate.regex", _PatternParams, input_dtypes=_STRING_INPUT, emits_issues=True
        ),
        _validate_regex,
    ),
    _SchemaExpressionPlugin(
        _manifest(
            "core.validate.compare",
            _CompareParams,
            input_roles=(_VALUE, "other"),
            emits_issues=True,
        ),
        _compare,
    ),
)

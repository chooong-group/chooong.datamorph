"""Gregorian and Persian conversion within the verified Iranian calendar range."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated

import polars as pl
from pydantic import Field

from chooong.datamorph import rust
from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    IssueRule,
    _PluginBindingError,
)
from chooong.datamorph.plugins.common import _STRING_INPUT, _VALUE, _manifest, _Params

_FIRST_PERSIAN_YEAR = 1304
_LAST_PERSIAN_YEAR = 1498
_GREGORIAN_YEAR_OFFSET = 621
_ISO_FORMAT = "%Y-%m-%d"
_DATE_PATTERN = r"\A[0-9]{4}-[0-9]{2}-[0-9]{2}\z"
_LONG_MONTHS = 6
_MONTHS_PER_YEAR = 12
_DAYS_BEFORE_MEHR = _LONG_MONTHS * 31
_DAYS_BEFORE_ESFAND = _DAYS_BEFORE_MEHR + (_MONTHS_PER_YEAR - _LONG_MONTHS - 1) * 30


class _Calendar(StrEnum):
    GREGORIAN = "gregorian"
    PERSIAN = "persian"


class _IssueCode(StrEnum):
    DATE_INVALID = "DATE_INVALID"
    DATE_OUT_OF_RANGE = "DATE_OUT_OF_RANGE"


class _CalendarParams(_Params):
    source_calendar: Annotated[_Calendar, Field(strict=False)]
    target_calendar: Annotated[_Calendar, Field(strict=False)]


def _conversion_result(
    source: pl.Expr, value: pl.Expr, valid: pl.Expr, supported: pl.Expr
) -> ExpressionResult:
    field = source.meta.output_name()
    return ExpressionResult(
        pl.when(valid & supported).then(value),
        (
            IssueRule(
                source.is_not_null() & ~valid.fill_null(False),
                _IssueCode.DATE_INVALID,
                "Expected a valid source calendar date in YYYY-MM-DD format",
                field,
                source,
            ),
            IssueRule(
                (valid & ~supported).fill_null(False),
                _IssueCode.DATE_OUT_OF_RANGE,
                "Date is outside the verified Gregorian/Persian conversion range",
                field,
                source,
            ),
        ),
    )


def _to_persian(
    source: pl.Expr, text: pl.Expr, year_starts: list[int], starts: pl.Expr
) -> ExpressionResult:
    parsed = text.str.to_date(_ISO_FORMAT, strict=False)
    days = parsed.to_physical()
    supported = days.is_between(year_starts[0], year_starts[-1], closed="left")
    candidate = parsed.dt.year() - (_FIRST_PERSIAN_YEAR + _GREGORIAN_YEAR_OFFSET)
    candidate_start = starts.list.get(candidate, null_on_oob=True)
    # Nowruz always falls in the Gregorian year indexed by candidate.
    # January to the eve of Nowruz still belong to the preceding Persian year.
    index = candidate - (days < candidate_start).cast(pl.Int32)
    ordinal = days - starts.list.get(index, null_on_oob=True)
    first_half = ordinal < _DAYS_BEFORE_MEHR
    month = (
        pl.when(first_half)
        .then(ordinal // 31 + 1)
        .otherwise((ordinal - _DAYS_BEFORE_MEHR) // 30 + 7)
    )
    day = (
        pl.when(first_half).then(ordinal % 31 + 1).otherwise((ordinal - _DAYS_BEFORE_MEHR) % 30 + 1)
    )
    value = pl.concat_str(
        (index + _FIRST_PERSIAN_YEAR).cast(pl.String),
        month.cast(pl.String).str.pad_start(2, "0"),
        day.cast(pl.String).str.pad_start(2, "0"),
        separator="-",
    )
    return _conversion_result(source, value, parsed.is_not_null(), supported)


def _to_gregorian(source: pl.Expr, text: pl.Expr, starts: pl.Expr) -> ExpressionResult:
    year = text.str.slice(0, 4).cast(pl.Int32)
    month = text.str.slice(5, 2).cast(pl.Int32)
    day = text.str.slice(8, 2).cast(pl.Int32)
    supported = year.is_between(_FIRST_PERSIAN_YEAR, _LAST_PERSIAN_YEAR)
    index = year - _FIRST_PERSIAN_YEAR
    start = starts.list.get(index, null_on_oob=True)
    next_start = starts.list.get(index + 1, null_on_oob=True)
    day_limit = (
        pl.when(month <= _LONG_MONTHS)
        .then(31)
        .when((month < _MONTHS_PER_YEAR) | ~supported)
        .then(30)
        .otherwise(next_start - start - _DAYS_BEFORE_ESFAND)
    )
    valid = month.is_between(1, _MONTHS_PER_YEAR) & day.is_between(1, day_limit)
    preceding_months = month - 1
    offset = preceding_months * 30 + preceding_months.clip(upper_bound=_LONG_MONTHS) + day - 1
    value = (start + offset).cast(pl.Date).dt.to_string(_ISO_FORMAT)
    return _conversion_result(source, value, valid, supported)


def _convert_calendar(inputs: Mapping[str, pl.Expr], params: _CalendarParams) -> ExpressionResult:
    if params.source_calendar is params.target_calendar:
        raise _PluginBindingError("source_calendar and target_calendar must differ")
    source = inputs[_VALUE]
    text = pl.when(source.str.contains(_DATE_PATTERN) & ~source.str.starts_with("0000")).then(
        source
    )
    year_starts = rust._persian_year_starts(_FIRST_PERSIAN_YEAR, _LAST_PERSIAN_YEAR)
    starts = pl.lit(pl.Series([year_starts], dtype=pl.List(pl.Int32)))
    if params.source_calendar is _Calendar.GREGORIAN:
        return _to_persian(source, text, year_starts, starts)
    return _to_gregorian(source, text, starts)


PLUGINS = (
    ExpressionPlugin(
        _manifest(
            "core.date.convert_calendar",
            _CalendarParams,
            input_dtypes=_STRING_INPUT,
            emits_issues=True,
        ),
        _convert_calendar,
    ),
)

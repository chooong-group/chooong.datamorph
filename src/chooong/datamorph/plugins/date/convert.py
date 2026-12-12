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
    PluginBindingError,
)
from chooong.datamorph.plugins.common import STRING_INPUT, VALUE, Params, expression_manifest

FIRST_PERSIAN_YEAR = 1304
LAST_PERSIAN_YEAR = 1498
GREGORIAN_YEAR_OFFSET = 621
ISO_FORMAT = "%Y-%m-%d"
DATE_PATTERN = r"\A[0-9]{4}-[0-9]{2}-[0-9]{2}\z"
LONG_MONTHS = 6
MONTHS_PER_YEAR = 12
DAYS_BEFORE_MEHR = LONG_MONTHS * 31
DAYS_BEFORE_ESFAND = DAYS_BEFORE_MEHR + (MONTHS_PER_YEAR - LONG_MONTHS - 1) * 30


class Calendar(StrEnum):
    GREGORIAN = "gregorian"
    PERSIAN = "persian"


class IssueCode(StrEnum):
    DATE_INVALID = "DATE_INVALID"
    DATE_OUT_OF_RANGE = "DATE_OUT_OF_RANGE"


class CalendarParams(Params):
    source_calendar: Annotated[Calendar, Field(strict=False)]
    target_calendar: Annotated[Calendar, Field(strict=False)]


def conversion_result(
    source: pl.Expr, value: pl.Expr, valid: pl.Expr, supported: pl.Expr
) -> ExpressionResult:
    field = source.meta.output_name()
    return ExpressionResult(
        pl.when(valid & supported).then(value),
        (
            IssueRule(
                source.is_not_null() & ~valid.fill_null(False),
                IssueCode.DATE_INVALID,
                "Expected a valid source calendar date in YYYY-MM-DD format",
                field,
                source,
            ),
            IssueRule(
                (valid & ~supported).fill_null(False),
                IssueCode.DATE_OUT_OF_RANGE,
                "Date is outside the verified Gregorian/Persian conversion range",
                field,
                source,
            ),
        ),
    )


def to_persian(
    source: pl.Expr, text: pl.Expr, year_starts: list[int], starts: pl.Expr
) -> ExpressionResult:
    parsed = text.str.to_date(ISO_FORMAT, strict=False)
    days = parsed.to_physical()
    supported = days.is_between(year_starts[0], year_starts[-1], closed="left")
    candidate = parsed.dt.year() - (FIRST_PERSIAN_YEAR + GREGORIAN_YEAR_OFFSET)
    candidate_start = starts.list.get(candidate, null_on_oob=True)
    # Nowruz always falls in the Gregorian year indexed by candidate.
    # January to the eve of Nowruz still belong to the preceding Persian year.
    index = candidate - (days < candidate_start).cast(pl.Int32)
    ordinal = days - starts.list.get(index, null_on_oob=True)
    first_half = ordinal < DAYS_BEFORE_MEHR
    month = (
        pl.when(first_half)
        .then(ordinal // 31 + 1)
        .otherwise((ordinal - DAYS_BEFORE_MEHR) // 30 + 7)
    )
    day = (
        pl.when(first_half).then(ordinal % 31 + 1).otherwise((ordinal - DAYS_BEFORE_MEHR) % 30 + 1)
    )
    value = pl.concat_str(
        (index + FIRST_PERSIAN_YEAR).cast(pl.String),
        month.cast(pl.String).str.pad_start(2, "0"),
        day.cast(pl.String).str.pad_start(2, "0"),
        separator="-",
    )
    return conversion_result(source, value, parsed.is_not_null(), supported)


def to_gregorian(source: pl.Expr, text: pl.Expr, starts: pl.Expr) -> ExpressionResult:
    year = text.str.slice(0, 4).cast(pl.Int32)
    month = text.str.slice(5, 2).cast(pl.Int32)
    day = text.str.slice(8, 2).cast(pl.Int32)
    supported = year.is_between(FIRST_PERSIAN_YEAR, LAST_PERSIAN_YEAR)
    index = year - FIRST_PERSIAN_YEAR
    start = starts.list.get(index, null_on_oob=True)
    next_start = starts.list.get(index + 1, null_on_oob=True)
    day_limit = (
        pl.when(month <= LONG_MONTHS)
        .then(31)
        .when((month < MONTHS_PER_YEAR) | ~supported)
        .then(30)
        .otherwise(next_start - start - DAYS_BEFORE_ESFAND)
    )
    valid = month.is_between(1, MONTHS_PER_YEAR) & day.is_between(1, day_limit)
    preceding_months = month - 1
    offset = preceding_months * 30 + preceding_months.clip(upper_bound=LONG_MONTHS) + day - 1
    value = (start + offset).cast(pl.Date).dt.to_string(ISO_FORMAT)
    return conversion_result(source, value, valid, supported)


def convert_calendar(inputs: Mapping[str, pl.Expr], params: CalendarParams) -> ExpressionResult:
    if params.source_calendar is params.target_calendar:
        raise PluginBindingError("source_calendar and target_calendar must differ")
    source = inputs[VALUE]
    text = pl.when(source.str.contains(DATE_PATTERN) & ~source.str.starts_with("0000")).then(source)
    year_starts = rust.persian_year_starts(FIRST_PERSIAN_YEAR, LAST_PERSIAN_YEAR)
    starts = pl.lit(pl.Series([year_starts], dtype=pl.List(pl.Int32)))
    if params.source_calendar is Calendar.GREGORIAN:
        return to_persian(source, text, year_starts, starts)
    return to_gregorian(source, text, starts)


PLUGINS = (
    ExpressionPlugin(
        expression_manifest(
            "core.date.convert_calendar",
            CalendarParams,
            input_dtypes=STRING_INPUT,
            emits_issues=True,
        ),
        convert_calendar,
    ),
)

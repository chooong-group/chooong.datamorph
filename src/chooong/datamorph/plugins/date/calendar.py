"""Gregorian calendar arithmetic and explicit date and time formats."""

import re
from collections.abc import Callable, Mapping
from datetime import date
from enum import StrEnum
from typing import Annotated, Final

import polars as pl
from pydantic import Field, model_validator

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    InputDType,
    IssueRule,
    PluginBindingError,
)
from chooong.datamorph.core.schema import string
from chooong.datamorph.plugins.common import (
    STRING_INPUT,
    VALUE,
    IsoDate,
    NoParams,
    Params,
    checked,
    expression_manifest,
)
from chooong.datamorph.plugins.date.timezone import supported_datetime
from chooong.datamorph.rust import (
    DATE_ADD_ID,
    DATE_ADD_MAX_DAYS,
    DATE_ADD_MAX_MONTHS,
    DATE_ADD_OUT_OF_RANGE_MESSAGE,
    DATE_DIFF_ID,
    FIRST_DATE_DAY,
    LAST_DATE_DAY,
)

DATE_INPUT = (InputDType(VALUE, pl.Date()),)
DATE_PAIR = (InputDType("start", pl.Date()), InputDType("end", pl.Date()))
WEEK_DAYS: Final = 7

DATE_TOKENS: Final = {"%Y": "[0-9]{4}", "%m": "[0-9]{2}", "%d": "[0-9]{2}"}

TIME_TOKENS: Final = {
    "%H": "[0-9]{2}",
    "%M": "[0-9]{2}",
    "%S": "[0-5][0-9]",
    "%.3f": r"\.[0-9]{3}",
    "%.6f": r"\.[0-9]{6}",
    "%:z": r"(?:Z|\+[0-9]{2}:[0-9]{2}|-[0-9]{2}:[0-9]{2})",
}

TOKEN = re.compile(r"%\.3f|%\.6f|%:z|%.|%|[^%]+")


class FormatParams(Params):
    format: Annotated[str, Field(min_length=1, max_length=128)]


class AddParams(Params):
    months: Annotated[int, Field(ge=-DATE_ADD_MAX_MONTHS, le=DATE_ADD_MAX_MONTHS)] = 0
    days: Annotated[int, Field(ge=-DATE_ADD_MAX_DAYS, le=DATE_ADD_MAX_DAYS)] = 0


class BusinessDaysParams(Params):
    weekend: Annotated[list[Annotated[int, Field(ge=1, le=WEEK_DAYS)]], Field(max_length=7)] = (
        Field(default_factory=lambda: [6, 7])
    )
    holidays: list[IsoDate] = Field(default_factory=list)

    @model_validator(mode="after")
    def calendar(self) -> "BusinessDaysParams":
        if len(set(self.weekend)) != len(self.weekend) or len(self.weekend) == WEEK_DAYS:
            raise ValueError("weekend requires unique ISO weekdays and at least one working day")
        if len(set(self.holidays)) != len(self.holidays):
            raise ValueError("holidays must contain unique dates")
        return self


class YearLabel(StrEnum):
    START = "start"
    END = "end"


class FiscalPeriodParams(Params):
    start_month: Annotated[int, Field(ge=1, le=12)]
    year_label: Annotated[YearLabel, Field(strict=False)]


class DatePart(StrEnum):
    YEAR = "year"
    MONTH = "month"
    DAY = "day"
    QUARTER = "quarter"
    ISO_YEAR = "iso_year"
    ISO_WEEK = "iso_week"
    WEEKDAY = "weekday"


DATE_EXTRACTORS: Final[Mapping[DatePart, Callable[[pl.Expr], pl.Expr]]] = {
    DatePart.YEAR: lambda day: day.dt.year(),
    DatePart.MONTH: lambda day: day.dt.month(),
    DatePart.DAY: lambda day: day.dt.day(),
    DatePart.QUARTER: lambda day: day.dt.quarter(),
    DatePart.ISO_YEAR: lambda day: day.dt.iso_year(),
    DatePart.ISO_WEEK: lambda day: day.dt.week(),
    DatePart.WEEKDAY: lambda day: day.dt.weekday(),
}


class ExtractParams(Params):
    part: Annotated[DatePart, Field(strict=False)]


def format_tokens(format: str, tokens: Mapping[str, str]) -> list[str]:
    parts = TOKEN.findall(string(format))
    if any(part.startswith("%") and part != "%%" and part not in tokens for part in parts):
        raise PluginBindingError("params.format contains an unsupported strftime directive")
    return parts


def parse_pattern(parts: list[str], tokens: Mapping[str, str], required: set[str]) -> str:
    fields = [part for part in parts if part in tokens]
    if not required.issubset(fields) or len(set(fields)) != len(fields):
        raise PluginBindingError("params.format must contain each required date/time field once")
    fractions = [index for index, part in enumerate(parts) if part in ("%.3f", "%.6f")]
    if fractions and (len(fractions) != 1 or fractions[0] == 0 or parts[fractions[0] - 1] != "%S"):
        raise PluginBindingError("params.format requires fractional seconds immediately after %S")
    return (
        r"\A"
        + "".join(tokens.get(part, re.escape(part.replace("%%", "%"))) for part in parts)
        + r"\z"
    )


def supported_date(source: pl.Expr) -> pl.Expr:
    return source.to_physical().is_between(FIRST_DATE_DAY, LAST_DATE_DAY)


def parse_date(inputs: Mapping[str, pl.Expr], params: FormatParams) -> ExpressionResult:
    source = inputs[VALUE]
    parts = format_tokens(params.format, DATE_TOKENS)
    pattern = parse_pattern(parts, DATE_TOKENS, set(DATE_TOKENS))
    parsed = (
        pl.when(source.str.contains(pattern)).then(source).str.to_date(params.format, strict=False)
    )
    value = pl.when(supported_date(parsed)).then(parsed)
    return checked(
        source,
        value,
        source.is_not_null() & value.is_null(),
        IssueCode.DATE_INVALID,
        "Expected a Gregorian date matching the configured format",
    )


def parse_datetime(inputs: Mapping[str, pl.Expr], params: FormatParams) -> ExpressionResult:
    source = inputs[VALUE]
    tokens = {**DATE_TOKENS, **TIME_TOKENS}
    parts = format_tokens(params.format, tokens)
    required = set(DATE_TOKENS).union(("%H", "%M", "%S"))
    pattern = parse_pattern(parts, tokens, required)
    with_offset = "%:z" in parts
    if with_offset and parts[-1] != "%:z":
        raise PluginBindingError("params.format requires the UTC offset at the end")
    syntax = source.str.contains(pattern)
    text = source
    if with_offset:
        syntax &= ~source.str.ends_with("-00:00")
        text = source.str.replace(r"Z\z", "+00:00")
    dtype = pl.Datetime("us", "UTC" if with_offset else None)
    parsed = pl.when(syntax).then(text).str.strptime(dtype, params.format, strict=False)
    supported = supported_datetime(parsed.to_physical(), dtype)
    # A local year zero must not become year one after applying its offset.
    year_syntax = "".join(
        tokens.get(part, re.escape(part.replace("%%", "%"))) for part in parts[: parts.index("%Y")]
    )
    year_zero = source.str.contains(r"\A" + year_syntax + "0000")
    value = pl.when(supported & ~year_zero).then(parsed)
    return checked(
        source,
        value,
        source.is_not_null() & value.is_null(),
        IssueCode.DATETIME_INVALID,
        "Expected a datetime matching the configured format",
    )


def format_date(inputs: Mapping[str, pl.Expr], params: FormatParams) -> ExpressionResult:
    source = inputs[VALUE]
    format_tokens(params.format, DATE_TOKENS)
    safe = pl.when(supported_date(source)).then(source)
    return checked(
        source,
        safe.dt.to_string(params.format),
        source.is_not_null() & safe.is_null(),
        IssueCode.DATE_OUT_OF_RANGE,
        "Date is outside the supported years 0001 through 9999",
    )


def add_date(inputs: Mapping[str, pl.Expr], params: AddParams) -> ExpressionResult:
    source = inputs[VALUE]
    safe = pl.when(supported_date(source)).then(source)
    shifted = safe.dt.offset_by(f"{params.months}mo") if params.months else safe
    days = shifted.to_physical() + params.days
    value = pl.when(days.is_between(FIRST_DATE_DAY, LAST_DATE_DAY)).then(days.cast(pl.Date))
    return checked(
        source,
        value,
        source.is_not_null() & value.is_null(),
        IssueCode.DATE_OUT_OF_RANGE,
        DATE_ADD_OUT_OF_RANGE_MESSAGE,
    )


def diff_date(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    return ExpressionResult(
        inputs["end"].to_physical().cast(pl.Int64) - inputs["start"].to_physical().cast(pl.Int64)
    )


def extract_date(inputs: Mapping[str, pl.Expr], params: ExtractParams) -> ExpressionResult:
    source = inputs[VALUE]
    safe = pl.when(supported_date(source)).then(source)
    return checked(
        source,
        DATE_EXTRACTORS[params.part](safe).cast(pl.Int32),
        source.is_not_null() & safe.is_null(),
        IssueCode.DATE_OUT_OF_RANGE,
        "Date is outside the supported years 0001 through 9999",
    )


def supported_date_issue(source: pl.Expr, invalid: pl.Expr) -> IssueRule:
    return IssueRule(
        invalid.fill_null(False),
        IssueCode.DATE_OUT_OF_RANGE,
        "Date or fiscal year is outside years 0001 through 9999",
        source.meta.output_name(),
    )


def business_days(inputs: Mapping[str, pl.Expr], params: BusinessDaysParams) -> ExpressionResult:
    start, end = inputs["start"], inputs["end"]
    present = start.is_not_null() & end.is_not_null()
    start_ok, end_ok = supported_date(start), supported_date(end)
    valid = present & start_ok & end_ok
    reverse = start > end
    lower = pl.when(valid).then(pl.when(reverse).then(end).otherwise(start))
    upper = pl.when(valid).then(pl.when(reverse).then(start).otherwise(end))
    weekend = frozenset(params.weekend)
    count = pl.business_day_count(
        lower,
        upper,
        week_mask=tuple(day not in weekend for day in range(1, WEEK_DAYS + 1)),
        holidays=sorted(params.holidays),
    ).cast(pl.Int64)
    sign = pl.when(reverse).then(-1).otherwise(1)
    return ExpressionResult(
        count * sign,
        (
            supported_date_issue(start, present & ~start_ok),
            supported_date_issue(end, present & ~end_ok),
        ),
    )


def fiscal_period(inputs: Mapping[str, pl.Expr], params: FiscalPeriodParams) -> ExpressionResult:
    source = inputs[VALUE]
    safe = pl.when(supported_date(source)).then(source)
    month = safe.dt.month()
    period = (month - params.start_month + 12) % 12 + 1
    label_at_end = params.year_label is YearLabel.END and params.start_month != 1
    fiscal_year = safe.dt.year() - (month < params.start_month).cast(pl.Int32) + int(label_at_end)
    valid = fiscal_year.is_between(date.min.year, date.max.year).fill_null(False)
    value = pl.when(valid).then(
        pl.struct(
            fiscal_year.alias("fiscal_year"),
            ((period - 1) // 3 + 1).cast(pl.Int8).alias("quarter"),
            period.cast(pl.Int8).alias("period"),
        )
    )
    return ExpressionResult(value, (supported_date_issue(source, source.is_not_null() & ~valid),))


class IssueCode(StrEnum):
    DATE_INVALID = "DATE_INVALID"
    DATE_OUT_OF_RANGE = "DATE_OUT_OF_RANGE"
    DATETIME_INVALID = "DATETIME_INVALID"


PLUGINS = (
    ExpressionPlugin(
        expression_manifest(
            "core.date.parse", FormatParams, input_dtypes=STRING_INPUT, emits_issues=True
        ),
        parse_date,
    ),
    ExpressionPlugin(
        expression_manifest(
            "core.date.format", FormatParams, input_dtypes=DATE_INPUT, emits_issues=True
        ),
        format_date,
    ),
    ExpressionPlugin(
        expression_manifest(DATE_ADD_ID, AddParams, input_dtypes=DATE_INPUT, emits_issues=True),
        add_date,
    ),
    ExpressionPlugin(
        expression_manifest(
            DATE_DIFF_ID,
            NoParams,
            input_roles=("start", "end"),
            input_dtypes=DATE_PAIR,
        ),
        diff_date,
    ),
    ExpressionPlugin(
        expression_manifest(
            "core.date.extract", ExtractParams, input_dtypes=DATE_INPUT, emits_issues=True
        ),
        extract_date,
    ),
    ExpressionPlugin(
        expression_manifest(
            "core.date.business_days",
            BusinessDaysParams,
            input_roles=("start", "end"),
            input_dtypes=DATE_PAIR,
            emits_issues=True,
        ),
        business_days,
    ),
    ExpressionPlugin(
        expression_manifest(
            "core.date.fiscal_period",
            FiscalPeriodParams,
            input_dtypes=DATE_INPUT,
            emits_issues=True,
        ),
        fiscal_period,
    ),
    ExpressionPlugin(
        expression_manifest(
            "core.datetime.parse", FormatParams, input_dtypes=STRING_INPUT, emits_issues=True
        ),
        parse_datetime,
    ),
)

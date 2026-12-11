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
    _PluginBindingError,
)
from chooong.datamorph.core.schema import _string
from chooong.datamorph.plugins.common import (
    _STRING_INPUT,
    _VALUE,
    _checked,
    _IsoDate,
    _manifest,
    _NoParams,
    _Params,
)
from chooong.datamorph.plugins.date.timezone import _supported_datetime

_DATE_INPUT = (InputDType(_VALUE, pl.Date()),)
_DATE_PAIR = (InputDType("start", pl.Date()), InputDType("end", pl.Date()))
_WEEK_DAYS: Final = 7

_EPOCH = date(1970, 1, 1)

_FIRST_DAY = (date.min - _EPOCH).days

_LAST_DAY = (date.max - _EPOCH).days

_DATE_TOKENS: Final = {"%Y": "[0-9]{4}", "%m": "[0-9]{2}", "%d": "[0-9]{2}"}

_TIME_TOKENS: Final = {
    "%H": "[0-9]{2}",
    "%M": "[0-9]{2}",
    "%S": "[0-5][0-9]",
    "%.3f": r"\.[0-9]{3}",
    "%.6f": r"\.[0-9]{6}",
    "%:z": r"(?:Z|\+[0-9]{2}:[0-9]{2}|-[0-9]{2}:[0-9]{2})",
}

_TOKEN = re.compile(r"%\.3f|%\.6f|%:z|%.|%|[^%]+")


class _FormatParams(_Params):
    format: Annotated[str, Field(min_length=1, max_length=128)]


class _AddParams(_Params):
    months: Annotated[int, Field(ge=-120_000, le=120_000)] = 0
    days: Annotated[int, Field(ge=-3_652_059, le=3_652_059)] = 0


class _BusinessDaysParams(_Params):
    weekend: Annotated[list[Annotated[int, Field(ge=1, le=_WEEK_DAYS)]], Field(max_length=7)] = (
        Field(default_factory=lambda: [6, 7])
    )
    holidays: list[_IsoDate] = Field(default_factory=list)

    @model_validator(mode="after")
    def _calendar(self) -> "_BusinessDaysParams":
        if len(set(self.weekend)) != len(self.weekend) or len(self.weekend) == _WEEK_DAYS:
            raise ValueError("weekend requires unique ISO weekdays and at least one working day")
        if len(set(self.holidays)) != len(self.holidays):
            raise ValueError("holidays must contain unique dates")
        return self


class _YearLabel(StrEnum):
    START = "start"
    END = "end"


class _FiscalPeriodParams(_Params):
    start_month: Annotated[int, Field(ge=1, le=12)]
    year_label: Annotated[_YearLabel, Field(strict=False)]


class _DatePart(StrEnum):
    YEAR = "year"
    MONTH = "month"
    DAY = "day"
    QUARTER = "quarter"
    ISO_YEAR = "iso_year"
    ISO_WEEK = "iso_week"
    WEEKDAY = "weekday"


_DATE_EXTRACTORS: Final[Mapping[_DatePart, Callable[[pl.Expr], pl.Expr]]] = {
    _DatePart.YEAR: lambda day: day.dt.year(),
    _DatePart.MONTH: lambda day: day.dt.month(),
    _DatePart.DAY: lambda day: day.dt.day(),
    _DatePart.QUARTER: lambda day: day.dt.quarter(),
    _DatePart.ISO_YEAR: lambda day: day.dt.iso_year(),
    _DatePart.ISO_WEEK: lambda day: day.dt.week(),
    _DatePart.WEEKDAY: lambda day: day.dt.weekday(),
}


class _ExtractParams(_Params):
    part: Annotated[_DatePart, Field(strict=False)]


def _format_tokens(format: str, tokens: Mapping[str, str]) -> list[str]:
    parts = _TOKEN.findall(_string(format))
    if any(part.startswith("%") and part != "%%" and part not in tokens for part in parts):
        raise _PluginBindingError("params.format contains an unsupported strftime directive")
    return parts


def _parse_pattern(parts: list[str], tokens: Mapping[str, str], required: set[str]) -> str:
    fields = [part for part in parts if part in tokens]
    if not required.issubset(fields) or len(set(fields)) != len(fields):
        raise _PluginBindingError("params.format must contain each required date/time field once")
    fractions = [index for index, part in enumerate(parts) if part in ("%.3f", "%.6f")]
    if fractions and (len(fractions) != 1 or fractions[0] == 0 or parts[fractions[0] - 1] != "%S"):
        raise _PluginBindingError("params.format requires fractional seconds immediately after %S")
    return (
        r"\A"
        + "".join(tokens.get(part, re.escape(part.replace("%%", "%"))) for part in parts)
        + r"\z"
    )


def _supported_date(source: pl.Expr) -> pl.Expr:
    return source.to_physical().is_between(_FIRST_DAY, _LAST_DAY)


def _parse_date(inputs: Mapping[str, pl.Expr], params: _FormatParams) -> ExpressionResult:
    source = inputs[_VALUE]
    parts = _format_tokens(params.format, _DATE_TOKENS)
    pattern = _parse_pattern(parts, _DATE_TOKENS, set(_DATE_TOKENS))
    parsed = (
        pl.when(source.str.contains(pattern)).then(source).str.to_date(params.format, strict=False)
    )
    value = pl.when(_supported_date(parsed)).then(parsed)
    return _checked(
        source,
        value,
        source.is_not_null() & value.is_null(),
        _IssueCode.DATE_INVALID,
        "Expected a Gregorian date matching the configured format",
    )


def _parse_datetime(inputs: Mapping[str, pl.Expr], params: _FormatParams) -> ExpressionResult:
    source = inputs[_VALUE]
    tokens = {**_DATE_TOKENS, **_TIME_TOKENS}
    parts = _format_tokens(params.format, tokens)
    required = set(_DATE_TOKENS).union(("%H", "%M", "%S"))
    pattern = _parse_pattern(parts, tokens, required)
    with_offset = "%:z" in parts
    if with_offset and parts[-1] != "%:z":
        raise _PluginBindingError("params.format requires the UTC offset at the end")
    syntax = source.str.contains(pattern)
    text = source
    if with_offset:
        syntax &= ~source.str.ends_with("-00:00")
        text = source.str.replace(r"Z\z", "+00:00")
    dtype = pl.Datetime("us", "UTC" if with_offset else None)
    parsed = pl.when(syntax).then(text).str.strptime(dtype, params.format, strict=False)
    supported = _supported_datetime(parsed.to_physical(), dtype)
    # A local year zero must not become year one after applying its offset.
    year_syntax = "".join(
        tokens.get(part, re.escape(part.replace("%%", "%"))) for part in parts[: parts.index("%Y")]
    )
    year_zero = source.str.contains(r"\A" + year_syntax + "0000")
    value = pl.when(supported & ~year_zero).then(parsed)
    return _checked(
        source,
        value,
        source.is_not_null() & value.is_null(),
        _IssueCode.DATETIME_INVALID,
        "Expected a datetime matching the configured format",
    )


def _format_date(inputs: Mapping[str, pl.Expr], params: _FormatParams) -> ExpressionResult:
    source = inputs[_VALUE]
    _format_tokens(params.format, _DATE_TOKENS)
    safe = pl.when(_supported_date(source)).then(source)
    return _checked(
        source,
        safe.dt.to_string(params.format),
        source.is_not_null() & safe.is_null(),
        _IssueCode.DATE_OUT_OF_RANGE,
        "Date is outside the supported years 0001 through 9999",
    )


def _add_date(inputs: Mapping[str, pl.Expr], params: _AddParams) -> ExpressionResult:
    source = inputs[_VALUE]
    safe = pl.when(_supported_date(source)).then(source)
    shifted = safe.dt.offset_by(f"{params.months}mo") if params.months else safe
    days = shifted.to_physical() + params.days
    value = pl.when(days.is_between(_FIRST_DAY, _LAST_DAY)).then(days.cast(pl.Date))
    return _checked(
        source,
        value,
        source.is_not_null() & value.is_null(),
        _IssueCode.DATE_OUT_OF_RANGE,
        "Date arithmetic exceeds the supported years 0001 through 9999",
    )


def _diff_date(inputs: Mapping[str, pl.Expr], params: _NoParams) -> ExpressionResult:
    return ExpressionResult(
        inputs["end"].to_physical().cast(pl.Int64) - inputs["start"].to_physical().cast(pl.Int64)
    )


def _extract_date(inputs: Mapping[str, pl.Expr], params: _ExtractParams) -> ExpressionResult:
    source = inputs[_VALUE]
    safe = pl.when(_supported_date(source)).then(source)
    return _checked(
        source,
        _DATE_EXTRACTORS[params.part](safe).cast(pl.Int32),
        source.is_not_null() & safe.is_null(),
        _IssueCode.DATE_OUT_OF_RANGE,
        "Date is outside the supported years 0001 through 9999",
    )


def _supported_date_issue(source: pl.Expr, invalid: pl.Expr) -> IssueRule:
    return IssueRule(
        invalid.fill_null(False),
        _IssueCode.DATE_OUT_OF_RANGE,
        "Date or fiscal year is outside years 0001 through 9999",
        source.meta.output_name(),
    )


def _business_days(inputs: Mapping[str, pl.Expr], params: _BusinessDaysParams) -> ExpressionResult:
    start, end = inputs["start"], inputs["end"]
    present = start.is_not_null() & end.is_not_null()
    start_ok, end_ok = _supported_date(start), _supported_date(end)
    valid = present & start_ok & end_ok
    reverse = start > end
    lower = pl.when(valid).then(pl.when(reverse).then(end).otherwise(start))
    upper = pl.when(valid).then(pl.when(reverse).then(start).otherwise(end))
    weekend = frozenset(params.weekend)
    count = pl.business_day_count(
        lower,
        upper,
        week_mask=tuple(day not in weekend for day in range(1, _WEEK_DAYS + 1)),
        holidays=sorted(params.holidays),
    ).cast(pl.Int64)
    sign = pl.when(reverse).then(-1).otherwise(1)
    return ExpressionResult(
        count * sign,
        (
            _supported_date_issue(start, present & ~start_ok),
            _supported_date_issue(end, present & ~end_ok),
        ),
    )


def _fiscal_period(inputs: Mapping[str, pl.Expr], params: _FiscalPeriodParams) -> ExpressionResult:
    source = inputs[_VALUE]
    safe = pl.when(_supported_date(source)).then(source)
    month = safe.dt.month()
    period = (month - params.start_month + 12) % 12 + 1
    label_at_end = params.year_label is _YearLabel.END and params.start_month != 1
    fiscal_year = safe.dt.year() - (month < params.start_month).cast(pl.Int32) + int(label_at_end)
    valid = fiscal_year.is_between(date.min.year, date.max.year).fill_null(False)
    value = pl.when(valid).then(
        pl.struct(
            fiscal_year.alias("fiscal_year"),
            ((period - 1) // 3 + 1).cast(pl.Int8).alias("quarter"),
            period.cast(pl.Int8).alias("period"),
        )
    )
    return ExpressionResult(value, (_supported_date_issue(source, source.is_not_null() & ~valid),))


class _IssueCode(StrEnum):
    DATE_INVALID = "DATE_INVALID"
    DATE_OUT_OF_RANGE = "DATE_OUT_OF_RANGE"
    DATETIME_INVALID = "DATETIME_INVALID"


PLUGINS = (
    ExpressionPlugin(
        _manifest("core.date.parse", _FormatParams, input_dtypes=_STRING_INPUT, emits_issues=True),
        _parse_date,
    ),
    ExpressionPlugin(
        _manifest("core.date.format", _FormatParams, input_dtypes=_DATE_INPUT, emits_issues=True),
        _format_date,
    ),
    ExpressionPlugin(
        _manifest("core.date.add", _AddParams, input_dtypes=_DATE_INPUT, emits_issues=True),
        _add_date,
    ),
    ExpressionPlugin(
        _manifest(
            "core.date.diff",
            _NoParams,
            input_roles=("start", "end"),
            input_dtypes=_DATE_PAIR,
        ),
        _diff_date,
    ),
    ExpressionPlugin(
        _manifest("core.date.extract", _ExtractParams, input_dtypes=_DATE_INPUT, emits_issues=True),
        _extract_date,
    ),
    ExpressionPlugin(
        _manifest(
            "core.date.business_days",
            _BusinessDaysParams,
            input_roles=("start", "end"),
            input_dtypes=_DATE_PAIR,
            emits_issues=True,
        ),
        _business_days,
    ),
    ExpressionPlugin(
        _manifest(
            "core.date.fiscal_period",
            _FiscalPeriodParams,
            input_dtypes=_DATE_INPUT,
            emits_issues=True,
        ),
        _fiscal_period,
    ),
    ExpressionPlugin(
        _manifest(
            "core.datetime.parse", _FormatParams, input_dtypes=_STRING_INPUT, emits_issues=True
        ),
        _parse_datetime,
    ),
)

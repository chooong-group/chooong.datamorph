"""Explicit Gregorian formats, date arithmetic and IANA time zones."""

import re
from collections.abc import Callable, Mapping
from datetime import date
from enum import StrEnum
from typing import Annotated, Final

import polars as pl
from polars.exceptions import PolarsError
from pydantic import Field

from chooong.datamorph._core import _STRING_INPUT, _VALUE, _checked, _manifest, _NoParams, _Params
from chooong.datamorph._schema import _FIRST_SECOND, _LAST_SECOND, _TICKS_PER_SECOND, _string
from chooong.datamorph.plugins import (
    ExpressionPlugin,
    ExpressionResult,
    InputDType,
    IssueRule,
    _PluginBindingError,
    _SchemaExpressionPlugin,
)

_DATE_INPUT = (InputDType(_VALUE, pl.Date()),)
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
_TIMEZONE_NAME = r"\A[A-Za-z][A-Za-z0-9_+/-]*\z"


class _FormatParams(_Params):
    format: Annotated[str, Field(min_length=1, max_length=128)]


class _AddParams(_Params):
    months: Annotated[int, Field(ge=-120_000, le=120_000)] = 0
    days: Annotated[int, Field(ge=-3_652_059, le=3_652_059)] = 0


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


class _Ambiguous(StrEnum):
    ERROR = "error"
    NULL = "null"
    EARLIEST = "earliest"
    LATEST = "latest"


class _Nonexistent(StrEnum):
    ERROR = "error"
    NULL = "null"


class _ZoneParams(_Params):
    timezone: Annotated[str, Field(pattern=_TIMEZONE_NAME)]


class _LocalizeParams(_ZoneParams):
    ambiguous: Annotated[_Ambiguous, Field(strict=False)]
    nonexistent: Annotated[_Nonexistent, Field(strict=False)]


class _IssueCode(StrEnum):
    DATE_INVALID = "DATE_INVALID"
    DATE_OUT_OF_RANGE = "DATE_OUT_OF_RANGE"
    DATETIME_INVALID = "DATETIME_INVALID"
    DATETIME_OUT_OF_RANGE = "DATETIME_OUT_OF_RANGE"
    LOCAL_TIME_INVALID = "LOCAL_TIME_INVALID"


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


def _datetime_dtype(source: pl.Expr, schema: pl.Schema, *, aware: bool) -> pl.Datetime:
    dtype = schema[source.meta.output_name()]
    if not isinstance(dtype, pl.Datetime) or (dtype.time_zone is not None) != aware:
        expected = "timezone-aware" if aware else "timezone-naive"
        raise _PluginBindingError(f"input requires {expected} Datetime")
    return dtype


def _timezone(params: _ZoneParams) -> str:
    try:
        dtype = pl.Series(dtype=pl.Datetime("us", params.timezone)).dtype
    except PolarsError as exc:
        raise _PluginBindingError("params.timezone is not a known IANA time zone") from exc
    if not isinstance(dtype, pl.Datetime) or dtype.time_zone is None:
        raise _PluginBindingError("params.timezone is not a known IANA time zone")
    return dtype.time_zone


def _supported_datetime(ticks: pl.Expr, dtype: pl.Datetime) -> pl.Expr:
    ticks_per_second = _TICKS_PER_SECOND[dtype.time_unit]
    lower = max(-(2**63), _FIRST_SECOND * ticks_per_second)
    upper = min(2**63 - 1, (_LAST_SECOND + 1) * ticks_per_second - 1)
    return ticks.is_between(lower, upper)


def _localized_value(local: pl.Expr, zone: str, params: _LocalizeParams) -> pl.Expr:
    earliest = local.dt.replace_time_zone(zone, ambiguous="earliest", non_existent="null")
    if params.ambiguous is _Ambiguous.EARLIEST:
        return earliest
    if params.ambiguous is _Ambiguous.LATEST:
        return local.dt.replace_time_zone(zone, ambiguous="latest", non_existent="null")
    return local.dt.replace_time_zone(zone, ambiguous="null", non_existent="null")


def _localize(
    inputs: Mapping[str, pl.Expr], params: _LocalizeParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[_VALUE]
    dtype = _datetime_dtype(source, schema, aware=False)
    zone = _timezone(params)
    ticks = source.to_physical()
    supported = _supported_datetime(ticks, dtype)
    # Work in microseconds for nanosecond input so UTC offset arithmetic
    # cannot overflow before the result has been checked.
    if dtype.time_unit == "ns":
        local = pl.when(supported).then(ticks // 1_000).cast(pl.Datetime("us"))
    else:
        local = pl.when(supported).then(source)
    localized = _localized_value(local, zone, params)
    invalid = _invalid_local_time(local, localized, zone, params)
    shifted = localized.to_physical()
    if dtype.time_unit == "ns":
        shifted = shifted.cast(pl.Int128) * 1_000 + ticks % 1_000
    fits = _supported_datetime(shifted, dtype)
    value = (
        pl.when(fits)
        .then(shifted.cast(pl.Int64, strict=False))
        .cast(pl.Datetime(dtype.time_unit, zone))
    )
    out_of_range = (source.is_not_null() & ~supported) | (shifted.is_not_null() & ~fits)
    field = source.meta.output_name()
    return ExpressionResult(
        value,
        (
            IssueRule(
                invalid,
                _IssueCode.LOCAL_TIME_INVALID,
                "Local time is ambiguous or nonexistent under the configured policy",
                field,
                source,
            ),
            IssueRule(
                out_of_range,
                _IssueCode.DATETIME_OUT_OF_RANGE,
                "Localized instant is outside the supported datetime range",
                field,
                source,
            ),
        ),
    )


def _invalid_local_time(
    local: pl.Expr, localized: pl.Expr, zone: str, params: _LocalizeParams
) -> pl.Expr:
    missing = local.is_not_null() & localized.is_null()
    reject_ambiguous = params.ambiguous is _Ambiguous.ERROR
    reject_nonexistent = params.nonexistent is _Nonexistent.ERROR
    if reject_ambiguous and reject_nonexistent:
        return missing
    if reject_nonexistent and params.ambiguous in (_Ambiguous.EARLIEST, _Ambiguous.LATEST):
        return missing
    if reject_ambiguous or reject_nonexistent:
        exists = local.dt.replace_time_zone(
            zone, ambiguous="earliest", non_existent="null"
        ).is_not_null()
        return missing & (exists if reject_ambiguous else ~exists)
    return pl.lit(False)


def _convert(
    inputs: Mapping[str, pl.Expr], params: _ZoneParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[_VALUE]
    _datetime_dtype(source, schema, aware=True)
    return ExpressionResult(source.dt.convert_time_zone(_timezone(params)))


_TEMPORAL_PLUGINS = (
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
            input_dtypes=(InputDType("start", pl.Date()), InputDType("end", pl.Date())),
        ),
        _diff_date,
    ),
    ExpressionPlugin(
        _manifest("core.date.extract", _ExtractParams, input_dtypes=_DATE_INPUT, emits_issues=True),
        _extract_date,
    ),
    ExpressionPlugin(
        _manifest(
            "core.datetime.parse", _FormatParams, input_dtypes=_STRING_INPUT, emits_issues=True
        ),
        _parse_datetime,
    ),
    _SchemaExpressionPlugin(
        _manifest("core.timezone.localize", _LocalizeParams, emits_issues=True), _localize
    ),
    _SchemaExpressionPlugin(_manifest("core.timezone.convert", _ZoneParams), _convert),
)

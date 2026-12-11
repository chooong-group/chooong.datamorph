"""IANA time-zone localization and instant conversion."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated

import polars as pl
from polars.exceptions import PolarsError
from pydantic import Field

from chooong.datamorph.core.plugin_api import (
    ExpressionResult,
    IssueRule,
    _PluginBindingError,
    _SchemaExpressionPlugin,
)
from chooong.datamorph.core.schema import (
    _FIRST_SECOND,
    _LAST_SECOND,
    _TICKS_PER_SECOND,
)
from chooong.datamorph.plugins.common import (
    _VALUE,
    _manifest,
    _Params,
)

_TIMEZONE_NAME = r"\A[A-Za-z][A-Za-z0-9_+/-]*\z"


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


class _IssueCode(StrEnum):
    DATETIME_OUT_OF_RANGE = "DATETIME_OUT_OF_RANGE"
    LOCAL_TIME_INVALID = "LOCAL_TIME_INVALID"


PLUGINS = (
    _SchemaExpressionPlugin(
        _manifest("core.timezone.localize", _LocalizeParams, emits_issues=True), _localize
    ),
    _SchemaExpressionPlugin(_manifest("core.timezone.convert", _ZoneParams), _convert),
)

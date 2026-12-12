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
    PluginBindingError,
    SchemaExpressionPlugin,
)
from chooong.datamorph.core.schema import (
    FIRST_SECOND,
    LAST_SECOND,
    TICKS_PER_SECOND,
)
from chooong.datamorph.plugins.common import (
    VALUE,
    Params,
    expression_manifest,
)

TIMEZONE_NAME = r"\A[A-Za-z][A-Za-z0-9_+/-]*\z"


class Ambiguous(StrEnum):
    ERROR = "error"
    NULL = "null"
    EARLIEST = "earliest"
    LATEST = "latest"


class Nonexistent(StrEnum):
    ERROR = "error"
    NULL = "null"


class ZoneParams(Params):
    timezone: Annotated[str, Field(pattern=TIMEZONE_NAME)]


class LocalizeParams(ZoneParams):
    ambiguous: Annotated[Ambiguous, Field(strict=False)]
    nonexistent: Annotated[Nonexistent, Field(strict=False)]


def datetime_dtype(source: pl.Expr, schema: pl.Schema, *, aware: bool) -> pl.Datetime:
    dtype = schema[source.meta.output_name()]
    if not isinstance(dtype, pl.Datetime) or (dtype.time_zone is not None) != aware:
        expected = "timezone-aware" if aware else "timezone-naive"
        raise PluginBindingError(f"input requires {expected} Datetime")
    return dtype


def timezone(params: ZoneParams) -> str:
    try:
        dtype = pl.Series(dtype=pl.Datetime("us", params.timezone)).dtype
    except PolarsError as exc:
        raise PluginBindingError("params.timezone is not a known IANA time zone") from exc
    if not isinstance(dtype, pl.Datetime) or dtype.time_zone is None:
        raise PluginBindingError("params.timezone is not a known IANA time zone")
    return dtype.time_zone


def supported_datetime(ticks: pl.Expr, dtype: pl.Datetime) -> pl.Expr:
    ticks_per_second = TICKS_PER_SECOND[dtype.time_unit]
    lower = max(-(2**63), FIRST_SECOND * ticks_per_second)
    upper = min(2**63 - 1, (LAST_SECOND + 1) * ticks_per_second - 1)
    return ticks.is_between(lower, upper)


def localized_value(local: pl.Expr, zone: str, params: LocalizeParams) -> pl.Expr:
    earliest = local.dt.replace_time_zone(zone, ambiguous="earliest", non_existent="null")
    if params.ambiguous is Ambiguous.EARLIEST:
        return earliest
    if params.ambiguous is Ambiguous.LATEST:
        return local.dt.replace_time_zone(zone, ambiguous="latest", non_existent="null")
    return local.dt.replace_time_zone(zone, ambiguous="null", non_existent="null")


def localize(
    inputs: Mapping[str, pl.Expr], params: LocalizeParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[VALUE]
    dtype = datetime_dtype(source, schema, aware=False)
    zone = timezone(params)
    ticks = source.to_physical()
    supported = supported_datetime(ticks, dtype)
    # Work in microseconds for nanosecond input so UTC offset arithmetic
    # cannot overflow before the result has been checked.
    if dtype.time_unit == "ns":
        local = pl.when(supported).then(ticks // 1_000).cast(pl.Datetime("us"))
    else:
        local = pl.when(supported).then(source)
    localized = localized_value(local, zone, params)
    invalid = invalid_local_time(local, localized, zone, params)
    shifted = localized.to_physical()
    if dtype.time_unit == "ns":
        shifted = shifted.cast(pl.Int128) * 1_000 + ticks % 1_000
    fits = supported_datetime(shifted, dtype)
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
                IssueCode.LOCAL_TIME_INVALID,
                "Local time is ambiguous or nonexistent under the configured policy",
                field,
                source,
            ),
            IssueRule(
                out_of_range,
                IssueCode.DATETIME_OUT_OF_RANGE,
                "Localized instant is outside the supported datetime range",
                field,
                source,
            ),
        ),
    )


def invalid_local_time(
    local: pl.Expr, localized: pl.Expr, zone: str, params: LocalizeParams
) -> pl.Expr:
    missing = local.is_not_null() & localized.is_null()
    reject_ambiguous = params.ambiguous is Ambiguous.ERROR
    reject_nonexistent = params.nonexistent is Nonexistent.ERROR
    if reject_ambiguous and reject_nonexistent:
        return missing
    if reject_nonexistent and params.ambiguous in (Ambiguous.EARLIEST, Ambiguous.LATEST):
        return missing
    if reject_ambiguous or reject_nonexistent:
        exists = local.dt.replace_time_zone(
            zone, ambiguous="earliest", non_existent="null"
        ).is_not_null()
        return missing & (exists if reject_ambiguous else ~exists)
    return pl.lit(False)


def convert(
    inputs: Mapping[str, pl.Expr], params: ZoneParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[VALUE]
    datetime_dtype(source, schema, aware=True)
    return ExpressionResult(source.dt.convert_time_zone(timezone(params)))


class IssueCode(StrEnum):
    DATETIME_OUT_OF_RANGE = "DATETIME_OUT_OF_RANGE"
    LOCAL_TIME_INVALID = "LOCAL_TIME_INVALID"


PLUGINS = (
    SchemaExpressionPlugin(
        expression_manifest("core.timezone.localize", LocalizeParams, emits_issues=True), localize
    ),
    SchemaExpressionPlugin(expression_manifest("core.timezone.convert", ZoneParams), convert),
)

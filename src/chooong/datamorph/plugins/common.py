"""Common contracts for bundled Polars operations."""

import re
from datetime import date
from typing import Annotated, Final

import polars as pl
from polars.exceptions import PolarsError
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field

from chooong.datamorph.core.plugin_api import (
    PLUGIN_API_VERSION,
    ExpressionResult,
    InputDType,
    IssueRule,
    PluginBackend,
    PluginKind,
    PluginManifest,
    _Identifier,
    _PluginBindingError,
)
from chooong.datamorph.core.schema import _string

_VALUE: Final = "value"
_STRING_INPUT = (InputDType(_VALUE, pl.String()),)
_ISO_DATE_PATTERN = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")


def _iso_date(value: object) -> date:
    if isinstance(value, str) and _ISO_DATE_PATTERN.fullmatch(value):
        try:
            return date.fromisoformat(value)
        except ValueError:
            pass
    raise ValueError("expected a Gregorian date in YYYY-MM-DD format")


type _IsoDate = Annotated[date, BeforeValidator(_iso_date)]


class _Params(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True, hide_input_in_errors=True)


class _NoParams(_Params):
    pass


class _ColumnsParams(_Params):
    columns: Annotated[list[_Identifier], Field(min_length=1)]


class _PatternParams(_Params):
    pattern: Annotated[str, Field(min_length=1)]


def _manifest[Params: _Params](
    name: str,
    params: type[Params],
    *,
    kind: PluginKind = PluginKind.EXPRESSION,
    input_roles: tuple[str, ...] = (_VALUE,),
    input_dtypes: tuple[InputDType, ...] = (),
    emits_issues: bool = False,
) -> PluginManifest[Params]:
    return PluginManifest(
        name=name,
        api_version=PLUGIN_API_VERSION,
        kind=kind,
        backend=PluginBackend.POLARS,
        params_model=params,
        input_roles=input_roles,
        streamable=True,
        deterministic=True,
        row_preserving=True,
        emits_issues=emits_issues,
        input_dtypes=input_dtypes,
    )


def _checked(
    source: pl.Expr, value: pl.Expr, invalid: pl.Expr, code: str, message: str
) -> ExpressionResult:
    return ExpressionResult(
        value, (IssueRule(invalid, code, message, source.meta.output_name(), source),)
    )


def _check_pattern(pattern: str) -> None:
    try:
        # Validate with the same regex engine used on records.
        pl.select(pl.lit("").str.contains(_string(pattern)))
    except (ValueError, PolarsError) as exc:
        raise _PluginBindingError("params.pattern is not a valid Polars regex") from exc

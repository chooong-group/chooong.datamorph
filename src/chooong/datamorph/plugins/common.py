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
    Identifier,
    InputDType,
    IssueRule,
    PluginBackend,
    PluginBindingError,
    PluginKind,
    PluginManifest,
)
from chooong.datamorph.core.schema import string
from chooong.datamorph.rust import INVALID_REGEX_MESSAGE

VALUE: Final = "value"
STRING_INPUT = (InputDType(VALUE, pl.String()),)
ISO_DATE_PATTERN = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")


def iso_date(value: object) -> date:
    if isinstance(value, str) and ISO_DATE_PATTERN.fullmatch(value):
        try:
            return date.fromisoformat(value)
        except ValueError:
            pass
    raise ValueError("expected a Gregorian date in YYYY-MM-DD format")


type IsoDate = Annotated[date, BeforeValidator(iso_date)]


class Params(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True, hide_input_in_errors=True)


class NoParams(Params):
    pass


class ColumnsParams(Params):
    columns: Annotated[list[Identifier], Field(min_length=1)]


class PatternParams(Params):
    pattern: Annotated[str, Field(min_length=1)]


def expression_manifest[Model: Params](
    name: str,
    params: type[Model],
    *,
    kind: PluginKind = PluginKind.EXPRESSION,
    input_roles: tuple[str, ...] = (VALUE,),
    input_dtypes: tuple[InputDType, ...] = (),
    emits_issues: bool = False,
) -> PluginManifest[Model]:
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


def checked(
    source: pl.Expr, value: pl.Expr, invalid: pl.Expr, code: str, message: str
) -> ExpressionResult:
    return ExpressionResult(
        value, (IssueRule(invalid, code, message, source.meta.output_name(), source),)
    )


def check_pattern(pattern: str) -> None:
    try:
        # Validate with the same regex engine used on records.
        pl.select(pl.lit("").str.contains(string(pattern)))
    except (ValueError, PolarsError) as exc:
        raise PluginBindingError(INVALID_REGEX_MESSAGE) from exc

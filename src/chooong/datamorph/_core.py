"""Common contracts for bundled Polars operations."""

from typing import Final

import polars as pl
from polars.exceptions import PolarsError
from pydantic import BaseModel, ConfigDict

from chooong.datamorph._schema import _string
from chooong.datamorph.plugins import (
    PLUGIN_API_VERSION,
    ExpressionResult,
    InputDType,
    IssueRule,
    PluginBackend,
    PluginKind,
    PluginManifest,
    _PluginBindingError,
)

_VALUE: Final = "value"
_STRING_INPUT = (InputDType(_VALUE, pl.String()),)


class _Params(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True, hide_input_in_errors=True)


class _NoParams(_Params):
    pass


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

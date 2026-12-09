"""Built-in Polars expression plugins."""

from collections.abc import Callable, Mapping
from enum import StrEnum
from typing import Annotated, Final

import polars as pl
from pydantic import BaseModel, ConfigDict, Field

from chooong.datamorph.plugins import (
    PLUGIN_API_VERSION,
    ExpressionPlugin,
    ExpressionResult,
    InputDType,
    IssueRule,
    PluginBackend,
    PluginKind,
    PluginManifest,
    PluginRegistry,
)

_VALUE: Final = "value"


class _Params(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True, hide_input_in_errors=True)


class _StripParams(_Params):
    pass


class _CastDType(StrEnum):
    INT64 = "Int64"


class _CastParams(_Params):
    dtype: Annotated[_CastDType, Field(strict=False)]
    strict: bool = True


_CAST_DTYPES: Final[Mapping[_CastDType, pl.DataType]] = {
    _CastDType.INT64: pl.Int64(),
}


def _strip(inputs: Mapping[str, pl.Expr], params: _StripParams) -> ExpressionResult:
    return ExpressionResult(inputs[_VALUE].str.strip_chars())


def _cast(inputs: Mapping[str, pl.Expr], params: _CastParams) -> ExpressionResult:
    source = inputs[_VALUE]
    value = source.cast(_CAST_DTYPES[params.dtype], strict=False)
    if not params.strict:
        return ExpressionResult(value)
    return ExpressionResult(
        value,
        (
            IssueRule(
                invalid=source.is_not_null() & value.is_null(),
                code="CAST_INVALID",
                message=f"Non-null value cannot be cast to {params.dtype}",
                field=source.meta.output_name(),
            ),
        ),
    )


def _string_expression[Params: _Params](
    name: str,
    params: type[Params],
    build: Callable[[Mapping[str, pl.Expr], Params], ExpressionResult],
    *,
    emits_issues: bool = False,
) -> ExpressionPlugin[Params]:
    return ExpressionPlugin(
        manifest=PluginManifest(
            name=name,
            api_version=PLUGIN_API_VERSION,
            kind=PluginKind.EXPRESSION,
            backend=PluginBackend.POLARS,
            params_model=params,
            input_roles=(_VALUE,),
            streamable=True,
            deterministic=True,
            row_preserving=True,
            emits_issues=emits_issues,
            input_dtypes=(InputDType(_VALUE, pl.String()),),
        ),
        build=build,
    )


BUILTIN_REGISTRY: Final = PluginRegistry(
    (
        _string_expression("core.text.strip", _StripParams, _strip),
        _string_expression("core.cast", _CastParams, _cast, emits_issues=True),
    )
)

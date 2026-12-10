"""Explicit casts between supported column types."""

from collections.abc import Mapping
from enum import StrEnum
from typing import Annotated, Final

import polars as pl
from pydantic import Field

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    IssueRule,
)
from chooong.datamorph.plugins.common import (
    _STRING_INPUT,
    _VALUE,
    _manifest,
    _Params,
)


class _CastDType(StrEnum):
    INT64 = "Int64"


class _CastParams(_Params):
    dtype: Annotated[_CastDType, Field(strict=False)]
    strict: bool = True


_CAST_DTYPES: Final[Mapping[_CastDType, pl.DataType]] = {
    _CastDType.INT64: pl.Int64(),
}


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
                raw_value=source,
            ),
        ),
    )


PLUGINS = (
    ExpressionPlugin(
        _manifest("core.cast", _CastParams, input_dtypes=_STRING_INPUT, emits_issues=True), _cast
    ),
)

"""Built-in Polars transformation, projection and validation plugins."""

from collections.abc import Mapping
from enum import StrEnum
from types import MappingProxyType
from typing import Annotated, Final, Self

import polars as pl
import polars.selectors as cs
from pydantic import BaseModel, ConfigDict, Field, FiniteFloat, model_validator

from chooong.datamorph._columns import _ColumnPlugin, _Rename, _Select
from chooong.datamorph._literals import _DType, _number, _replacement
from chooong.datamorph._schema import _string
from chooong.datamorph.plugins import (
    PLUGIN_API_VERSION,
    ExpressionPlugin,
    ExpressionResult,
    InputDType,
    IssueRule,
    PluginBackend,
    PluginKind,
    PluginManifest,
    _Identifier,
    _PluginBindingError,
    _SchemaExpressionPlugin,
)

_VALUE: Final = "value"


class _Params(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True, hide_input_in_errors=True)


class _NoParams(_Params):
    pass


class _CastDType(StrEnum):
    INT64 = "Int64"


class _CastParams(_Params):
    dtype: Annotated[_CastDType, Field(strict=False)]
    strict: bool = True


_CAST_DTYPES: Final[Mapping[_CastDType, pl.DataType]] = {
    _CastDType.INT64: pl.Int64(),
}


class _ColumnsParams(_Params):
    columns: Annotated[list[_Identifier], Field(min_length=1)]


class _ConcatParams(_ColumnsParams):
    separator: str = ""


class _FillParams(_Params):
    value: str | bool | int | FiniteFloat


class _RenameParams(_Params):
    mapping: Annotated[dict[_Identifier, _Identifier], Field(min_length=1)]


class _RangeParams(_Params):
    minimum: int | FiniteFloat | str | None = None
    maximum: int | FiniteFloat | str | None = None

    @model_validator(mode="after")
    def _has_bound(self) -> Self:
        if self.minimum is None and self.maximum is None:
            raise ValueError("specify at least one of minimum and maximum")
        return self


class _IssueCode(StrEnum):
    REQUIRED_VALUE_MISSING = "REQUIRED_VALUE_MISSING"
    VALUE_OUT_OF_RANGE = "VALUE_OUT_OF_RANGE"


def _strip(inputs: Mapping[str, pl.Expr], params: _NoParams) -> ExpressionResult:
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
                raw_value=source,
            ),
        ),
    )


def _upper(inputs: Mapping[str, pl.Expr], params: _NoParams) -> ExpressionResult:
    return ExpressionResult(inputs[_VALUE].str.to_uppercase())


def _concat(
    inputs: Mapping[str, pl.Expr], params: _ConcatParams, schema: pl.Schema
) -> ExpressionResult:
    for name in params.columns:
        if name not in schema:
            raise _PluginBindingError(f"params.columns: missing input column {name!r}")
        if schema[name] != pl.String:
            raise _PluginBindingError(f"input column {name!r} requires String, got {schema[name]}")
    try:
        separator = _string(params.separator)
    except ValueError as exc:
        raise _PluginBindingError(f"params.separator: {exc}") from exc
    values = [cs.by_name(name).as_expr() for name in params.columns]
    return ExpressionResult(pl.concat_str(values, separator=separator))


def _fill_null(
    inputs: Mapping[str, pl.Expr], params: _FillParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[_VALUE]
    name = source.meta.output_name()
    dtype = schema[name]
    try:
        replacement = _replacement(params.value, dtype)
    except ValueError as exc:
        raise _PluginBindingError(f"params.value for column {name!r} ({dtype}): {exc}") from exc
    return ExpressionResult(source.fill_null(pl.lit(replacement, dtype=dtype)))


def _validation(
    source: pl.Expr, invalid: pl.Expr, code: _IssueCode, message: str
) -> ExpressionResult:
    return ExpressionResult(
        source, (IssueRule(invalid, code, message, source.meta.output_name(), source),)
    )


def _required(inputs: Mapping[str, pl.Expr], params: _NoParams) -> ExpressionResult:
    source = inputs[_VALUE]
    return _validation(
        source, source.is_null(), _IssueCode.REQUIRED_VALUE_MISSING, "Required value is null"
    )


def _range_mask(source: pl.Expr, dtype: _DType, params: _RangeParams) -> pl.Expr:
    lower = _number(params.minimum, dtype) if params.minimum is not None else None
    upper = _number(params.maximum, dtype) if params.maximum is not None else None
    if lower is not None and upper is not None and lower > upper:
        raise ValueError("minimum must be less than or equal to maximum")
    masks = []
    if lower is not None:
        masks.append(source < pl.lit(lower, dtype=dtype))
    if upper is not None:
        masks.append(source > pl.lit(upper, dtype=dtype))
    if dtype.is_float():
        masks.append(source.is_nan())
    return pl.any_horizontal(masks).fill_null(False)


def _range(
    inputs: Mapping[str, pl.Expr], params: _RangeParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[_VALUE]
    name = source.meta.output_name()
    dtype = schema[name]
    try:
        invalid = _range_mask(source, dtype, params)
    except ValueError as exc:
        raise _PluginBindingError(f"params for column {name!r} ({dtype}): {exc}") from exc
    return _validation(
        source, invalid, _IssueCode.VALUE_OUT_OF_RANGE, "Value is outside the inclusive range"
    )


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


_STRING_INPUT = (InputDType(_VALUE, pl.String()),)


def _select(params: _ColumnsParams) -> _Select:
    return _Select(tuple(params.columns))


def _rename(params: _RenameParams) -> _Rename:
    return _Rename(MappingProxyType(params.mapping))


CORE_PLUGINS: Final = (
    ExpressionPlugin(_manifest("core.text.strip", _NoParams, input_dtypes=_STRING_INPUT), _strip),
    ExpressionPlugin(
        _manifest("core.cast", _CastParams, input_dtypes=_STRING_INPUT, emits_issues=True), _cast
    ),
    ExpressionPlugin(_manifest("core.text.upper", _NoParams, input_dtypes=_STRING_INPUT), _upper),
    _SchemaExpressionPlugin(_manifest("core.text.concat", _ConcatParams, input_roles=()), _concat),
    _SchemaExpressionPlugin(_manifest("core.fill_null", _FillParams), _fill_null),
    _ColumnPlugin(
        _manifest("core.columns.select", _ColumnsParams, kind=PluginKind.PIPELINE, input_roles=()),
        _select,
    ),
    _ColumnPlugin(
        _manifest("core.columns.rename", _RenameParams, kind=PluginKind.PIPELINE, input_roles=()),
        _rename,
    ),
    ExpressionPlugin(_manifest("core.validate.required", _NoParams, emits_issues=True), _required),
    _SchemaExpressionPlugin(
        _manifest("core.validate.range", _RangeParams, emits_issues=True), _range
    ),
)

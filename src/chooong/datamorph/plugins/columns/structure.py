"""String splitting and literal struct field extraction."""

from collections.abc import Mapping
from typing import Annotated, Self

import polars as pl
from pydantic import Field, model_validator

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    _Identifier,
    _PluginBindingError,
    _SchemaExpressionPlugin,
)
from chooong.datamorph.core.schema import _string
from chooong.datamorph.plugins.common import (
    _STRING_INPUT,
    _VALUE,
    _manifest,
    _Params,
)


class _SplitParams(_Params):
    separator: Annotated[str, Field(min_length=1)]
    fields: Annotated[list[_Identifier], Field(min_length=2, max_length=256)]

    @model_validator(mode="after")
    def _unique_fields(self) -> Self:
        if len(set(self.fields)) != len(self.fields):
            raise ValueError("fields must be unique")
        return self


class _FieldParams(_Params):
    field: _Identifier


def _split(inputs: Mapping[str, pl.Expr], params: _SplitParams) -> ExpressionResult:
    source = inputs[_VALUE]
    result = source.str.splitn(_string(params.separator), len(params.fields))
    return ExpressionResult(
        pl.when(source.is_not_null()).then(result.struct.rename_fields(params.fields))
    )


def _struct_field(
    inputs: Mapping[str, pl.Expr], params: _FieldParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[_VALUE]
    dtype = schema[source.meta.output_name()]
    if not isinstance(dtype, pl.Struct) or params.field not in dtype.to_schema():
        raise _PluginBindingError(f"input must be a Struct with field {params.field!r}")
    if params.field == "*" or (params.field.startswith("^") and params.field.endswith("$")):
        # Polars expands wildcard fields even after resolving an index.
        names = {field.name: f"field_{index}" for index, field in enumerate(dtype.fields)}
        return ExpressionResult(
            source.struct.rename_fields(list(names.values())).struct.field(names[params.field])
        )
    return ExpressionResult(source.struct.field(params.field))


PLUGINS = (
    ExpressionPlugin(
        _manifest("core.columns.split", _SplitParams, input_dtypes=_STRING_INPUT), _split
    ),
    _SchemaExpressionPlugin(_manifest("core.struct.field", _FieldParams), _struct_field),
)

"""String splitting and literal struct field extraction."""

from collections.abc import Mapping
from typing import Annotated, Self

import polars as pl
from pydantic import Field, model_validator

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    Identifier,
    PluginBindingError,
    SchemaExpressionPlugin,
)
from chooong.datamorph.core.schema import string
from chooong.datamorph.plugins.common import (
    STRING_INPUT,
    VALUE,
    Params,
    expression_manifest,
)
from chooong.datamorph.rust import STRUCT_FIELD_ID, bind_struct_field


class SplitParams(Params):
    separator: Annotated[str, Field(min_length=1)]
    fields: Annotated[list[Identifier], Field(min_length=2, max_length=256)]

    @model_validator(mode="after")
    def unique_fields(self) -> Self:
        if len(set(self.fields)) != len(self.fields):
            raise ValueError("fields must be unique")
        return self


class FieldParams(Params):
    field: Identifier


def split(inputs: Mapping[str, pl.Expr], params: SplitParams) -> ExpressionResult:
    source = inputs[VALUE]
    result = source.str.splitn(string(params.separator), len(params.fields))
    return ExpressionResult(
        pl.when(source.is_not_null()).then(result.struct.rename_fields(params.fields))
    )


def struct_field(
    inputs: Mapping[str, pl.Expr], params: FieldParams, schema: pl.Schema
) -> ExpressionResult:
    source = inputs[VALUE]
    dtype = schema[source.meta.output_name()]
    fields = [field.name for field in dtype.fields] if isinstance(dtype, pl.Struct) else []
    index = bind_struct_field(fields, params.field)
    if index is None:
        raise PluginBindingError(f"input must be a Struct with field {params.field!r}")
    if params.field == "*" or (params.field.startswith("^") and params.field.endswith("$")):
        # Polars expands wildcard fields even after resolving an index.
        names = [f"field_{position}" for position in range(len(fields))]
        return ExpressionResult(source.struct.rename_fields(names).struct.field(names[index]))
    return ExpressionResult(source.struct.field(params.field))


PLUGINS = (
    ExpressionPlugin(
        expression_manifest("core.columns.split", SplitParams, input_dtypes=STRING_INPUT), split
    ),
    SchemaExpressionPlugin(expression_manifest(STRUCT_FIELD_ID, FieldParams), struct_field),
)

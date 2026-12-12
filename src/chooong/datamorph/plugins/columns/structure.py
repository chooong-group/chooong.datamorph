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
    if not isinstance(dtype, pl.Struct) or params.field not in dtype.to_schema():
        raise PluginBindingError(f"input must be a Struct with field {params.field!r}")
    if params.field == "*" or (params.field.startswith("^") and params.field.endswith("$")):
        # Polars expands wildcard fields even after resolving an index.
        names = {field.name: f"field_{index}" for index, field in enumerate(dtype.fields)}
        return ExpressionResult(
            source.struct.rename_fields(list(names.values())).struct.field(names[params.field])
        )
    return ExpressionResult(source.struct.field(params.field))


PLUGINS = (
    ExpressionPlugin(
        expression_manifest("core.columns.split", SplitParams, input_dtypes=STRING_INPUT), split
    ),
    SchemaExpressionPlugin(expression_manifest("core.struct.field", FieldParams), struct_field),
)

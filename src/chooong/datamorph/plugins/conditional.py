"""Row-wise conditional selection."""

from collections.abc import Mapping

import polars as pl

from chooong.datamorph.core.plugin_api import (
    ExpressionResult,
    InputDType,
    PluginBindingError,
    SchemaExpressionPlugin,
)
from chooong.datamorph.plugins.common import (
    NoParams,
    expression_manifest,
)


def when(inputs: Mapping[str, pl.Expr], params: NoParams, schema: pl.Schema) -> ExpressionResult:
    then = inputs["then"]
    otherwise = inputs["otherwise"]
    if schema[then.meta.output_name()] != schema[otherwise.meta.output_name()]:
        raise PluginBindingError("then and otherwise must have the same dtype")
    return ExpressionResult(pl.when(inputs["condition"]).then(then).otherwise(otherwise))


PLUGINS = (
    SchemaExpressionPlugin(
        expression_manifest(
            "core.conditional.when",
            NoParams,
            input_roles=("condition", "then", "otherwise"),
            input_dtypes=(InputDType("condition", pl.Boolean()),),
        ),
        when,
    ),
)

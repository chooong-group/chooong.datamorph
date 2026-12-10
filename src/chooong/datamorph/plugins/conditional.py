"""Row-wise conditional selection."""

from collections.abc import Mapping

import polars as pl

from chooong.datamorph.core.plugin_api import (
    ExpressionResult,
    InputDType,
    _PluginBindingError,
    _SchemaExpressionPlugin,
)
from chooong.datamorph.plugins.common import (
    _manifest,
    _NoParams,
)


def _when(inputs: Mapping[str, pl.Expr], params: _NoParams, schema: pl.Schema) -> ExpressionResult:
    then = inputs["then"]
    otherwise = inputs["otherwise"]
    if schema[then.meta.output_name()] != schema[otherwise.meta.output_name()]:
        raise _PluginBindingError("then and otherwise must have the same dtype")
    return ExpressionResult(pl.when(inputs["condition"]).then(then).otherwise(otherwise))


PLUGINS = (
    _SchemaExpressionPlugin(
        _manifest(
            "core.conditional.when",
            _NoParams,
            input_roles=("condition", "then", "otherwise"),
            input_dtypes=(InputDType("condition", pl.Boolean()),),
        ),
        _when,
    ),
)

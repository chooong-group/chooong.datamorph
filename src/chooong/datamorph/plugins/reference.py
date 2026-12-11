"""Reference expression loaded by Polars from DataMorph's native module."""

from collections.abc import Mapping
from pathlib import Path
from typing import Final

import polars as pl
from polars.plugins import register_plugin_function
from pydantic import BaseModel

from chooong.datamorph import rust
from chooong.datamorph.core.plugin_api import (
    PLUGIN_API_VERSION,
    ExpressionPlugin,
    ExpressionResult,
    InputDType,
    IssueRule,
    PluginBackend,
    PluginKind,
    PluginManifest,
    _PluginBindingError,
)

_POLARS_VERSION: Final = "1.44.2"
_VALUE: Final = "value"


class _IncrementParams(BaseModel):
    pass


def _increment(inputs: Mapping[str, pl.Expr], params: _IncrementParams) -> ExpressionResult:
    version = pl.build_info()["version"]
    if pl.__version__ != _POLARS_VERSION or version != _POLARS_VERSION:
        raise _PluginBindingError(
            f"the bundled Rust expression requires Polars and its runtime {_POLARS_VERSION} "
            f"(installed Polars {pl.__version__}, runtime {version}); "
            f"install polars=={_POLARS_VERSION} or polars[rt64]=={_POLARS_VERSION}"
        )
    path = Path(rust.__file__)
    source = inputs[_VALUE]

    def expression(symbol: str) -> pl.Expr:
        return register_plugin_function(
            plugin_path=path,
            function_name=symbol,
            args=source,
            is_elementwise=True,
            changes_length=False,
            use_abs_path=True,
        )

    return ExpressionResult(
        expression("datamorph_increment"),
        (
            IssueRule(
                expression("datamorph_increment_overflow"),
                "INT64_OVERFLOW",
                "Increment exceeds Int64 maximum",
                field=source.meta.output_name(),
                raw_value=source,
            ),
        ),
    )


PLUGINS = (
    ExpressionPlugin(
        PluginManifest(
            name="reference.rust.increment",
            api_version=PLUGIN_API_VERSION,
            kind=PluginKind.EXPRESSION,
            backend=PluginBackend.RUST,
            params_model=_IncrementParams,
            input_roles=(_VALUE,),
            streamable=True,
            deterministic=True,
            row_preserving=True,
            emits_issues=True,
            input_dtypes=(InputDType(_VALUE, pl.Int64()),),
        ),
        _increment,
    ),
)

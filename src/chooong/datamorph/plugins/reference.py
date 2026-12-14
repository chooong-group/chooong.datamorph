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
    PluginBindingError,
    PluginKind,
    PluginManifest,
)

POLARS_VERSION: Final = "1.44.2"
VALUE: Final = rust.INCREMENT_VALUE_ROLE


class IncrementParams(BaseModel):
    pass


def increment(inputs: Mapping[str, pl.Expr], params: IncrementParams) -> ExpressionResult:
    version = pl.build_info()["version"]
    if pl.__version__ != POLARS_VERSION or version != POLARS_VERSION:
        raise PluginBindingError(
            f"the bundled Rust expression requires Polars and its runtime {POLARS_VERSION} "
            f"(installed Polars {pl.__version__}, runtime {version}); "
            f"install polars=={POLARS_VERSION} or polars[rt64]=={POLARS_VERSION}"
        )
    path = Path(rust.__file__)
    source = inputs[VALUE]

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
                rust.INCREMENT_OVERFLOW_CODE,
                rust.INCREMENT_OVERFLOW_MESSAGE,
                field=source.meta.output_name(),
                raw_value=source,
            ),
        ),
    )


PLUGINS = (
    ExpressionPlugin(
        PluginManifest(
            name=rust.INCREMENT_ID,
            api_version=PLUGIN_API_VERSION,
            kind=PluginKind.EXPRESSION,
            backend=PluginBackend.RUST,
            params_model=IncrementParams,
            input_roles=(VALUE,),
            streamable=True,
            deterministic=True,
            row_preserving=True,
            emits_issues=True,
            input_dtypes=(InputDType(VALUE, pl.Int64()),),
        ),
        increment,
    ),
)

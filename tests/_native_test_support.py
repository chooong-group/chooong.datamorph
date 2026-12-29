"""Run a test callback from an admitted Python batch inside a Rust file plan."""

from collections.abc import Callable

import polars as pl
from pydantic import BaseModel

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import (
    PLUGIN_API_VERSION,
    BatchInput,
    BatchResult,
    PluginBackend,
    PluginKind,
    PluginManifest,
    PluginRegistry,
    PythonBatchPlugin,
    Step,
)


def with_batch_hook(
    config: PipelineConfig,
    column: str,
    hook: Callable[[BatchInput], None],
    *,
    dtype: pl.DataType = pl.Int64(),
) -> Pipeline:
    class Params(BaseModel):
        pass

    def apply(batch: BatchInput, params: Params) -> BatchResult:
        hook(batch)
        return BatchResult(batch.row_ids, batch.frame["value"])

    plugin = PythonBatchPlugin(
        PluginManifest(
            name="test.observe_run",
            api_version=PLUGIN_API_VERSION,
            kind=PluginKind.EXPRESSION,
            backend=PluginBackend.PYTHON_BATCH,
            params_model=Params,
            input_roles=("value",),
            streamable=True,
            deterministic=True,
            row_preserving=True,
            emits_issues=False,
        ),
        dtype,
        apply,
    )
    step = Step(id="observe", plugin=plugin.manifest.name, inputs={"value": column}, output=column)
    execution = config.execution.model_copy(update={"allow_python_batch": True})
    config = config.model_copy(update={"steps": (*config.steps, step), "execution": execution})
    registry = PluginRegistry([*PluginRegistry.with_core().registered_plugins.values(), plugin])
    return Pipeline(config, registry)

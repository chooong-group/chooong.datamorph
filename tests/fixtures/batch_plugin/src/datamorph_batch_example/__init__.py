"""Separately installed example of a trusted DataMorph Python batch plugin."""

from typing import Final

import polars as pl
from pydantic import BaseModel

from chooong.datamorph.plugins import (
    PLUGIN_API_VERSION,
    BatchInput,
    BatchIssue,
    BatchResult,
    InputDType,
    PluginBackend,
    PluginKind,
    PluginManifest,
    PythonBatchPlugin,
)

VALUE: Final = "value"
INT64_MAX: Final = (1 << 63) - 1


class IncrementParams(BaseModel):
    pass


def increment(batch: BatchInput, params: IncrementParams) -> BatchResult:
    inputs: list[int | None] = batch.frame[VALUE].to_list()
    values: list[int | None] = []
    overflow: list[bool] = []
    for value in inputs:
        invalid = value == INT64_MAX
        values.append(None if value is None or invalid else value + 1)
        overflow.append(invalid)
    return BatchResult(
        batch.row_ids, pl.Series(values, dtype=pl.Int64), (pl.Series(overflow, dtype=pl.Boolean),)
    )


PLUGIN = PythonBatchPlugin(
    PluginManifest(
        name="reference.python_batch.increment",
        api_version=PLUGIN_API_VERSION,
        kind=PluginKind.EXPRESSION,
        backend=PluginBackend.PYTHON_BATCH,
        params_model=IncrementParams,
        input_roles=(VALUE,),
        streamable=True,
        deterministic=True,
        row_preserving=True,
        emits_issues=True,
        input_dtypes=(InputDType(VALUE, pl.Int64()),),
    ),
    output_dtype=pl.Int64(),
    apply=increment,
    issues=(BatchIssue("INT64_OVERFLOW", "Increment exceeds Int64 maximum", VALUE),),
)

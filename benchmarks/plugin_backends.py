"""Compare checked increment backends in separate processes with the same pipeline I/O."""

import argparse
import json
import resource
import sys
from collections.abc import Mapping
from enum import StrEnum
from pathlib import Path
from time import perf_counter
from typing import Final

import polars as pl
from polars.testing import assert_frame_equal
from pydantic import BaseModel

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import (
    PLUGIN_API_VERSION,
    ExpressionPlugin,
    ExpressionResult,
    InputDType,
    IssueRule,
    PluginBackend,
    PluginKind,
    PluginManifest,
    PluginRegistry,
)

MAX: Final = (1 << 63) - 1
INTERVAL: Final = 100_003
CODE: Final = "INT64_OVERFLOW"
MESSAGE: Final = "Increment exceeds Int64 maximum"
FIELD: Final = "value"
STEP: Final = "increment"


class Backend(StrEnum):
    POLARS = "benchmark.polars.increment"
    RUST = "reference.rust.increment"
    BATCH = "reference.python_batch.increment"


class Params(BaseModel):
    pass


def polars_increment(inputs: Mapping[str, pl.Expr], params: Params) -> ExpressionResult:
    value = inputs[FIELD]
    invalid = (value == MAX).fill_null(False)
    return ExpressionResult(
        pl.when(~invalid).then(value + 1),
        (IssueRule(invalid, CODE, MESSAGE, field=FIELD, raw_value=value),),
    )


def make_registry(backend: Backend) -> PluginRegistry:
    if backend is Backend.POLARS:
        return PluginRegistry(
            [
                ExpressionPlugin(
                    PluginManifest(
                        name=backend,
                        api_version=PLUGIN_API_VERSION,
                        kind=PluginKind.EXPRESSION,
                        backend=PluginBackend.POLARS,
                        params_model=Params,
                        input_roles=(FIELD,),
                        streamable=True,
                        deterministic=True,
                        row_preserving=True,
                        emits_issues=True,
                        input_dtypes=(InputDType(FIELD, pl.Int64()),),
                    ),
                    polars_increment,
                )
            ]
        )
    approved = {backend} if backend is Backend.BATCH else set()
    return PluginRegistry.with_core(
        allowed_external_ids=approved, trusted_distributions={"datamorph-batch-example": "0.1.0"}
    )


def generate_input(path: Path, rows: int) -> None:
    index = pl.col("id")
    (
        pl.LazyFrame()
        .select(pl.int_range(rows, dtype=pl.Int64).alias("id"))
        .with_columns(
            pl.when(index % INTERVAL == 0)
            .then(pl.lit(MAX))
            .when(index % 103 != 0)
            .then(index - rows // 2)
            .alias(FIELD)
        )
        .sink_parquet(path, row_group_size=65_536, engine="streaming")
    )


def measure_run(source: Path, backend: Backend, batch_size: int) -> None:
    target = source.with_name(f"{backend}.parquet")
    diagnostics = source.with_name(f"{backend}.ndjson")
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": source},
            "steps": [{"id": STEP, "plugin": backend, "inputs": {FIELD: FIELD}, "output": FIELD}],
            "sink": {"format": "parquet", "path": target, "overwrite": True},
            "error_handling": {
                "action": "reject_row",
                "include_raw_value": True,
                "sink": {"format": "ndjson", "path": diagnostics, "overwrite": True},
            },
            "execution": {
                "allow_python_batch": backend is Backend.BATCH,
                "python_batch_size": batch_size,
            },
        }
    )
    start = perf_counter()
    report = Pipeline(config, make_registry(backend)).compile().run()
    elapsed = perf_counter() - start
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    rss_bytes = rss if sys.platform == "darwin" else rss * 1024

    rejected = range(0, report.input_rows, INTERVAL)
    assert report.rejected_rows == report.error_count == len(rejected)
    assert report.error_counts_by_code == {CODE: len(rejected)}
    assert report.output_rows == report.input_rows - len(rejected)
    assert_frame_equal(
        pl.read_parquet(target),
        pl.read_parquet(source)
        .filter(pl.col("id") % INTERVAL != 0)
        .with_columns(pl.col(FIELD) + 1),
    )
    assert pl.read_ndjson(diagnostics).to_dicts() == [
        {
            "record_index": index,
            "step_id": STEP,
            "plugin": backend,
            "code": CODE,
            "message": MESSAGE,
            "field": FIELD,
            "raw_value": str(MAX),
        }
        for index in rejected
    ]
    sys.stdout.write(
        json.dumps(
            {
                "backend": backend,
                "rows": report.input_rows,
                "input_bytes": source.stat().st_size,
                "rejected": report.rejected_rows,
                "seconds": round(elapsed, 3),
                "rows_per_second": round(report.input_rows / elapsed),
                "peak_rss_mib": round(rss_bytes / 2**20, 1),
                "python_batch_size": batch_size if backend is Backend.BATCH else None,
                "polars": pl.__version__,
                "index": str(pl.get_index_type()),
                "threads": pl.thread_pool_size(),
            }
        )
        + "\n"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    generate = commands.add_parser("generate")
    generate.add_argument("source", type=Path)
    generate.add_argument("--rows", type=int, default=5_000_000)
    measure = commands.add_parser("measure")
    measure.add_argument("source", type=Path)
    measure.add_argument("backend", type=Backend, choices=list(Backend))
    measure.add_argument("--batch-size", type=int, default=16_384)
    args = parser.parse_args()
    if args.command == "generate":
        generate_input(args.source, args.rows)
    else:
        measure_run(args.source, args.backend, args.batch_size)


if __name__ == "__main__":
    main()

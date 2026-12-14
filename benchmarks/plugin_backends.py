"""Compare checked increment backends in scalar and mixed-type file pipelines."""

import argparse
import json
import sys
from collections.abc import Mapping
from datetime import date, timedelta
from decimal import Decimal
from enum import StrEnum
from pathlib import Path, PurePosixPath
from typing import Final

import polars as pl
from measurements import Measurement, digest
from polars.testing import assert_frame_equal
from pydantic import BaseModel

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.core.config import Execution
from chooong.datamorph.core.diagnostics import DiagnosticPolicy
from chooong.datamorph.core.planning import compile_expression, internal_names
from chooong.datamorph.plugins import (
    PLUGIN_API_VERSION,
    BatchIssue,
    ExpressionPlugin,
    ExpressionResult,
    InputDType,
    IssueRule,
    PluginBackend,
    PluginKind,
    PluginManifest,
    PluginRegistry,
    ResolvedExpression,
    ResolvedPythonBatch,
    Step,
)
from chooong.datamorph.plugins.builtin import BUNDLED_PLUGINS
from chooong.datamorph.sandbox import LinuxSandbox, isolated_plugin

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
    ISOLATED = "benchmark.isolated.increment"

    @property
    def batch(self) -> bool:
        return self in (Backend.BATCH, Backend.ISOLATED)


class Scope(StrEnum):
    PIPELINE = "pipeline"
    COMPUTE = "compute"


class Workload(StrEnum):
    INCREMENT = "increment"
    INVOICE = "invoice"


class Params(BaseModel):
    pass


def polars_increment(inputs: Mapping[str, pl.Expr], params: Params) -> ExpressionResult:
    value = inputs[FIELD]
    invalid = (value == MAX).fill_null(False)
    return ExpressionResult(
        pl.when(~invalid).then(value + 1),
        (IssueRule(invalid, CODE, MESSAGE, field=FIELD, raw_value=value),),
    )


def manifest(backend: Backend, implementation: PluginBackend) -> PluginManifest[Params]:
    return PluginManifest(
        name=backend,
        api_version=PLUGIN_API_VERSION,
        kind=PluginKind.EXPRESSION,
        backend=implementation,
        params_model=Params,
        input_roles=(FIELD,),
        streamable=True,
        deterministic=True,
        row_preserving=True,
        emits_issues=True,
        input_dtypes=(InputDType(FIELD, pl.Int64()),),
    )


def make_registry(backend: Backend, sandbox: LinuxSandbox | None) -> PluginRegistry:
    if backend is Backend.POLARS:
        return PluginRegistry(
            (
                *BUNDLED_PLUGINS,
                ExpressionPlugin(manifest(backend, PluginBackend.POLARS), polars_increment),
            )
        )
    if backend is Backend.ISOLATED:
        if sandbox is None:
            raise ValueError("the isolated backend requires a configured Linux sandbox")
        return PluginRegistry(
            (
                *BUNDLED_PLUGINS,
                isolated_plugin(
                    manifest(backend, PluginBackend.PYTHON_BATCH),
                    pl.Int64(),
                    execute=sandbox,
                    issues=(BatchIssue(CODE, MESSAGE, FIELD),),
                ),
            )
        )
    approved = {backend} if backend is Backend.BATCH else set()
    return PluginRegistry.with_core(
        allowed_external_ids=approved, trusted_distributions={"datamorph-batch-example": "0.1.0"}
    )


def generate_input(path: Path, rows: int, workload: Workload = Workload.INCREMENT) -> None:
    index = pl.col("id")
    frame = (
        pl.LazyFrame()
        .select(pl.int_range(rows, dtype=pl.Int64).alias("id"))
        .with_columns(
            pl.when(index % INTERVAL == 0)
            .then(pl.lit(MAX))
            .when(index % 103 != 0)
            .then(index - rows // 2)
            .alias(FIELD)
        )
    )
    if workload is Workload.INVOICE:
        frame = frame.with_columns(
            pl.format(" INV-{} ", index).alias("invoice_text"),
            pl.format("{}.25", index % 20_000).alias("net_text"),
            pl.when(index % 2 == 0)
            .then(pl.lit("2024-02-29"))
            .otherwise(pl.lit("2024-12-31"))
            .alias("issued_text"),
            pl.struct(
                pl.format("CC-{}", index % 73).alias("cost_centre"),
                pl.lit("EUR").alias("currency"),
            ).alias("routing"),
        )
    frame.sink_parquet(path, row_group_size=65_536, engine="streaming")


def invoice_steps() -> list[Step]:
    return [
        Step(
            id="invoice", plugin="core.text.strip", inputs={FIELD: "invoice_text"}, output="invoice"
        ),
        Step(
            id="net",
            plugin="core.number.parse_decimal",
            inputs={FIELD: "net_text"},
            output="net",
            params={"precision": 12, "scale": 2, "decimal_separator": "."},
        ),
        Step(
            id="issued",
            plugin="core.date.parse",
            inputs={FIELD: "issued_text"},
            output="issued",
            params={"format": "%Y-%m-%d"},
        ),
        Step(
            id="due",
            plugin="core.date.add",
            inputs={FIELD: "issued"},
            output="due",
            params={"days": 30},
        ),
        Step(
            id="route",
            plugin="core.struct.field",
            inputs={FIELD: "routing"},
            output="cost_centre",
            params={"field": "cost_centre"},
        ),
    ]


def expected_invoice(batch: pl.DataFrame) -> pl.DataFrame:
    dates = [date.fromisoformat(value) for value in batch["issued_text"]]
    return batch.with_columns(
        pl.Series("invoice", [value.strip() for value in batch["invoice_text"]], dtype=pl.String()),
        pl.Series("net", [Decimal(value) for value in batch["net_text"]], dtype=pl.Decimal(12, 2)),
        pl.Series("issued", dates, dtype=pl.Date),
        pl.Series("due", [value + timedelta(days=30) for value in dates], dtype=pl.Date),
        pl.Series(
            "cost_centre", [value["cost_centre"] for value in batch["routing"]], dtype=pl.String()
        ),
    )


def verify_pipeline(
    source: Path, target: Path, diagnostics: Path, backend: Backend, rows: int, workload: Workload
) -> None:
    expected = (
        pl.scan_parquet(source).filter(pl.col("id") % INTERVAL != 0).with_columns(pl.col(FIELD) + 1)
    )
    streams = [
        frame.collect_batches(chunk_size=65_536, engine="streaming")
        for frame in (expected, pl.scan_parquet(target))
    ]
    for wanted, actual in zip(*streams, strict=True):
        if workload is Workload.INVOICE:
            wanted = expected_invoice(wanted)
        assert_frame_equal(actual, wanted)
    with diagnostics.open(encoding="utf-8") as file:
        for index, line in zip(range(0, rows, INTERVAL), file, strict=True):
            if json.loads(line) != {
                "record_index": index,
                "step_id": STEP,
                "plugin": backend,
                "code": CODE,
                "message": MESSAGE,
                "field": FIELD,
                "raw_value": str(MAX),
            }:
                raise ValueError(f"unexpected backend diagnostic for input index {index}")


def measure_pipeline(
    source: Path,
    backend: Backend,
    batch_size: int,
    registry: PluginRegistry,
    workload: Workload = Workload.INCREMENT,
) -> dict[str, object]:
    target = source.with_name(f"{backend}.parquet")
    diagnostics = source.with_name(f"{backend}.ndjson")
    steps = invoice_steps() if workload is Workload.INVOICE else []
    steps.append(Step(id=STEP, plugin=backend, inputs={FIELD: FIELD}, output=FIELD))
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": source},
            "steps": steps,
            "sink": {"format": "parquet", "path": target, "overwrite": True},
            "error_handling": {
                "action": "reject_row",
                "include_raw_value": True,
                "sink": {"format": "ndjson", "path": diagnostics, "overwrite": True},
            },
            "execution": {
                "allow_python_batch": backend.batch,
                "python_batch_size": batch_size,
            },
        }
    )
    measurement = Measurement.start()
    report = Pipeline(config, registry).compile().run()
    metrics = measurement.finish(report.input_rows)
    rejected = range(0, report.input_rows, INTERVAL)
    if (
        report.rejected_rows != len(rejected)
        or report.error_count != len(rejected)
        or report.error_counts_by_code != {CODE: len(rejected)}
        or report.output_rows != report.input_rows - len(rejected)
    ):
        raise ValueError("unexpected backend row balance")
    verify_pipeline(source, target, diagnostics, backend, report.input_rows, workload)
    return {
        **metrics,
        "rows": report.input_rows,
        "rejected": report.rejected_rows,
        "output_bytes": target.stat().st_size,
        "diagnostic_bytes": diagnostics.stat().st_size,
        "output_sha256": digest(target),
        "diagnostic_sha256": digest(diagnostics),
    }


def measure_compute(
    source: Path, backend: Backend, batch_size: int, registry: PluginRegistry
) -> dict[str, object]:
    data = pl.read_parquet(source)
    step = Step(id=STEP, plugin=backend, inputs={FIELD: FIELD}, output=FIELD)
    resolved = registry.resolve(step)
    if not isinstance(resolved, (ResolvedExpression, ResolvedPythonBatch)):
        raise ValueError("expected an expression plugin")
    frame = data.lazy()
    compiled, checked, _ = compile_expression(
        frame,
        resolved,
        data.schema,
        internal_names(set(data.columns)),
        diagnostics=DiagnosticPolicy(False, (), None),
        execution=Execution(allow_python_batch=backend.batch, python_batch_size=batch_size),
    )
    issue = compiled.issues[0]
    query = checked.select("id", FIELD, pl.col(issue.alias).alias("invalid"))
    measurement = Measurement.start()
    result = query.collect(engine="streaming")
    metrics = measurement.finish(data.height)
    wanted = data.select(
        "id",
        pl.when(pl.col("id") % INTERVAL != 0).then(pl.col(FIELD) + 1).alias(FIELD),
        (pl.col("id") % INTERVAL == 0).alias("invalid"),
    )
    assert_frame_equal(result, wanted)
    return {**metrics, "rows": data.height, "rejected": len(range(0, data.height, INTERVAL))}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    generate = commands.add_parser("generate")
    generate.add_argument("source", type=Path)
    generate.add_argument("--rows", type=int, default=5_000_000)
    generate.add_argument(
        "--workload", type=Workload, choices=list(Workload), default=Workload.INCREMENT
    )
    measure = commands.add_parser("measure")
    measure.add_argument("source", type=Path)
    measure.add_argument("backend", type=Backend, choices=list(Backend))
    measure.add_argument("--batch-size", type=int, default=16_384)
    measure.add_argument("--scope", type=Scope, choices=list(Scope), default=Scope.PIPELINE)
    measure.add_argument(
        "--workload", type=Workload, choices=list(Workload), default=Workload.INCREMENT
    )
    measure.add_argument("--bubblewrap", type=Path)
    measure.add_argument("--runtime", type=Path)
    measure.add_argument("--cgroup", type=Path)
    measure.add_argument("--worker-python", type=PurePosixPath, default="/usr/local/bin/python3")
    args = parser.parse_args()
    if args.command == "generate":
        generate_input(args.source, args.rows, args.workload)
        return
    sandbox = None
    if args.backend is Backend.ISOLATED:
        if not (args.bubblewrap and args.runtime and args.cgroup):
            measure.error("the isolated backend requires --bubblewrap, --runtime and --cgroup")
        sandbox = LinuxSandbox(
            args.bubblewrap, args.runtime, args.cgroup, args.worker_python, ("-I", "/increment.py")
        )
    registry = make_registry(args.backend, sandbox)
    if args.scope is Scope.PIPELINE:
        result = measure_pipeline(
            args.source, args.backend, args.batch_size, registry, args.workload
        )
    else:
        if args.workload is not Workload.INCREMENT:
            measure.error("the mixed-type invoice workload requires pipeline scope")
        result = measure_compute(args.source, args.backend, args.batch_size, registry)
    sys.stdout.write(
        json.dumps(
            {
                **result,
                "backend": args.backend,
                "scope": args.scope,
                "workload": args.workload,
                "input_bytes": args.source.stat().st_size,
                "input_sha256": digest(args.source),
                "python_batch_size": args.batch_size if args.backend.batch else None,
                "exit_status": 0,
            }
        )
        + "\n"
    )


if __name__ == "__main__":
    main()

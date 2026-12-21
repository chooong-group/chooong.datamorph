from __future__ import annotations

import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from enum import StrEnum
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Final, cast

import polars as pl
import pytest
from polars.testing import assert_frame_equal
from pydantic import BaseModel

from chooong.datamorph import (
    ExecutionPlan,
    ExecutionReport,
    Pipeline,
    PipelineAbort,
    PipelineConfig,
)
from chooong.datamorph.plugins import (
    PLUGIN_API_VERSION,
    BatchInput,
    BatchIssue,
    BatchResult,
    InputDType,
    PluginBackend,
    PluginExecutionError,
    PluginKind,
    PluginManifest,
    PluginRegistry,
    PythonBatchPlugin,
    StepValidationError,
)

MIN: Final = -(1 << 63)
MAX: Final = (1 << 63) - 1
CODE: Final = "INT64_OVERFLOW"
FIELD: Final = "amount"


class Reference(StrEnum):
    RUST = "reference.rust.increment"
    BATCH = "reference.python_batch.increment"


@pytest.fixture(scope="module")
def external_package() -> None:
    try:
        version("datamorph-batch-example")
    except PackageNotFoundError:
        pytest.skip("install the separately built batch example wheel")


@pytest.fixture(params=list(Reference))
def reference(request: pytest.FixtureRequest) -> Reference:
    plugin = Reference(request.param)
    if plugin is Reference.BATCH:
        request.getfixturevalue("external_package")
    return plugin


def make_step(plugin: str, step: str = "increment") -> dict[str, object]:
    return {"id": step, "plugin": plugin, "inputs": {"value": FIELD}, "output": FIELD}


def make_config(
    source: Path,
    sink: Path,
    steps: list[dict[str, object]],
    *,
    errors: Path | None = None,
    batch_size: int = 2,
    allow_batch: bool = True,
) -> PipelineConfig:
    return PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": source},
            "steps": steps,
            "sink": {"format": "parquet", "path": sink, "overwrite": True},
            "execution": {"allow_python_batch": allow_batch, "python_batch_size": batch_size},
            "error_handling": (
                {
                    "action": "reject_row",
                    "include_raw_value": True,
                    "sink": {"format": "ndjson", "path": errors},
                }
                if errors is not None
                else {"action": "abort"}
            ),
        }
    )


def build_pipeline(config: PipelineConfig, plugin: Reference) -> Pipeline:
    if plugin is Reference.RUST:
        return Pipeline(config)
    return Pipeline(
        config,
        PluginRegistry.with_core(
            allowed_external_ids={plugin},
            trusted_distributions={"datamorph-batch-example": "0.1.0"},
        ),
    )


def input(values: list[int | None]) -> pl.DataFrame:
    return pl.DataFrame(
        {"id": list(range(len(values), 0, -1)), FIELD: values},
        schema={"id": pl.Int64, FIELD: pl.Int64},
    )


@pytest.mark.parametrize("values", [[], [MIN, 0, None, -1, MAX - 1]], ids=["empty", "valid"])
def test_reference_success(tmp_path: Path, reference: Reference, values: list[int | None]) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    frame = input(values)
    frame.write_parquet(source)

    report = (
        build_pipeline(make_config(source, sink, [make_step(reference)]), reference).compile().run()
    )

    assert_frame_equal(pl.read_parquet(sink), frame.with_columns(pl.col(FIELD) + 1))
    assert report.input_rows == report.output_rows == len(values)
    assert report.rejected_rows == report.error_count == 0
    assert report.error_counts_by_code == {}
    assert report.error_file is None


def test_reference_abort_preserves_existing_output(tmp_path: Path, reference: Reference) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    input([4, None, MIN, MAX, 1]).write_parquet(source)
    input([90]).write_parquet(sink)
    previous = sink.read_bytes()

    plan = build_pipeline(make_config(source, sink, [make_step(reference)]), reference).compile()
    with pytest.raises(PipelineAbort) as error:
        plan.run()

    assert (error.value.code, error.value.field, error.value.step_id, error.value.plugin_id) == (
        CODE,
        FIELD,
        "increment",
        reference,
    )
    assert sink.read_bytes() == previous
    assert set(tmp_path.iterdir()) == {source, sink}


def test_reference_reject_keeps_source_positions_and_batch_invariance(
    tmp_path: Path, reference: Reference
) -> None:
    source = tmp_path / "input.parquet"
    values: list[int | None] = list(range(2048))
    values[0], values[1], values[2047] = MIN, None, None
    values[33], values[257], values[1025] = MAX, MAX - 1, MAX
    frame = input(values)
    frame.write_parquet(source)

    def run(size: int) -> ExecutionReport:
        sink, errors = tmp_path / f"output-{size}.parquet", tmp_path / f"errors-{size}.ndjson"
        config = make_config(
            source,
            sink,
            [make_step(reference, "first"), make_step(reference, "second")],
            errors=errors,
            batch_size=size,
        )
        return build_pipeline(config, reference).compile().run()

    with ThreadPoolExecutor(max_workers=2) as pool:
        reports = list(pool.map(run, (2, 5)))

    expected = frame.filter((pl.col(FIELD) < MAX - 1).fill_null(True)).with_columns(
        pl.col(FIELD) + 2
    )
    for report in reports:
        assert_frame_equal(pl.read_parquet(report.output_file), expected)
        assert report.input_rows == 2048
        assert report.output_rows == 2045
        assert report.rejected_rows == report.error_count == 3
        assert report.error_counts_by_code == {CODE: 3}
        assert report.error_file is not None
        assert pl.read_ndjson(report.error_file).to_dicts() == [
            {
                "record_index": index,
                "step_id": step,
                "plugin": reference,
                "code": CODE,
                "message": "Increment exceeds Int64 maximum",
                "field": FIELD,
                "raw_value": str(MAX),
            }
            for index, step in [(33, "first"), (1025, "first"), (257, "second")]
        ]


def test_reference_input_dtype_checked_at_compile(tmp_path: Path, reference: Reference) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pl.DataFrame({FIELD: [1.5]}).write_parquet(source)
    with pytest.raises(StepValidationError, match="requires Int64, got Float64"):
        build_pipeline(make_config(source, sink, [make_step(reference)]), reference).compile()
    assert not sink.exists()


def test_installed_entry_point_requires_allowlist_and_execution_opt_in(
    tmp_path: Path, external_package: None
) -> None:
    # A fresh interpreter establishes that discovery didn't import an earlier test module.
    subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            "import sys; from chooong.datamorph.plugins import PluginRegistry; "
            "plugin = 'reference.python_batch.increment'; "
            "assert plugin not in PluginRegistry.with_core().plugin_ids; "
            "assert 'datamorph_batch_example' not in sys.modules; "
            "registry = PluginRegistry.with_core(allowed_external_ids={plugin}, "
            "trusted_distributions={'datamorph-batch-example': '0.1.0'}); "
            "assert plugin in registry.plugin_ids; "
            "assert 'datamorph_batch_example' in sys.modules",
        ],
        cwd=tmp_path,
        check=True,
    )
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    input([1]).write_parquet(source)
    raw = make_config(source, sink, [make_step(Reference.BATCH)]).model_dump(exclude={"execution"})
    config = PipelineConfig.model_validate(raw)
    with pytest.raises(StepValidationError, match="unknown plugin"):
        Pipeline(config).compile()
    with pytest.raises(StepValidationError, match=r"execution\.allow_python_batch=true"):
        build_pipeline(config, Reference.BATCH).compile()
    with pytest.raises(StepValidationError, match=r"execution\.allow_python_batch=true"):
        build_pipeline(config, Reference.BATCH).compile_native()
    with pytest.raises(StepValidationError, match="requires a bundled plugin"):
        Pipeline(config).compile_native()
    assert not sink.exists()


@pytest.mark.parametrize("explicit", [False, True])
def test_native_plan_runs_approved_batch_between_rust_steps(
    tmp_path: Path, external_package: None, explicit: bool
) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    errors = tmp_path / "errors.ndjson"
    frame = input([1, MAX - 1, None, 2])
    frame.write_parquet(source)
    config = make_config(
        source,
        sink,
        [
            make_step(Reference.RUST, "first"),
            make_step(Reference.BATCH, "host"),
            make_step(Reference.RUST, "last"),
        ],
        errors=errors,
        batch_size=1,
    )
    pipeline = build_pipeline(config, Reference.BATCH)
    plan = pipeline.compile_native() if explicit else pipeline.compile()
    if not explicit:
        assert isinstance(plan, ExecutionPlan)
    assert "Mode: native Rust" in plan.explain()
    assert plan.output_schema == frame.schema
    expected = frame.filter((pl.col(FIELD) != MAX - 1).fill_null(True)).with_columns(
        pl.col(FIELD) + 3
    )
    for _ in range(2):
        report = plan.run()
        assert (report.input_rows, report.output_rows, report.rejected_rows) == (4, 3, 1)
        assert report.error_counts_by_code == {CODE: 1}
        assert_frame_equal(pl.read_parquet(sink), expected)
        assert pl.read_ndjson(errors).to_dicts() == [
            {
                "record_index": 1,
                "step_id": "host",
                "plugin": Reference.BATCH,
                "code": CODE,
                "message": "Increment exceeds Int64 maximum",
                "field": FIELD,
                "raw_value": str(MAX),
            }
        ]
        errors.unlink()


def test_rust_runtime_mismatch_is_rejected_during_compile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    input([1]).write_parquet(source)
    monkeypatch.setattr(pl, "build_info", lambda: {"version": "1.45.0"})
    with pytest.raises(StepValidationError, match=r"requires Polars and its runtime 1\.44\.2"):
        Pipeline(make_config(source, sink, [make_step(Reference.RUST)])).compile()


class Params(BaseModel):
    pass


class Failure(StrEnum):
    RAISE = "callback failed"
    RESULT = "must return BatchResult"
    ORDER = "row IDs must match"
    COUNT = "value must be a Series with the input row count"
    DTYPE = "value requires Int64"
    MASK_COUNT = "mask count must match"
    MASK_LENGTH = "non-null Boolean mask"
    MASK_NULL = "issue 'TEST' requires a non-null"


def fail_batch(result: BatchResult, failure: Failure) -> BatchResult:
    match failure:
        case Failure.RAISE:
            raise RuntimeError("callback bug")
        case Failure.RESULT:
            return cast(BatchResult, result.value)
        case Failure.ORDER:
            return replace(result, row_ids=result.row_ids.reverse())
        case Failure.COUNT:
            return replace(result, value=result.value.clear())
        case Failure.DTYPE:
            return replace(result, value=result.value.cast(pl.String))
        case Failure.MASK_COUNT:
            masks: tuple[pl.Series, ...] = ()
        case Failure.MASK_LENGTH:
            masks = (result.masks[0].clear(),)
        case Failure.MASK_NULL:
            masks = (pl.Series([None] * len(result.row_ids), dtype=pl.Boolean),)
    return replace(result, masks=masks)


@pytest.mark.parametrize(
    ("native", "failure"),
    [(False, failure) for failure in Failure]
    + [(True, failure) for failure in (Failure.RAISE, Failure.ORDER, Failure.MASK_NULL)],
)
def test_batch_contract_violations_are_technical(
    tmp_path: Path, native: bool, failure: Failure
) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    errors = tmp_path / "errors.ndjson"
    input([3] * 2048).write_parquet(source)
    input([90]).write_parquet(sink)
    previous = sink.read_bytes()
    observed: list[int] = []

    def apply(batch: BatchInput, params: Params) -> BatchResult:
        observed.append(batch.frame.height)
        values = batch.frame["value"]
        result = BatchResult(batch.row_ids, values, (values < 0,))
        return fail_batch(result, failure)

    plugin = PythonBatchPlugin(
        PluginManifest(
            name="test.batch",
            api_version=PLUGIN_API_VERSION,
            kind=PluginKind.EXPRESSION,
            backend=PluginBackend.PYTHON_BATCH,
            params_model=Params,
            input_roles=("value",),
            streamable=True,
            deterministic=True,
            row_preserving=True,
            emits_issues=True,
            input_dtypes=(InputDType("value", pl.Int64()),),
        ),
        pl.Int64(),
        apply,
        (BatchIssue("TEST", "Test issue"),),
    )
    config = make_config(source, sink, [make_step(plugin.manifest.name)], errors=errors)
    pipeline = Pipeline(config, PluginRegistry([plugin]))
    plan = pipeline.compile_native() if native else pipeline.compile()
    assert not observed
    with pytest.raises(PluginExecutionError, match=failure.value) as error:
        plan.run()
    assert "step 'increment', plugin 'test.batch'" in str(error.value)
    assert max(observed) == 2
    assert sink.read_bytes() == previous
    assert set(tmp_path.iterdir()) == {source, sink}

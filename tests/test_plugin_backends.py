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

from chooong.datamorph import ExecutionReport, Pipeline, PipelineAbort, PipelineConfig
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

_MIN: Final = -(1 << 63)
_MAX: Final = (1 << 63) - 1
_CODE: Final = "INT64_OVERFLOW"
_FIELD: Final = "amount"


class _Reference(StrEnum):
    RUST = "reference.rust.increment"
    BATCH = "reference.python_batch.increment"


@pytest.fixture(scope="module")
def external_package() -> None:
    try:
        version("datamorph-batch-example")
    except PackageNotFoundError:
        pytest.skip("install the separately built batch example wheel")


@pytest.fixture(params=list(_Reference))
def reference(request: pytest.FixtureRequest) -> _Reference:
    plugin = _Reference(request.param)
    if plugin is _Reference.BATCH:
        request.getfixturevalue("external_package")
    return plugin


def _step(plugin: str, step: str = "increment") -> dict[str, object]:
    return {"id": step, "plugin": plugin, "inputs": {"value": _FIELD}, "output": _FIELD}


def _config(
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


def _pipeline(config: PipelineConfig, plugin: _Reference) -> Pipeline:
    if plugin is _Reference.RUST:
        return Pipeline(config)
    return Pipeline(config, PluginRegistry.with_core(allowed_external_ids={plugin}))


def _input(values: list[int | None]) -> pl.DataFrame:
    return pl.DataFrame(
        {"id": list(range(len(values), 0, -1)), _FIELD: values},
        schema={"id": pl.Int64, _FIELD: pl.Int64},
    )


@pytest.mark.parametrize("values", [[], [_MIN, 0, None, -1, _MAX - 1]], ids=["empty", "valid"])
def test_reference_success(tmp_path: Path, reference: _Reference, values: list[int | None]) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    frame = _input(values)
    frame.write_parquet(source)

    report = _pipeline(_config(source, sink, [_step(reference)]), reference).compile().run()

    assert_frame_equal(pl.read_parquet(sink), frame.with_columns(pl.col(_FIELD) + 1))
    assert report.input_rows == report.output_rows == len(values)
    assert report.rejected_rows == report.error_count == 0
    assert report.error_counts_by_code == {}
    assert report.error_file is None


def test_reference_abort_preserves_existing_output(tmp_path: Path, reference: _Reference) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    _input([4, None, _MIN, _MAX, 1]).write_parquet(source)
    _input([90]).write_parquet(sink)
    previous = sink.read_bytes()

    plan = _pipeline(_config(source, sink, [_step(reference)]), reference).compile()
    with pytest.raises(PipelineAbort) as error:
        plan.run()

    assert (error.value.code, error.value.field, error.value.step_id, error.value.plugin_id) == (
        _CODE,
        _FIELD,
        "increment",
        reference,
    )
    assert sink.read_bytes() == previous
    assert set(tmp_path.iterdir()) == {source, sink}


def test_reference_reject_keeps_source_positions_and_batch_invariance(
    tmp_path: Path, reference: _Reference
) -> None:
    source = tmp_path / "input.parquet"
    values: list[int | None] = list(range(2048))
    values[0], values[1], values[2047] = _MIN, None, None
    values[33], values[257], values[1025] = _MAX, _MAX - 1, _MAX
    frame = _input(values)
    frame.write_parquet(source)

    def run(size: int) -> ExecutionReport:
        sink, errors = tmp_path / f"output-{size}.parquet", tmp_path / f"errors-{size}.ndjson"
        config = _config(
            source,
            sink,
            [_step(reference, "first"), _step(reference, "second")],
            errors=errors,
            batch_size=size,
        )
        return _pipeline(config, reference).compile().run()

    with ThreadPoolExecutor(max_workers=2) as pool:
        reports = list(pool.map(run, (2, 5)))

    expected = frame.filter((pl.col(_FIELD) < _MAX - 1).fill_null(True)).with_columns(
        pl.col(_FIELD) + 2
    )
    for report in reports:
        assert_frame_equal(pl.read_parquet(report.output_file), expected)
        assert report.input_rows == 2048
        assert report.output_rows == 2045
        assert report.rejected_rows == report.error_count == 3
        assert report.error_counts_by_code == {_CODE: 3}
        assert report.error_file is not None
        assert pl.read_ndjson(report.error_file).to_dicts() == [
            {
                "record_index": index,
                "step_id": step,
                "plugin": reference,
                "code": _CODE,
                "message": "Increment exceeds Int64 maximum",
                "field": _FIELD,
                "raw_value": str(_MAX),
            }
            for index, step in [(33, "first"), (1025, "first"), (257, "second")]
        ]


def test_reference_input_dtype_checked_at_compile(tmp_path: Path, reference: _Reference) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pl.DataFrame({_FIELD: [1.5]}).write_parquet(source)
    with pytest.raises(StepValidationError, match="requires Int64, got Float64"):
        _pipeline(_config(source, sink, [_step(reference)]), reference).compile()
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
            "registry = PluginRegistry.with_core(allowed_external_ids={plugin}); "
            "assert plugin in registry.plugin_ids; "
            "assert 'datamorph_batch_example' in sys.modules",
        ],
        cwd=tmp_path,
        check=True,
    )
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    _input([1]).write_parquet(source)
    raw = _config(source, sink, [_step(_Reference.BATCH)]).model_dump(exclude={"execution"})
    config = PipelineConfig.model_validate(raw)
    with pytest.raises(StepValidationError, match="unknown plugin"):
        Pipeline(config).compile()
    with pytest.raises(StepValidationError, match=r"execution\.allow_python_batch=true"):
        _pipeline(config, _Reference.BATCH).compile()
    assert not sink.exists()


def test_rust_runtime_mismatch_is_rejected_during_compile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    _input([1]).write_parquet(source)
    monkeypatch.setattr(pl, "build_info", lambda: {"version": "1.45.0"})
    with pytest.raises(StepValidationError, match=r"requires Polars and its runtime 1\.44\.2"):
        Pipeline(_config(source, sink, [_step(_Reference.RUST)])).compile()


class _Params(BaseModel):
    pass


class _Failure(StrEnum):
    RAISE = "callback failed"
    RESULT = "must return BatchResult"
    ORDER = "row IDs must match"
    COUNT = "value must be a Series with the input row count"
    DTYPE = "value requires Int64"
    MASK_COUNT = "mask count must match"
    MASK_LENGTH = "non-null Boolean mask"
    MASK_NULL = "issue 'TEST' requires a non-null"


def _fail_batch(result: BatchResult, failure: _Failure) -> BatchResult:
    match failure:
        case _Failure.RAISE:
            raise RuntimeError("callback bug")
        case _Failure.RESULT:
            return cast(BatchResult, result.value)
        case _Failure.ORDER:
            return replace(result, row_ids=result.row_ids.reverse())
        case _Failure.COUNT:
            return replace(result, value=result.value.clear())
        case _Failure.DTYPE:
            return replace(result, value=result.value.cast(pl.String))
        case _Failure.MASK_COUNT:
            masks: tuple[pl.Series, ...] = ()
        case _Failure.MASK_LENGTH:
            masks = (result.masks[0].clear(),)
        case _Failure.MASK_NULL:
            masks = (pl.Series([None] * len(result.row_ids), dtype=pl.Boolean),)
    return replace(result, masks=masks)


@pytest.mark.parametrize("failure", list(_Failure))
def test_batch_contract_violations_are_technical(tmp_path: Path, failure: _Failure) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    errors = tmp_path / "errors.ndjson"
    _input([3] * 2048).write_parquet(source)
    _input([90]).write_parquet(sink)
    previous = sink.read_bytes()
    observed: list[int] = []

    def apply(batch: BatchInput, params: _Params) -> BatchResult:
        observed.append(batch.frame.height)
        values = batch.frame["value"]
        result = BatchResult(batch.row_ids, values, (values < 0,))
        return _fail_batch(result, failure)

    plugin = PythonBatchPlugin(
        PluginManifest(
            name="test.batch",
            api_version=PLUGIN_API_VERSION,
            kind=PluginKind.EXPRESSION,
            backend=PluginBackend.PYTHON_BATCH,
            params_model=_Params,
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
    config = _config(source, sink, [_step(plugin.manifest.name)], errors=errors)
    plan = Pipeline(config, PluginRegistry([plugin])).compile()
    assert not observed
    with pytest.raises(PluginExecutionError, match=failure.value) as error:
        plan.run()
    assert "step 'increment', plugin 'test.batch'" in str(error.value)
    assert max(observed) == 2
    assert sink.read_bytes() == previous
    assert set(tmp_path.iterdir()) == {source, sink}

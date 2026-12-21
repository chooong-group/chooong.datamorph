import errno
import json
import os
import sys
from collections import Counter
from collections.abc import Callable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from multiprocessing import get_context
from pathlib import Path
from threading import Barrier
from unittest.mock import Mock, patch

import polars as pl
import pytest
from pydantic import BaseModel

from chooong.datamorph import (
    DataMorphIOError,
    ExecutionPlan,
    ExecutionReport,
    PartialPublicationError,
    Pipeline,
    PipelineConfig,
)
from chooong.datamorph.adapters import filesystem
from chooong.datamorph.adapters.checkpoints import Diagnostics
from chooong.datamorph.adapters.publication import publication_lock
from chooong.datamorph.adapters.resources import RunBudget
from chooong.datamorph.plugins import (
    PLUGIN_API_VERSION,
    BatchInput,
    BatchIssue,
    BatchResult,
    ExpressionPlugin,
    ExpressionResult,
    IssueRule,
    PluginBackend,
    PluginExecutionError,
    PluginKind,
    PluginManifest,
    PluginRegistry,
    PythonBatchPlugin,
    Step,
    StepValidationError,
)
from chooong.datamorph.rust import commit_staged_file

if sys.platform == "win32":
    from multiprocessing.connection import PipeConnection as Pipe
else:
    from multiprocessing.connection import Connection as Pipe


class Params(BaseModel):
    duplicate_x: bool = False
    null_mask: bool = False
    broken_raw: bool = False


def first_check(inputs: Mapping[str, pl.Expr], params: Params) -> ExpressionResult:
    value = inputs["value"]
    mask = value.str.starts_with("first")
    null_on_hit = pl.when(mask).then(pl.lit(None, pl.Boolean)).otherwise(False)
    other = null_on_hit if params.null_mask else mask
    raw = pl.col("missing_raw") if params.broken_raw else value
    rules = [
        IssueRule(mask, "X", "first check", "value", raw),
        IssueRule(other, "Y", "second check"),
    ]
    if params.duplicate_x:
        rules.append(IssueRule(mask, "X", "second X"))
    return ExpressionResult(inputs["next"], tuple(rules))


def second_check(inputs: Mapping[str, pl.Expr], params: Params) -> ExpressionResult:
    value = inputs["value"]
    return ExpressionResult(
        pl.lit("second"), (IssueRule(value == "late", "X", "late check", "value"),)
    )


def make_registry(*, row_preserving: bool = True) -> PluginRegistry:
    first = PluginManifest(
        "test.first",
        PLUGIN_API_VERSION,
        PluginKind.EXPRESSION,
        PluginBackend.POLARS,
        Params,
        ("value", "next"),
        streamable=True,
        deterministic=True,
        row_preserving=row_preserving,
        emits_issues=True,
    )
    second = PluginManifest(
        "test.second",
        PLUGIN_API_VERSION,
        PluginKind.EXPRESSION,
        PluginBackend.POLARS,
        Params,
        ("value",),
        streamable=True,
        deterministic=True,
        row_preserving=True,
        emits_issues=True,
    )
    return PluginRegistry(
        [
            ExpressionPlugin(first, first_check, batch_independent=True),
            ExpressionPlugin(second, second_check, batch_independent=True),
        ]
    )


def input(path: Path, rows: list[int], *, raw: str = "first") -> None:
    pl.DataFrame(
        {
            "id": rows,
            "value": [raw if i % 5 == 1 else "initial" for i in rows],
            "__datamorph_issue_0": ["late" if i % 5 in (1, 3) else "pass" for i in rows],
        },
        schema={"id": pl.Int64, "value": pl.String, "__datamorph_issue_0": pl.String},
    ).write_parquet(path, row_group_size=2)


def build_pipeline(
    source: Path,
    output: Path,
    error: Path | None = None,
    *,
    params: Params = Params(),
    raw: bool = False,
    overwrite: bool = False,
    registry: PluginRegistry | None = None,
) -> Pipeline:
    handling: dict[str, object] = {"action": "reject_row", "include_raw_value": raw}
    if error is not None:
        handling["sink"] = {"format": error.suffix[1:], "path": str(error), "overwrite": overwrite}
    config = PipelineConfig.model_validate_json(
        json.dumps(
            {
                "schema_version": 1,
                "source": {"format": "parquet", "path": str(source)},
                "sink": {"format": "parquet", "path": str(output), "overwrite": overwrite},
                "error_handling": handling,
                "steps": [
                    {
                        "id": "A",
                        "plugin": "test.first",
                        "inputs": {"value": "value", "next": "__datamorph_issue_0"},
                        "output": "value",
                        "params": params.model_dump(),
                    },
                    {
                        "id": "B",
                        "plugin": "test.second",
                        "inputs": {"value": "value"},
                        "output": "value",
                    },
                ],
            }
        )
    )
    return Pipeline(config, registry if registry is not None else make_registry())


Event = tuple[int, str, str]
ERROR_SCHEMA = pl.Schema(
    {
        "record_index": pl.UInt64,
        "step_id": pl.String,
        "plugin": pl.String,
        "code": pl.String,
        "message": pl.String,
        "field": pl.String,
        "raw_value": pl.String,
    }
)


def read_events(path: Path) -> pl.DataFrame:
    if path.suffix == ".parquet":
        frame = pl.read_parquet(path)
        assert frame.schema == ERROR_SCHEMA
        return frame
    lines = path.read_text(encoding="utf-8").splitlines()
    events = [json.loads(line) for line in lines]
    assert all(
        event.keys() == ERROR_SCHEMA.keys() and type(event["record_index"]) is int
        for event in events
    )
    return pl.DataFrame(events, schema=ERROR_SCHEMA)


def keys(events: pl.DataFrame) -> Counter[Event]:
    return Counter(events.select("record_index", "step_id", "code").iter_rows())


@pytest.mark.parametrize("sink", [None, "ndjson", "parquet"])
@pytest.mark.parametrize(
    ("ids", "valid", "events"),
    [
        ([0, 1, 2, 3, 4], [0, 2, 4], [(1, "A", "X"), (1, "A", "Y"), (3, "B", "X")]),
        ([], [], []),
        ([0, 2, 4], [0, 2, 4], []),
        ([1, 3], [], [(0, "A", "X"), (0, "A", "Y"), (1, "B", "X")]),
    ],
)
def test_reject_public_api(
    tmp_path: Path,
    sink: str | None,
    ids: list[int],
    valid: list[int],
    events: list[Event],
) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output.parquet"
    error = tmp_path / f"errors.{sink}" if sink is not None else None
    input(source, ids)
    plan = build_pipeline(source, output, error).compile()
    code_counts = Counter(code for _, _, code in events)
    assert plan.run() == ExecutionReport(
        len(ids), len(valid), len(ids) - len(valid), len(events), code_counts, output, error
    )
    result = pl.read_parquet(output)
    assert result.to_dict(as_series=False) == {
        "id": valid,
        "value": ["second"] * len(valid),
        "__datamorph_issue_0": ["pass"] * len(valid),
    }
    if error is not None:
        actual = read_events(error)
        assert keys(actual) == Counter(events)
        assert actual["raw_value"].null_count() == actual.height
        if sink == "ndjson" and not events:
            assert error.read_bytes() == b""


def test_reject_parallel_and_repeated_codes(tmp_path: Path) -> None:
    source = tmp_path / "input.parquet"
    repeats = 1_003
    input(source, list(range(5 * repeats)))
    planned = [
        build_pipeline(
            source,
            tmp_path / f"output-{i}.parquet",
            tmp_path / f"errors-{i}.parquet",
            params=Params(duplicate_x=True),
        ).compile()
        for i in range(2)
    ]
    expected: Counter[Event] = Counter()
    for row in range(0, 5 * repeats, 5):
        expected[(row + 1, "A", "X")] = 2
        expected[(row + 1, "A", "Y")] = 1
        expected[(row + 3, "B", "X")] = 1
    start = Barrier(2)

    def run(index: int) -> ExecutionReport:
        start.wait(timeout=10)
        return planned[index].run()

    with ThreadPoolExecutor(2) as pool:
        for report in pool.map(run, range(2)):
            assert report.input_rows == 5 * repeats
            assert report.output_rows == 3 * repeats
            assert report.rejected_rows == 2 * repeats
            assert report.error_count == 4 * repeats
            assert report.error_counts_by_code == {"X": 3 * repeats, "Y": repeats}
            assert report.error_file is not None
            assert keys(read_events(report.error_file)) == expected
            assert pl.read_parquet(report.output_file)["id"].to_list() == [
                i for i in range(5 * repeats) if i % 5 in (0, 2, 4)
            ]


@pytest.mark.parametrize("sink", ["ndjson", "parquet"])
@pytest.mark.parametrize("native", [False, True])
def test_reject_opt_in_read_before_overwrite_and_cap_raw(
    tmp_path: Path, sink: str, native: bool
) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output.parquet"
    error = tmp_path / f"errors.{sink}"
    raw = "first" + "🧪" * 512
    input(source, [0, 1, 2, 3, 4], raw=raw)
    pipeline = build_pipeline(source, output, error, raw=True)
    plan = pipeline.compile_native() if native else pipeline.compile()
    assert plan.run().output_rows == 3
    actual = read_events(error).sort("record_index", "code")
    assert actual["raw_value"].to_list() == [raw[:256], None, None]
    assert actual["field"].to_list() == ["value", None, "value"]
    assert actual["message"].to_list() == ["first check", "second check", "late check"]
    assert actual["plugin"].to_list() == ["test.first", "test.first", "test.second"]


@pytest.mark.parametrize("native", [False, True])
def test_counts_only_does_not_evaluate_opted_in_raw_expression(
    tmp_path: Path, native: bool
) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output.parquet"
    input(source, [0, 1, 2, 3, 4])
    pipeline = build_pipeline(source, output, raw=True, params=Params(broken_raw=True))
    plan = pipeline.compile_native() if native else pipeline.compile()
    counts = plan.run()
    assert counts.output_file.samefile(output)
    assert counts == ExecutionReport(5, 3, 2, 3, {"X": 2, "Y": 1}, counts.output_file, None)


@pytest.mark.parametrize("sink", ["ndjson", "parquet"])
def test_empty_diagnostics_when_no_rules_are_configured(tmp_path: Path, sink: str) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output.parquet"
    error = tmp_path / f"errors.{sink}"
    input(source, [0, 1, 2])
    original = build_pipeline(source, output, error)
    config = PipelineConfig.model_validate({**original.config.model_dump(), "steps": []})
    assert Pipeline(config).compile().run() == ExecutionReport(3, 3, 0, 0, {}, output, error)
    assert pl.read_parquet(output).equals(pl.read_parquet(source))
    assert read_events(error).is_empty()


@pytest.mark.parametrize("native", [False, True])
def test_mask_null_wins_over_true_and_leaves_existing_targets(tmp_path: Path, native: bool) -> None:
    source, output, error = (
        tmp_path / name for name in ("in.parquet", "out.parquet", "err.ndjson")
    )
    input(source, [0, 1])
    output.write_bytes(b"existing output")
    error.write_bytes(b"existing error")
    pipeline = build_pipeline(source, output, error, params=Params(null_mask=True), overwrite=True)
    plan = pipeline.compile_native() if native else pipeline.compile()
    with pytest.raises(PluginExecutionError) as failure:
        plan.run()
    context = failure.value.context
    assert context is not None
    assert (context.step_id, context.plugin_id) == ("A", "test.first")
    assert str(failure.value).replace('"', "'") == (
        "step 'A', plugin 'test.first': issue 'Y' produced a null mask value"
    )
    assert output.read_bytes() == b"existing output"
    assert error.read_bytes() == b"existing error"
    assert set(tmp_path.iterdir()) == {source, output, error}


@pytest.mark.parametrize("alias", ["same", "relative", "symlink", "hardlink"])
@pytest.mark.parametrize("target", ["source", "output"])
def test_error_paths_cannot_alias(tmp_path: Path, alias: str, target: str) -> None:
    source, output, error = (
        tmp_path / name for name in ("in.parquet", "out.parquet", "error.parquet")
    )
    input(source, [0, 1])
    output.write_bytes(b"existing output")
    linked = source if target == "source" else output
    if alias == "same":
        error = linked
    elif alias == "relative":
        error = tmp_path / ".." / tmp_path.name / linked.name
    elif alias == "symlink":
        try:
            error.symlink_to(linked)
        except (NotImplementedError, PermissionError):
            pytest.skip("symlink creation is unavailable")
    else:
        error.hardlink_to(linked)
    with pytest.raises(ValueError, match="source, result and error sink"):
        build_pipeline(source, output, error, overwrite=True).compile()
    assert output.read_bytes() == b"existing output"
    assert pl.read_parquet(source)["id"].to_list() == [0, 1]


def test_error_target_occupied_before_staging(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, output, error = (
        tmp_path / name for name in ("in.parquet", "out.parquet", "err.ndjson")
    )
    input(source, [0, 1])
    plan = build_pipeline(source, output, error).compile()
    error.write_bytes(b"existing error")
    stage = Mock(side_effect=AssertionError("staging must not start"))
    monkeypatch.setattr("chooong.datamorph.pipeline.TemporaryDirectory", stage)
    with pytest.raises(FileExistsError) as exc:
        plan.run()
    assert exc.value.filename == error
    stage.assert_not_called()
    assert error.read_bytes() == b"existing error"
    assert not output.exists()


@pytest.mark.skipif(os.name != "posix", reason="POSIX file modes")
@pytest.mark.parametrize("umask", [0o000, 0o077])
@pytest.mark.parametrize("existing", [False, True])
def test_publication_permissions(tmp_path: Path, umask: int, existing: bool) -> None:
    source, output, error = (
        tmp_path / name for name in ("in.parquet", "out.parquet", "err.ndjson")
    )
    input(source, [0, 1])
    if existing:
        output.touch(mode=0o600)
        error.touch(mode=0o400)
    previous = os.umask(umask)
    try:
        build_pipeline(source, output, error, overwrite=existing).compile().run()
    finally:
        os.umask(previous)
    assert output.stat().st_mode & 0o777 == 0o600
    assert error.stat().st_mode & 0o777 == (0o400 if existing else 0o600)


def test_error_writer_failure_leaves_existing_targets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, output, error = (
        tmp_path / name for name in ("in.parquet", "out.parquet", "err.ndjson")
    )
    input(source, [0, 1])
    output.write_bytes(b"existing output")
    error.write_bytes(b"existing error")
    stage = ExecutionPlan.stage

    def stage_with_directory(stack: ExitStack, parent: Path) -> Path:
        path = stage(stack, parent)
        (path / "errors.ndjson").mkdir()
        return path

    monkeypatch.setattr(ExecutionPlan, "stage", staticmethod(stage_with_directory))
    with pytest.raises(DataMorphIOError) as failure:
        build_pipeline(source, output, error, overwrite=True).build_plan().run()
    assert (failure.value.code, failure.value.errno) == ("IO_ERROR", errno.EIO)
    assert isinstance(failure.value.__cause__, IsADirectoryError)
    assert output.read_bytes() == b"existing output"
    assert error.read_bytes() == b"existing error"
    assert set(tmp_path.iterdir()) == {source, output, error}


def test_second_publication_race_keeps_both_actual_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, output, error = (
        tmp_path / name for name in ("in.parquet", "out.parquet", "err.parquet")
    )
    input(source, [0, 1])
    plan = build_pipeline(source, output, error).build_plan()

    def commit(staged: Path, target: Path, replace: bool) -> None:
        if target == output:
            # Both private writers have closed when the first link starts.
            events = next(tmp_path.glob(".datamorph-*/errors.parquet"))
            assert len(keys(read_events(events))) == 2
            error.write_bytes(b"racing writer")
        assert not replace
        commit_staged_file(staged, target, replace)

    monkeypatch.setattr(filesystem, "commit_staged_file", commit)
    with pytest.raises(PartialPublicationError) as exc:
        plan.run()
    assert exc.value.output_file == output
    assert exc.value.error_file == error
    assert isinstance(exc.value.__cause__, FileExistsError)
    assert exc.value.__cause__.errno == errno.EEXIST
    assert pl.read_parquet(output)["id"].to_list() == [0]
    assert error.read_bytes() == b"racing writer"
    assert set(tmp_path.iterdir()) == {source, output, error}


def pipeline_with_publication_interference(
    source: Path,
    output: Path,
    error: Path,
    interfere: Callable[[], None],
    *,
    overwrite: bool = False,
) -> Pipeline:
    def apply(batch: BatchInput, params: Params) -> BatchResult:
        interfere()
        ids = batch.frame["value"]
        return BatchResult(batch.row_ids, ids, (ids == 1,))

    plugin = PythonBatchPlugin(
        PluginManifest(
            name="test.publication",
            api_version=PLUGIN_API_VERSION,
            kind=PluginKind.EXPRESSION,
            backend=PluginBackend.PYTHON_BATCH,
            params_model=Params,
            input_roles=("value",),
            streamable=True,
            deterministic=True,
            row_preserving=True,
            emits_issues=True,
        ),
        pl.Int64(),
        apply,
        (BatchIssue("TEST_REJECT", "Test issue"),),
    )
    settings = build_pipeline(source, output, error, overwrite=overwrite).config.model_dump()
    settings["steps"] = (
        Step(id="check", plugin=plugin.manifest.name, inputs={"value": "id"}, output="id"),
    )
    settings["execution"] = {"allow_python_batch": True}
    return Pipeline(PipelineConfig.model_validate(settings), PluginRegistry([plugin]))


def test_native_partial_publication_keeps_result_and_conflicting_diagnostics(
    tmp_path: Path,
) -> None:
    source, output, error = (
        tmp_path / name for name in ("in.parquet", "out.parquet", "err.ndjson")
    )
    input(source, [0, 1])

    def create_competing_diagnostics() -> None:
        with error.open("xb") as file:
            file.write(b"racing writer")

    plan = pipeline_with_publication_interference(
        source, output, error, create_competing_diagnostics
    ).compile_native()
    with pytest.raises(PartialPublicationError) as exc:
        plan.run()
    assert exc.value.output_file.samefile(output)
    assert exc.value.error_file.samefile(error)
    assert isinstance(exc.value.__cause__, FileExistsError)
    assert exc.value.__cause__.errno == errno.EEXIST
    assert pl.read_parquet(output)["id"].to_list() == [0]
    assert error.read_bytes() == b"racing writer"
    assert set(tmp_path.iterdir()) == {source, output, error}


def test_native_concurrent_overwrites_publish_only_one_result(tmp_path: Path) -> None:
    source, output, error = (
        tmp_path / name for name in ("in.parquet", "out.parquet", "err.ndjson")
    )
    input(source, [0, 1])
    output.write_bytes(b"existing output")
    error.write_bytes(b"existing error")
    ready = Barrier(2)

    def wait_for_peer() -> None:
        ready.wait(timeout=10)

    plan = pipeline_with_publication_interference(
        source, output, error, wait_for_peer, overwrite=True
    ).compile_native()

    with ThreadPoolExecutor(2) as pool:
        results = [pool.submit(plan.run) for _ in range(2)]
        failures = [future.exception() for future in results]
    assert sum(failure is None for failure in failures) == 1
    assert any(isinstance(failure, FileExistsError) for failure in failures)
    assert pl.read_parquet(output)["id"].to_list() == [0]
    assert keys(read_events(error)) == Counter([(1, "check", "TEST_REJECT")])
    assert set(tmp_path.iterdir()) == {source, output, error}


def test_concurrent_overwrites_do_not_replace_another_runs_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, output, error = (
        tmp_path / name for name in ("in.parquet", "out.parquet", "err.ndjson")
    )
    input(source, [0, 1, 2, 3, 4])
    output.write_bytes(b"existing output")
    error.write_bytes(b"existing error")
    plan = build_pipeline(source, output, error, overwrite=True).build_plan()
    write = type(plan).write_staged
    ready = Barrier(2)

    def wait_before_publish(
        execution: ExecutionPlan,
        staged: Path,
        diagnostics: Diagnostics | None,
        scratch: Path | None,
        budget: RunBudget,
    ) -> ExecutionReport:
        report = write(execution, staged, diagnostics, scratch, budget)
        ready.wait(timeout=10)
        return report

    monkeypatch.setattr(type(plan), "write_staged", wait_before_publish)
    with ThreadPoolExecutor(2) as pool:
        results = [pool.submit(plan.run) for _ in range(2)]
        failures = [future.exception() for future in results]
    assert sum(failure is None for failure in failures) == 1
    assert any(isinstance(failure, FileExistsError) for failure in failures)
    assert pl.read_parquet(output)["id"].to_list() == [0, 2, 4]
    assert keys(read_events(error)) == Counter([(1, "A", "X"), (1, "A", "Y"), (3, "B", "X")])
    assert set(tmp_path.iterdir()) == {source, output, error}


def test_reject_checks_lineage_at_compile(tmp_path: Path) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output.parquet"
    input(source, [0, 1])
    with pytest.raises(StepValidationError, match="row_preserving=False"):
        build_pipeline(source, output, registry=make_registry(row_preserving=False)).compile()


@pytest.mark.parametrize("with_errors", [False, True])
@pytest.mark.parametrize("native", [False, True])
def test_explain_reject_reports_checkpoint_io_without_execution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, with_errors: bool, native: bool
) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "out.parquet"
    error = tmp_path / "errors.ndjson" if with_errors else None
    input(source, [0, 1, 2, 3, 4])
    pipeline = build_pipeline(source, output, error)
    plan = pipeline.compile_native() if native else pipeline.build_plan()
    execute = Mock(side_effect=AssertionError("explain must not execute a Polars query"))
    for method in ("collect", "sink_parquet", "sink_ndjson"):
        monkeypatch.setattr(pl.LazyFrame, method, execute)
    explanation = plan.explain()
    if native:
        assert "Planned logical I/O" in explanation
        assert "After step 'A', write Parquet checkpoint native-step-0.parquet" in explanation
        assert "Read native-step-0.parquet for the next step" in explanation
        assert "native-step-1.parquet" not in explanation
        assert any(
            line.startswith("Parquet sink: ") and output.name in line
            for line in explanation.splitlines()
        )
        assert ("NDJSON diagnostics: " in explanation) is with_errors
        execute.assert_not_called()
        assert set(tmp_path.iterdir()) == {source}
        return
    assert f"Parquet scan: {source}" in explanation
    assert "Planned logical I/O" in explanation
    assert f"Write Parquet result sink {output}" in explanation
    for number, step in enumerate(("A", "B")):
        name = f"step-{number}.parquet"
        assert f"Evaluate step {step!r}" in explanation
        assert f"Write Parquet checkpoint {name}" in explanation
        assert f"Read {name} for counts and null-mask validation" in explanation
        assert f"Read {name} for valid rows" in explanation
        assert (f"Read {name} for diagnostics" in explanation) is with_errors
        assert (f"Write Parquet error fragment step-{number}-errors.parquet" in explanation) is (
            with_errors
        )
    assert ("Read and concatenate Parquet error fragments" in explanation) is with_errors
    assert ("Write ndjson error sink" in explanation) is with_errors
    execute.assert_not_called()
    assert set(tmp_path.iterdir()) == {source}


def test_free_case_variant_targets_follow_directory_semantics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "in.parquet"
    output, error = tmp_path / "Result.parquet", tmp_path / "result.parquet"
    input(source, [0, 1, 2, 3, 4])
    marker = tmp_path / "CaseProbe"
    marker.touch()
    case_insensitive = (tmp_path / "caseprobe").exists()
    marker.unlink()
    print(f"Test directory case-insensitive: {case_insensitive}")

    assert not output.exists()
    assert not error.exists()
    plan = build_pipeline(source, output, error).compile()
    plan.explain()
    assert set(tmp_path.iterdir()) == {source}
    if case_insensitive:
        stage = Mock(side_effect=AssertionError("staging must not start"))
        monkeypatch.setattr(ExecutionPlan, "stage", stage)
        with pytest.raises(ValueError, match="source, result and error sink"):
            plan.run()
        stage.assert_not_called()
        assert not output.exists()
        assert not error.exists()
        assert set(tmp_path.iterdir()) == {source}
    else:
        report = plan.run()
        assert report.error_file == error
        assert pl.read_parquet(output)["id"].to_list() == [0, 2, 4]
        assert keys(read_events(error)) == Counter([(1, "A", "X"), (1, "A", "Y"), (3, "B", "X")])
        assert not output.samefile(error)


def publish_child(source: Path, output: Path, channel: Pipe, *, hold: bool) -> None:
    # The atomic commit is reached after the real lock and version check.
    def pause_replace(staged: Path, target: Path, replace: bool) -> None:
        assert replace
        channel.send("acquired")
        if not channel.poll(20) or channel.recv() != "publish":
            raise RuntimeError("parent did not permit publication")
        commit_staged_file(staged, target, replace)

    @contextmanager
    def competing_lock(directory: Path) -> Iterator[None]:
        channel.send("trying")
        with publication_lock(directory):
            yield

    hook = (
        patch.object(filesystem, "commit_staged_file", pause_replace)
        if hold
        else patch.object(filesystem, "publication_lock", competing_lock)
    )
    with channel, hook:
        try:
            build_pipeline(source, output, overwrite=True).build_plan().run()
        except FileExistsError:
            channel.send("conflict")
        else:
            channel.send("published")


def receive(channel: Pipe, expected: str) -> None:
    assert channel.poll(30), f"child did not signal {expected!r}"
    assert channel.recv() == expected


@pytest.mark.parametrize("kill_writer", [False, True], ids=["live-conflict", "hard-kill"])
def test_overwrite_lock_across_processes(tmp_path: Path, kill_writer: bool) -> None:
    first, second, output = (
        tmp_path / name for name in ("first.parquet", "second.parquet", "out.parquet")
    )
    input(first, [0])
    input(second, [2])
    original = b"existing output"
    output.write_bytes(original)
    context = get_context("spawn")
    owner_parent, owner_child = context.Pipe()
    other_parent, other_child = context.Pipe()
    owner = context.Process(
        target=publish_child, args=(first, output, owner_child), kwargs={"hold": True}
    )
    other = context.Process(
        target=publish_child, args=(second, output, other_child), kwargs={"hold": False}
    )
    with owner_parent, owner_child, other_parent, other_child:
        owner.start()
        owner_child.close()
        try:
            receive(owner_parent, "acquired")
            assert output.read_bytes() == original
            if kill_writer:
                owner.kill()
                owner.join(10)
                assert owner.exitcode not in (0, None)
            other.start()
            other_child.close()
            receive(other_parent, "trying")
            if kill_writer:
                receive(other_parent, "published")
            else:
                assert output.read_bytes() == original
                owner_parent.send("publish")
                receive(owner_parent, "published")
                receive(other_parent, "conflict")
            other.join(10)
            assert other.exitcode == 0
        finally:
            for process in (owner, other):
                if process.is_alive():
                    process.kill()
                if process.pid is not None:
                    process.join(10)
                process.close()
    assert pl.read_parquet(output)["id"].to_list() == ([2] if kill_writer else [0])

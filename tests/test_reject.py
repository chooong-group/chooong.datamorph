import errno
import json
import os
from collections import Counter
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from typing import Literal
from unittest.mock import Mock

import polars as pl
import pytest
from polars.exceptions import PolarsError
from pydantic import BaseModel

from chooong.datamorph import (
    ExecutionPlan,
    ExecutionReport,
    PartialPublicationError,
    Pipeline,
    PipelineConfig,
)
from chooong.datamorph._reject import _Diagnostics
from chooong.datamorph.plugins import (
    PLUGIN_API_VERSION,
    ExpressionPlugin,
    ExpressionResult,
    IssueRule,
    PluginBackend,
    PluginExecutionError,
    PluginKind,
    PluginManifest,
    PluginRegistry,
    StepValidationError,
)


class _Params(BaseModel):
    duplicate_x: bool = False
    null_mask: bool = False
    broken_raw: bool = False


def _first(inputs: Mapping[str, pl.Expr], params: _Params) -> ExpressionResult:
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


def _second(inputs: Mapping[str, pl.Expr], params: _Params) -> ExpressionResult:
    value = inputs["value"]
    return ExpressionResult(
        pl.lit("second"), (IssueRule(value == "late", "X", "late check", "value"),)
    )


def _registry(*, row_preserving: bool = True) -> PluginRegistry:
    first = PluginManifest(
        "test.first",
        PLUGIN_API_VERSION,
        PluginKind.EXPRESSION,
        PluginBackend.POLARS,
        _Params,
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
        _Params,
        ("value",),
        streamable=True,
        deterministic=True,
        row_preserving=True,
        emits_issues=True,
    )
    return PluginRegistry([ExpressionPlugin(first, _first), ExpressionPlugin(second, _second)])


def _input(path: Path, rows: list[int], *, raw: str = "first") -> None:
    pl.DataFrame(
        {
            "id": rows,
            "value": [raw if i % 5 == 1 else "initial" for i in rows],
            "__datamorph_issue_0": ["late" if i % 5 in (1, 3) else "pass" for i in rows],
        },
        schema={"id": pl.Int64, "value": pl.String, "__datamorph_issue_0": pl.String},
    ).write_parquet(path, row_group_size=2)


def _pipeline(
    source: Path,
    output: Path,
    error: Path | None = None,
    *,
    params: _Params = _Params(),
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
    return Pipeline(config, registry if registry is not None else _registry())


_Event = tuple[int, str, str]
_ERROR_SCHEMA = pl.Schema(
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


def _read_events(path: Path) -> pl.DataFrame:
    if path.suffix == ".parquet":
        frame = pl.read_parquet(path)
        assert frame.schema == _ERROR_SCHEMA
        return frame
    lines = path.read_text(encoding="utf-8").splitlines()
    events = [json.loads(line) for line in lines]
    assert all(
        event.keys() == _ERROR_SCHEMA.keys() and type(event["record_index"]) is int
        for event in events
    )
    return pl.DataFrame(events, schema=_ERROR_SCHEMA)


def _keys(events: pl.DataFrame) -> Counter[_Event]:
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
    events: list[_Event],
) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output.parquet"
    error = tmp_path / f"errors.{sink}" if sink is not None else None
    _input(source, ids)
    plan = _pipeline(source, output, error).compile()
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
        actual = _read_events(error)
        assert _keys(actual) == Counter(events)
        assert actual["raw_value"].null_count() == actual.height
        if sink == "ndjson" and not events:
            assert error.read_bytes() == b""


def test_reject_parallel_and_repeated_codes(tmp_path: Path) -> None:
    source = tmp_path / "input.parquet"
    repeats = 1_003
    _input(source, list(range(5 * repeats)))
    planned = [
        _pipeline(
            source,
            tmp_path / f"output-{i}.parquet",
            tmp_path / f"errors-{i}.parquet",
            params=_Params(duplicate_x=True),
        ).compile()
        for i in range(2)
    ]
    expected: Counter[_Event] = Counter()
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
            assert _keys(_read_events(report.error_file)) == expected
            assert pl.read_parquet(report.output_file)["id"].to_list() == [
                i for i in range(5 * repeats) if i % 5 in (0, 2, 4)
            ]


@pytest.mark.parametrize("sink", ["ndjson", "parquet"])
def test_reject_opt_in_read_before_overwrite_and_cap_raw(tmp_path: Path, sink: str) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output.parquet"
    error = tmp_path / f"errors.{sink}"
    raw = "first" + "🧪" * 512
    _input(source, [0, 1, 2, 3, 4], raw=raw)
    _pipeline(source, output, error, raw=True).compile().run()
    actual = _read_events(error).sort("record_index", "code")
    assert actual["raw_value"].to_list() == [raw[:256], None, None]
    assert actual["field"].to_list() == ["value", None, "value"]
    assert actual["message"].to_list() == ["first check", "second check", "late check"]
    assert actual["plugin"].to_list() == ["test.first", "test.first", "test.second"]


def test_counts_only_does_not_evaluate_opted_in_raw_expression(tmp_path: Path) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output.parquet"
    _input(source, [0, 1, 2, 3, 4])
    counts = _pipeline(source, output, raw=True, params=_Params(broken_raw=True)).compile().run()
    assert counts == ExecutionReport(5, 3, 2, 3, {"X": 2, "Y": 1}, output, None)


@pytest.mark.parametrize("sink", ["ndjson", "parquet"])
def test_empty_diagnostics_when_no_rules_are_configured(tmp_path: Path, sink: str) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output.parquet"
    error = tmp_path / f"errors.{sink}"
    _input(source, [0, 1, 2])
    original = _pipeline(source, output, error)
    config = PipelineConfig.model_validate({**original.config.model_dump(), "steps": []})
    assert Pipeline(config).compile().run() == ExecutionReport(3, 3, 0, 0, {}, output, error)
    assert pl.read_parquet(output).equals(pl.read_parquet(source))
    assert _read_events(error).is_empty()


def test_mask_null_wins_over_true_and_leaves_existing_targets(tmp_path: Path) -> None:
    source, output, error = (
        tmp_path / name for name in ("in.parquet", "out.parquet", "err.ndjson")
    )
    _input(source, [0, 1])
    output.write_bytes(b"existing output")
    error.write_bytes(b"existing error")
    plan = _pipeline(
        source, output, error, params=_Params(null_mask=True), overwrite=True
    ).compile()
    with pytest.raises(PluginExecutionError, match=r"'A'.*'test.first'.*'Y'.*null mask"):
        plan.run()
    assert output.read_bytes() == b"existing output"
    assert error.read_bytes() == b"existing error"
    assert set(tmp_path.iterdir()) == {source, output, error}


@pytest.mark.parametrize("alias", ["same", "relative", "symlink", "hardlink"])
@pytest.mark.parametrize("target", ["source", "output"])
def test_error_paths_cannot_alias(tmp_path: Path, alias: str, target: str) -> None:
    source, output, error = (
        tmp_path / name for name in ("in.parquet", "out.parquet", "error.parquet")
    )
    _input(source, [0, 1])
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
        _pipeline(source, output, error, overwrite=True).compile()
    assert output.read_bytes() == b"existing output"
    assert pl.read_parquet(source)["id"].to_list() == [0, 1]


def test_error_target_occupied_before_staging(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, output, error = (
        tmp_path / name for name in ("in.parquet", "out.parquet", "err.ndjson")
    )
    _input(source, [0, 1])
    plan = _pipeline(source, output, error).compile()
    error.write_bytes(b"existing error")
    stage = Mock(side_effect=AssertionError("staging must not start"))
    monkeypatch.setattr("chooong.datamorph._engine.TemporaryDirectory", stage)
    with pytest.raises(FileExistsError) as exc:
        plan.run()
    assert exc.value.filename == error
    stage.assert_not_called()
    assert error.read_bytes() == b"existing error"
    assert not output.exists()


def test_error_writer_failure_leaves_existing_targets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, output, error = (
        tmp_path / name for name in ("in.parquet", "out.parquet", "err.ndjson")
    )
    _input(source, [0, 1])
    output.write_bytes(b"existing output")
    error.write_bytes(b"existing error")
    sink = pl.LazyFrame.sink_ndjson

    def fail_write(frame: pl.LazyFrame, path: Path, *, engine: Literal["streaming"]) -> None:
        path.mkdir()
        sink(frame, path, engine=engine)

    monkeypatch.setattr(pl.LazyFrame, "sink_ndjson", fail_write)
    with pytest.raises((OSError, PolarsError)):
        _pipeline(source, output, error, overwrite=True).compile().run()
    assert output.read_bytes() == b"existing output"
    assert error.read_bytes() == b"existing error"
    assert set(tmp_path.iterdir()) == {source, output, error}


def test_second_publication_race_keeps_both_actual_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, output, error = (
        tmp_path / name for name in ("in.parquet", "out.parquet", "err.parquet")
    )
    _input(source, [0, 1])
    plan = _pipeline(source, output, error).compile()
    link = os.link

    def commit(staged: Path, target: Path) -> None:
        if target == output:
            # Both private writers have closed when the first link starts.
            events = next(tmp_path.glob(".datamorph-*/errors.parquet"))
            assert len(_keys(_read_events(events))) == 2
            error.write_bytes(b"racing writer")
        link(staged, target)

    monkeypatch.setattr(os, "link", commit)
    with pytest.raises(PartialPublicationError) as exc:
        plan.run()
    assert exc.value.output_file == output
    assert exc.value.error_file == error
    assert isinstance(exc.value.__cause__, FileExistsError)
    assert exc.value.__cause__.errno == errno.EEXIST
    assert pl.read_parquet(output)["id"].to_list() == [0]
    assert error.read_bytes() == b"racing writer"
    assert set(tmp_path.iterdir()) == {source, output, error}


def test_concurrent_overwrites_do_not_replace_another_runs_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, output, error = (
        tmp_path / name for name in ("in.parquet", "out.parquet", "err.ndjson")
    )
    _input(source, [0, 1, 2, 3, 4])
    output.write_bytes(b"existing output")
    error.write_bytes(b"existing error")
    plan = _pipeline(source, output, error, overwrite=True).compile()
    write = type(plan)._write
    ready = Barrier(2)

    def wait_before_publish(
        execution: ExecutionPlan, staged: Path, diagnostics: _Diagnostics | None
    ) -> ExecutionReport:
        report = write(execution, staged, diagnostics)
        ready.wait(timeout=10)
        return report

    monkeypatch.setattr(type(plan), "_write", wait_before_publish)
    with ThreadPoolExecutor(2) as pool:
        results = [pool.submit(plan.run) for _ in range(2)]
        failures = [future.exception() for future in results]
    assert sum(failure is None for failure in failures) == 1
    assert any(isinstance(failure, FileExistsError) for failure in failures)
    assert pl.read_parquet(output)["id"].to_list() == [0, 2, 4]
    assert _keys(_read_events(error)) == Counter([(1, "A", "X"), (1, "A", "Y"), (3, "B", "X")])
    assert set(tmp_path.iterdir()) == {source, output, error}


def test_reject_checks_lineage_at_compile(tmp_path: Path) -> None:
    source, output = tmp_path / "input.parquet", tmp_path / "output.parquet"
    _input(source, [0, 1])
    with pytest.raises(StepValidationError, match="row_preserving=False"):
        _pipeline(source, output, registry=_registry(row_preserving=False)).compile()

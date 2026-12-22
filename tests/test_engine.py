from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from unittest.mock import Mock

import polars as pl
import pytest
from polars.io.partition import FileProviderArgs
from pydantic import BaseModel, Field, ValidationError

from chooong.datamorph import (
    DataMorphIOError,
    ExecutionPlan,
    ExecutionReport,
    NativeExecutionPlan,
    Pipeline,
    PipelineAbort,
    PipelineConfig,
    SourceChangedError,
)
from chooong.datamorph.adapters import filesystem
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
    Step,
    StepValidationError,
)
from chooong.datamorph.rust import commit_staged_file


def config(
    source: Path,
    sink: Path,
    *,
    output: str = "menge",
    dtype: str = "Int64",
    strict: bool = True,
    overwrite: bool = False,
) -> PipelineConfig:
    return PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": str(source)},
            "steps": [
                {
                    "id": "trim",
                    "plugin": "core.text.strip",
                    "inputs": {"value": "menge"},
                    "output": "menge",
                },
                {
                    "id": "parse",
                    "plugin": "core.cast",
                    "inputs": {"value": "menge"},
                    "output": output,
                    "params": {"dtype": dtype, "strict": strict},
                },
            ],
            "sink": {"format": "parquet", "path": str(sink), "overwrite": overwrite},
        }
    )


@pytest.mark.parametrize("output", ["menge", "parsed"])
@pytest.mark.parametrize("native", [False, True])
def test_json_pipeline_preserves_order_values_and_names(
    tmp_path: Path, output: str, native: bool
) -> None:
    source, sink = tmp_path / "input[1].parquet", tmp_path / "output.parquet"
    original = pl.DataFrame(
        {"^id$": [3, 1, 2], "menge": [" 42 ", " -7 ", None], "__datamorph_issue_0": [8, 9, 0]}
    )
    original.write_parquet(source)
    raw = config(source, sink, output=output).model_dump_json()
    pipeline = Pipeline(PipelineConfig.model_validate_json(raw))
    plan = pipeline.compile_native() if native else pipeline.compile()
    explanation = plan.explain()
    assert all(text in explanation for text in ("scan", "trim", "parse", "streaming", "sink"))
    assert "abort on issue" in explanation
    assert "checkpoint" not in explanation.replace(str(tmp_path), "")
    assert set(tmp_path.iterdir()) == {source}

    report = plan.run()

    expected = original.with_columns(
        pl.Series("menge", ["42", "-7", None]),
    ).with_columns(pl.Series(output, [42, -7, None], dtype=pl.Int64))
    actual = pl.read_parquet(sink)
    assert actual.schema == expected.schema
    assert actual.equals(expected)
    assert report.output_file.samefile(sink)
    assert report == ExecutionReport(3, 3, 0, 0, {}, report.output_file, None)
    assert set(tmp_path.iterdir()) == {source, sink}


def test_empty_parquet_preserves_compiled_schema(tmp_path: Path) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "empty.parquet"
    pl.DataFrame(schema={"id": pl.UInt64, "menge": pl.String}).write_parquet(source)
    report = Pipeline(config(source, sink)).compile().run()
    actual = pl.read_parquet(sink)
    assert actual.is_empty()
    assert actual.schema == pl.Schema({"id": pl.UInt64, "menge": pl.Int64})
    assert report == ExecutionReport(0, 0, 0, 0, {}, sink, None)


def test_native_python_plan_is_reusable_and_keeps_its_source_snapshot(tmp_path: Path) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pl.DataFrame({"menge": [" 2 ", "-7", None]}).write_parquet(source)
    pipeline = Pipeline(config(source, sink, overwrite=True))
    plan = pipeline.compile_native()
    assert isinstance(plan, NativeExecutionPlan)
    assert plan.output_schema == pipeline.compile().output_schema == pl.Schema({"menge": pl.Int64})
    explanation = plan.explain()
    assert "Mode: native Rust, streaming bounded batches" in explanation
    assert "checkpoint" not in explanation.replace(str(tmp_path), "")
    sink_line = next(line for line in explanation.splitlines() if line.startswith("Parquet sink: "))
    described_sink = Path(
        sink_line.removeprefix("Parquet sink: ").removesuffix(" (overwrite=true)")
    )
    assert described_sink.parent.samefile(sink.parent)
    assert described_sink.name == sink.name
    assert set(tmp_path.iterdir()) == {source}

    for _ in range(2):
        report = plan.run()
        assert report.output_file.samefile(sink)
        assert report == ExecutionReport(3, 3, 0, 0, {}, report.output_file, None)
        assert pl.read_parquet(sink)["menge"].to_list() == [2, -7, None]
    previous = sink.read_bytes()
    pl.DataFrame({"menge": ["9"]}).write_parquet(source)
    with pytest.raises(SourceChangedError, match="source changed after compile"):
        plan.run()
    assert sink.read_bytes() == previous


def test_native_python_plan_reports_rule_failure_without_publishing(tmp_path: Path) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pl.DataFrame({"menge": [" 2 ", "private-invalid-amount"]}).write_parquet(source)
    pipeline = Pipeline(config(source, sink))
    with pytest.raises(PipelineAbort) as error:
        pipeline.compile_native().run()
    failure = error.value
    assert (failure.code, failure.step_id, failure.plugin_id, failure.field) == (
        "CAST_INVALID",
        "parse",
        "core.cast",
        "menge",
    )
    assert failure.record_index == 1
    assert "private-invalid-amount" not in str(failure)
    assert set(tmp_path.iterdir()) == {source}


def test_native_python_plan_preserves_replacement_and_cross_batch_expression(
    tmp_path: Path,
) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pl.DataFrame({"menge": ["2", "7", "9", "11"]}).write_parquet(source, row_group_size=1)

    bindings = 0
    builds = 0

    def default_offset() -> int:
        nonlocal bindings
        bindings += 1
        return 1

    class Params(BaseModel):
        offset: int = Field(default_factory=default_offset)

    def build(inputs: Mapping[str, pl.Expr], params: Params) -> ExpressionResult:
        nonlocal builds
        builds += 1
        return ExpressionResult(inputs["value"].shift(params.offset))

    replacement = ExpressionPlugin(
        PluginManifest(
            name="core.text.strip",
            api_version=PLUGIN_API_VERSION,
            kind=PluginKind.EXPRESSION,
            backend=PluginBackend.POLARS,
            params_model=Params,
            input_roles=("value",),
            streamable=True,
            deterministic=True,
            row_preserving=True,
            emits_issues=False,
        ),
        build,
    )
    core = PluginRegistry.with_core().registered_plugins
    registry = PluginRegistry(
        replacement if name == "core.text.strip" else plugin for name, plugin in core.items()
    )
    cfg = config(source, sink, overwrite=True)
    pipeline = Pipeline(cfg, registry)
    plan = pipeline.compile_native()
    assert "complete-table processing" in plan.explain()
    assert bindings == 1
    assert builds == 1
    report = pipeline.compile().run()
    assert bindings == 2
    assert builds == 2
    assert pl.read_parquet(report.output_file)["menge"].to_list() == [None, 2, 7, 9]
    assert pl.read_parquet(plan.run().output_file)["menge"].to_list() == [None, 2, 7, 9]


@pytest.mark.parametrize(
    ("bad", "valid_rows", "existing"),
    [("   ", 0, False), ("12x", 131_072, False), ("9223372036854775808", 131_072, True)],
)
def test_abort_checks_final_group_and_preserves_target(
    tmp_path: Path, bad: str, valid_rows: int, existing: bool
) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pl.DataFrame({"menge": [" 1 "] * valid_rows + [bad]}).write_parquet(
        source, row_group_size=16_384
    )
    before = None
    if existing:
        pl.DataFrame({"unrelated": [10]}).write_parquet(sink)
        before = sink.read_bytes()

    with pytest.raises(PipelineAbort) as error:
        Pipeline(config(source, sink, overwrite=existing)).compile().run()

    exc = error.value
    assert (exc.code, exc.step_id, exc.plugin_id, exc.field) == (
        "CAST_INVALID",
        "parse",
        "core.cast",
        "menge",
    )
    if before is None:
        assert set(tmp_path.iterdir()) == {source}
    else:
        assert set(tmp_path.iterdir()) == {source, sink}
        assert sink.read_bytes() == before


def test_tolerant_replace_and_reuse(tmp_path: Path) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pl.DataFrame({"menge": [" 1 2 ", "   ", " 2", None]}).write_parquet(source)
    pl.DataFrame({"id": [1]}).write_parquet(sink)
    plan = Pipeline(config(source, sink, strict=False, overwrite=True)).compile()

    assert plan.run() == ExecutionReport(4, 4, 0, 0, {}, sink, None)
    assert pl.read_parquet(sink)["menge"].to_list() == [None, None, 2, None]

    assert plan.run() == ExecutionReport(4, 4, 0, 0, {}, sink, None)
    before = sink.read_bytes()
    pl.DataFrame({"menge": ["-3", "7"]}).write_parquet(source)
    with pytest.raises(RuntimeError, match="source changed after compile"):
        plan.run()
    assert sink.read_bytes() == before


def test_late_native_partition_cannot_recreate_stage_after_abort(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pl.DataFrame({"menge": ["1", "12x"]}).write_parquet(source)
    pl.DataFrame({"old": [9]}).write_parquet(sink)
    before = sink.read_bytes()
    partition = Mock(wraps=pl.PartitionBy)
    monkeypatch.setattr(pl, "PartitionBy", partition)
    with pytest.raises(PipelineAbort, match="CAST_INVALID"):
        Pipeline(config(source, sink, overwrite=True)).build_plan().run()

    partition.assert_called_once()
    call = partition.call_args
    assert call is not None
    target = call.kwargs["file_path_provider"](
        FileProviderArgs(index_in_partition=0, partition_keys=pl.DataFrame({"key": [0]}))
    )
    # Model a valid partition that reaches the file-opening boundary late.
    # A path lets the partition sink recreate its parent after cleanup.
    if isinstance(target, (str, Path)):
        late = Path(call.args[0]) / target
        late.parent.mkdir(parents=True, exist_ok=True)
        late.write_bytes(b"PAR1")
    else:
        with pytest.raises(ValueError, match="closed"):
            target.write(b"PAR1")
    assert sink.read_bytes() == before
    assert set(tmp_path.iterdir()) == {source, sink}


@pytest.mark.parametrize("format", ["parquet", "csv", "ndjson"])
def test_unsupported_config_options(tmp_path: Path, format: str) -> None:
    with pytest.raises(ValidationError) as error:
        PipelineConfig.model_validate(
            {
                "schema_version": 2,
                "source": {"format": format, "path": "s3://bucket/input.parquet"},
                "steps": [],
                "sink": {"format": "parquet", "path": tmp_path / "x.parquet", "glob": True},
                "error_handling": {"action": "ignore"},
            }
        )
    locations = {
        ("schema_version",),
        ("source", format, "path"),
        ("sink", "parquet", "glob"),
        ("error_handling", "action"),
    }
    if format != "parquet":
        locations.add(("source", format, "schema"))
    assert {item["loc"] for item in error.value.errors()} == locations


@pytest.mark.parametrize("native", [False, True])
def test_duplicate_ids_and_schema_after_each_step(tmp_path: Path, native: bool) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pl.DataFrame({"menge": [" 1 "]}).write_parquet(source)
    original = config(source, sink)
    trim, parse = original.steps
    raw = original.model_dump()
    raw["steps"] = (trim, trim)
    with pytest.raises(ValidationError, match="duplicate step ID 'trim'"):
        PipelineConfig.model_validate(raw)

    raw["steps"] = (parse, trim)
    pipeline = Pipeline(PipelineConfig.model_validate(raw))
    with pytest.raises(StepValidationError, match=r"'trim'.*requires String, got Int64"):
        (pipeline.compile_native if native else pipeline.compile)()
    assert not sink.exists()


@pytest.mark.parametrize("native", [False, True])
def test_compile_rejects_missing_column_and_unknown_dtype(tmp_path: Path, native: bool) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pl.DataFrame({"id": [1]}).write_parquet(source)
    pipeline = Pipeline(config(source, sink))
    with pytest.raises(StepValidationError, match=r"'trim'.*missing input column 'menge'"):
        (pipeline.compile_native if native else pipeline.compile)()
    pl.DataFrame({"menge": ["1"]}).write_parquet(source)
    pipeline = Pipeline(config(source, sink, dtype="Integer"))
    with pytest.raises(StepValidationError, match=r"'parse'.*dtype:.*unsupported dtype"):
        (pipeline.compile_native if native else pipeline.compile)()
    assert not sink.exists()


@pytest.mark.parametrize("alias", ["relative", "symlink", "hardlink"])
@pytest.mark.parametrize("native", [False, True])
def test_input_path_aliases_cannot_be_targets(tmp_path: Path, alias: str, native: bool) -> None:
    source = tmp_path / "input.parquet"
    pl.DataFrame({"menge": ["1"]}).write_parquet(source)
    sink = tmp_path / "alias.parquet"
    if alias == "relative":
        sink = tmp_path / ".." / tmp_path.name / source.name
    elif alias == "symlink":
        sink.symlink_to(source)
    else:
        sink.hardlink_to(source)
    pipeline = Pipeline(config(source, sink, overwrite=True))
    with pytest.raises(ValueError, match="source and sink must designate different files"):
        (pipeline.compile_native if native else pipeline.compile)()


def test_racing_no_clobber_publication(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    sources = [tmp_path / f"source_{value}.parquet" for value in (1, 2)]
    sink = tmp_path / "output.parquet"
    for value, source in enumerate(sources, start=1):
        pl.DataFrame({"menge": [str(value)]}).write_parquet(source)
    plans = [Pipeline(config(source, sink)).build_plan() for source in sources]
    ready = Barrier(2)

    def commit(source: Path, target: Path, replace: bool) -> None:
        ready.wait(timeout=10)
        assert not replace
        commit_staged_file(source, target, replace)

    monkeypatch.setattr(filesystem, "commit_staged_file", commit)
    with ThreadPoolExecutor(2) as pool:
        results = [pool.submit(plan.run) for plan in plans]
        winners = [index for index, result in enumerate(results) if result.exception() is None]
        assert len(winners) == 1
        winner = winners[0]
        assert isinstance(results[1 - winner].exception(), FileExistsError)
        assert pl.read_parquet(sink)["menge"].to_list() == [winner + 1]
    assert set(tmp_path.iterdir()) == {*sources, sink}


@pytest.mark.parametrize("dangling", [False, True], ids=["file", "dangling-symlink"])
def test_occupied_target_fails_before_staging(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, dangling: bool
) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pl.DataFrame({"menge": [" 1 "]}).write_parquet(source)
    plan = Pipeline(config(source, sink)).build_plan()
    missing = tmp_path / "missing.parquet"
    if dangling:
        try:
            sink.symlink_to(missing)
        except (NotImplementedError, PermissionError):
            pytest.skip("symlink creation is unavailable")
    else:
        sink.write_bytes(b"existing target")
    original_link = sink.readlink() if dangling else None

    stage = Mock(side_effect=AssertionError("staging must not start"))
    write = Mock(side_effect=AssertionError("writing must not start"))
    monkeypatch.setattr("chooong.datamorph.pipeline.TemporaryDirectory", stage)
    monkeypatch.setattr(ExecutionPlan, "write_checked", write)
    with pytest.raises(FileExistsError) as error:
        plan.run()
    assert error.value.filename == sink
    stage.assert_not_called()
    write.assert_not_called()
    if dangling:
        assert sink.readlink() == original_link
        assert not missing.exists()
    else:
        assert sink.read_bytes() == b"existing target"


def test_parallel_valid_and_invalid_plans_are_isolated(tmp_path: Path) -> None:
    good, bad = tmp_path / "good.parquet", tmp_path / "bad.parquet"
    target, rejected = tmp_path / "target.parquet", tmp_path / "rejected.parquet"
    pl.DataFrame({"menge": [" 5 "]}).write_parquet(good)
    pl.DataFrame({"menge": ["x"]}).write_parquet(bad)
    ok, abort = (
        Pipeline(config(src, dst)).compile() for src, dst in [(good, target), (bad, rejected)]
    )
    start = Barrier(2)

    with ThreadPoolExecutor(2) as pool:

        def run(plan: ExecutionPlan) -> ExecutionReport:
            start.wait(timeout=10)
            return plan.run()

        result = pool.submit(run, ok)
        failure = pool.submit(run, abort)
        assert result.result().output_rows == 1
        with pytest.raises(PipelineAbort, match="CAST_INVALID"):
            failure.result()
    assert pl.read_parquet(target)["menge"].to_list() == [5]
    assert set(tmp_path.iterdir()) == {good, bad, target}


def test_native_sink_failure_cleans_stage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pl.DataFrame({"menge": ["1"]}).write_parquet(source)
    pl.DataFrame({"other": [9]}).write_parquet(sink)
    before = sink.read_bytes()

    def obstructed_stage(*, prefix: str, dir: Path) -> TemporaryDirectory[str]:
        directory = TemporaryDirectory(prefix=prefix, dir=dir)
        (Path(directory.name) / "output.parquet").mkdir()
        return directory

    plan = Pipeline(config(source, sink, overwrite=True)).build_plan()
    monkeypatch.setattr("chooong.datamorph.pipeline.TemporaryDirectory", obstructed_stage)
    with pytest.raises(DataMorphIOError):
        plan.run()
    assert sink.read_bytes() == before
    assert set(tmp_path.iterdir()) == {source, sink}


@pytest.mark.parametrize("mode", ["native", "invalid_mask", "build_error", "backend"])
def test_engine_uses_resolved_plugin_contract(tmp_path: Path, mode: str) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pl.DataFrame({"menge": [1, 2]}).write_parquet(source)

    class Params(BaseModel):
        pass

    def build(inputs: Mapping[str, pl.Expr], params: Params) -> ExpressionResult:
        value = inputs["amount"]
        if mode == "build_error":
            raise RuntimeError("failed in plugin")
        mask = value if mode == "invalid_mask" else value == 2
        return ExpressionResult(value + 1, (IssueRule(mask, "TEST", "Two", "menge"),))

    custom = ExpressionPlugin(
        PluginManifest(
            name="test.quantity",
            api_version=PLUGIN_API_VERSION,
            kind=PluginKind.EXPRESSION,
            backend=PluginBackend.PYTHON_BATCH if mode == "backend" else PluginBackend.POLARS,
            params_model=Params,
            input_roles=("amount",),
            streamable=True,
            deterministic=True,
            row_preserving=True,
            emits_issues=True,
        ),
        build,
    )
    raw = config(source, sink).model_dump()
    raw["steps"] = (
        Step(id="custom", plugin="test.quantity", inputs={"amount": "menge"}, output="menge"),
    )
    pipeline = Pipeline(PipelineConfig.model_validate(raw), PluginRegistry([custom]))
    if mode == "native":
        with pytest.raises(PipelineAbort, match=r"TEST.*'custom'.*'test.quantity'.*'menge'"):
            pipeline.compile().run()
    elif mode == "build_error":
        with pytest.raises(PluginExecutionError, match="build failed") as failure:
            pipeline.compile()
        assert "failed in plugin" not in str(failure.value)
        assert isinstance(failure.value.__cause__, RuntimeError)
        assert failure.value.context is not None
        assert failure.value.context.plugin_id == "test.quantity"
    elif mode == "invalid_mask":
        with pytest.raises(StepValidationError, match="must have a Boolean mask"):
            pipeline.compile()
    else:
        with pytest.raises(StepValidationError, match="requires a row-preserving"):
            pipeline.compile()
    assert not sink.exists()


@pytest.mark.parametrize(
    ("also_true", "resolve_null"),
    [(False, False), (True, False), (False, True)],
    ids=["null-mask", "true-and-null", "explicitly-resolved"],
)
def test_nullable_external_issue_mask(tmp_path: Path, also_true: bool, resolve_null: bool) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pl.DataFrame({"menge": [1, None]}).write_parquet(source, row_group_size=1)
    pl.DataFrame({"old": [9]}).write_parquet(sink)
    before = sink.read_bytes()

    class Params(BaseModel):
        pass

    def build(inputs: Mapping[str, pl.Expr], params: Params) -> ExpressionResult:
        value = inputs["amount"]
        mask = value < 0
        if resolve_null:
            mask = mask.fill_null(False)
        nullable = IssueRule(mask, "NEGATIVE", "Quantity below zero")
        # Put the true rule first to check that it cannot conceal a later null.
        issues = (IssueRule(value.is_null(), "MISSING", "Quantity absent"), nullable)
        return ExpressionResult(value.fill_null(0) + 1, issues if also_true else (nullable,))

    custom = ExpressionPlugin(
        PluginManifest(
            name="test.nullable",
            api_version=PLUGIN_API_VERSION,
            kind=PluginKind.EXPRESSION,
            backend=PluginBackend.POLARS,
            params_model=Params,
            input_roles=("amount",),
            streamable=True,
            deterministic=True,
            row_preserving=True,
            emits_issues=True,
        ),
        build,
    )
    raw = config(source, sink, overwrite=True).model_dump()
    raw["steps"] = (
        Step(id="check", plugin="test.nullable", inputs={"amount": "menge"}, output="menge"),
    )
    plan = Pipeline(PipelineConfig.model_validate(raw), PluginRegistry([custom])).compile()
    if resolve_null:
        assert plan.run().output_rows == 2
        assert pl.read_parquet(sink)["menge"].to_list() == [2, 1]
    else:
        with pytest.raises(
            PluginExecutionError, match=r"'check'.*'test.nullable'.*'NEGATIVE'.*null"
        ):
            plan.run()
        assert sink.read_bytes() == before
    assert set(tmp_path.iterdir()) == {source, sink}


@pytest.mark.parametrize(("missing_row", "first_step"), [(1, "required"), (2, "parse")])
def test_abort_checks_row_order_before_step_order(
    tmp_path: Path, missing_row: int, first_step: str
) -> None:
    source, sink = tmp_path / "input.parquet", tmp_path / "output.ndjson"
    pl.DataFrame(
        {
            "menge": ["7", "invalid", "9"],
            "other": [None if row == missing_row else row for row in range(3)],
        }
    ).write_parquet(source)
    sink.write_bytes(b"existing output")
    original = config(source, sink, overwrite=True)
    settings = original.model_dump()
    settings["sink"] = {"format": "ndjson", "path": sink, "overwrite": True}
    settings["steps"] = (
        Step(
            id="required",
            plugin="core.validate.required",
            inputs={"value": "other"},
            output="other",
        ),
        *original.steps,
    )
    pipeline = Pipeline(PipelineConfig.model_validate(settings))
    for plan in (pipeline.compile(), pipeline.compile_native()):
        with pytest.raises(PipelineAbort) as error:
            plan.run()
        assert error.value.step_id == first_step
        assert sink.read_bytes() == b"existing output"
        assert set(tmp_path.iterdir()) == {source, sink}

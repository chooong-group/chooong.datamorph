"""Public contract tests using real Polars plans and entry point loading."""

import gc
import os
import re
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from importlib.metadata import Distribution, EntryPoint
from pathlib import Path
from sys import modules
from types import ModuleType
from typing import cast
from weakref import ReferenceType, ref

import polars as pl
import pytest
from pydantic import BaseModel, ConfigDict, ValidationError

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import (
    ENTRY_POINT_GROUP,
    PLUGIN_API_VERSION,
    ExpressionPlugin,
    ExpressionResult,
    IssueRule,
    PipelinePlugin,
    PipelineResult,
    PluginBackend,
    PluginExecutionError,
    PluginKind,
    PluginManifest,
    PluginRegistrationError,
    PluginRegistry,
    ResolvedExpression,
    ResolvedPipeline,
    Step,
    StepValidationError,
)

QUANTITY_ID = "example.quantity"
STEP_JSON = """
{
  "id": "check_quantity",
  "plugin": "example.quantity",
  "inputs": {"actual": "qty", "limit": "max_qty"},
  "output": "qty",
  "params": {"minimum": 0}
}
"""


class QuantityParams(BaseModel):
    # The registry must reject unknown keys even with Pydantic's default extra="ignore".
    model_config = ConfigDict(strict=True)
    minimum: int


def build_quantity(inputs: Mapping[str, pl.Expr], params: QuantityParams) -> ExpressionResult:
    actual = inputs["actual"]
    return ExpressionResult(
        value=actual + 1,
        issues=(
            IssueRule(
                (actual < params.minimum).fill_null(False),
                "BELOW_MIN",
                "Quantity below minimum",
                field=actual.meta.output_name(),
                raw_value=actual,
            ),
            IssueRule(
                (actual > inputs["limit"]).fill_null(False),
                "ABOVE_LIMIT",
                "Quantity above limit",
            ),
        ),
    )


QUANTITY = ExpressionPlugin(
    manifest=PluginManifest(
        name=QUANTITY_ID,
        api_version=PLUGIN_API_VERSION,
        kind=PluginKind.EXPRESSION,
        backend=PluginBackend.POLARS,
        params_model=QuantityParams,
        input_roles=("actual", "limit"),
        streamable=True,
        deterministic=True,
        row_preserving=True,
        emits_issues=True,
    ),
    build=build_quantity,
)


class ProjectionParams(BaseModel):
    columns: list[str]


def project(frame: pl.LazyFrame, params: ProjectionParams) -> PipelineResult:
    return PipelineResult(frame.select(params.columns))


PROJECTION = PipelinePlugin(
    manifest=PluginManifest(
        "example.project",
        PLUGIN_API_VERSION,
        PluginKind.PIPELINE,
        PluginBackend.POLARS,
        ProjectionParams,
        (),
        True,
        True,
        True,
        False,
    ),
    apply=project,
)


def evaluate(registry: PluginRegistry, step: Step) -> dict[str, list[object]]:
    resolved = registry.resolve(step)
    assert isinstance(resolved, ResolvedExpression)
    result = resolved.build()
    below, above = result.issues
    assert (below.code, above.code, below.field) == ("BELOW_MIN", "ABOVE_LIMIT", "qty")
    assert below.raw_value is not None
    source = pl.DataFrame({"qty": [4, -1, None], "max_qty": [4, -2, 5]}).lazy()
    # Build projections together so the value and masks read the same step input.
    return (
        source.select(
            result.value.alias(resolved.output),
            below.invalid.alias(below.code),
            above.invalid.alias(above.code),
            below.raw_value.alias("raw"),
        )
        .collect()
        .to_dict(as_series=False)
    )


def test_json_to_polars_values_and_independent_masks() -> None:
    registry = PluginRegistry([QUANTITY])
    expected = {
        "qty": [5, 0, None],
        "BELOW_MIN": [False, True, False],
        "ABOVE_LIMIT": [False, True, False],
        "raw": [4, -1, None],
    }
    assert evaluate(registry, Step.model_validate_json(STEP_JSON)) == expected
    reversed_roles = STEP_JSON.replace(
        '"actual": "qty", "limit": "max_qty"', '"limit": "max_qty", "actual": "qty"'
    )
    assert evaluate(registry, Step.model_validate_json(reversed_roles)) == expected


def test_repeated_source_and_literal_column_name() -> None:
    registry = PluginRegistry([QUANTITY])
    step = Step(
        id="literal",
        plugin=QUANTITY_ID,
        inputs={"actual": "*", "limit": "*"},
        output="quantity",
        params={"minimum": 0},
    )
    resolved = registry.resolve(step)
    assert isinstance(resolved, ResolvedExpression)
    result = resolved.build()
    source = pl.DataFrame({"*": [3], "another": [99]}).lazy()
    assert source.select(
        result.value.alias(resolved.output), result.issues[1].invalid.alias("above")
    ).collect().rows() == [(4, False)]


def test_pipeline_projection() -> None:
    step = Step.model_validate_json(
        '{"id":"project","plugin":"example.project","params":{"columns":["b","a"]}}'
    )
    resolved = PluginRegistry([PROJECTION]).resolve(step)
    assert isinstance(resolved, ResolvedPipeline)
    result = resolved.apply(pl.DataFrame({"a": [1, 2], "b": ["x", "y"], "c": [0, 0]}).lazy())
    assert isinstance(result, PipelineResult)
    assert isinstance(result.frame, pl.LazyFrame)
    assert result.frame.collect_schema() == pl.Schema({"b": pl.String, "a": pl.Int64})
    assert result.frame.collect().rows() == [("x", 1), ("y", 2)]
    assert result.issues == ()


def test_pipeline_serialization_preserves_omitted_fields() -> None:
    step = Step(id="project", plugin="example.project", params={"columns": ["b", "a"]})
    registry = PluginRegistry([PROJECTION])
    before = registry.resolve(step)
    restored = Step.model_validate_json(step.model_dump_json())
    after = registry.resolve(restored)
    assert isinstance(before, ResolvedPipeline)
    assert isinstance(after, ResolvedPipeline)
    assert after.manifest == PROJECTION.manifest
    source = pl.DataFrame({"a": [1, 2], "b": ["x", "y"], "c": [0, 0]}).lazy()
    assert before.apply(source).frame.collect().equals(after.apply(source).frame.collect())


def test_issue_field_and_raw_value_follow_renamed_source() -> None:
    step = Step(
        id="delivery",
        plugin=QUANTITY_ID,
        inputs={"actual": "liefermenge", "limit": "max_qty"},
        output="adjusted",
        params={"minimum": 0},
    )
    resolved = PluginRegistry([QUANTITY]).resolve(step)
    assert isinstance(resolved, ResolvedExpression)
    below = resolved.build().issues[0]
    assert below.field == "liefermenge"
    assert below.raw_value is not None
    source = pl.DataFrame({"liefermenge": [-1, 4], "max_qty": [0, 4], "qty": [99, 99]})
    assert source.select(below.invalid.alias("invalid"), below.raw_value.alias("raw")).rows() == [
        (True, -1),
        (False, 4),
    ]


@pytest.mark.parametrize(
    ("overrides", "key"),
    [
        ({"id": " "}, "id"),
        ({"plugin": ""}, "plugin"),
        ({"output": ""}, "output"),
        ({"inputs": {"actual": ""}}, "inputs.actual"),
        ({"inputs": {" ": "qty"}}, "inputs"),
        ({"allowed_external_ids": []}, "allowed_external_ids"),
        ({"params": {"minimum": object()}}, "params.minimum"),
    ],
)
def test_structural_errors(overrides: dict[str, object], key: str) -> None:
    data: dict[str, object] = {"id": "check_quantity", "plugin": QUANTITY_ID}
    data.update(overrides)
    with pytest.raises(ValidationError, match=key) as error:
        Step.model_validate(data)
    assert "step " in str(error.value)
    assert "plugin " in str(error.value)


@pytest.mark.parametrize(
    ("overrides", "key"),
    [
        ({"inputs": {"limit": "max_qty", "typo": "qty"}}, "inputs.*actual.*typo"),
        ({"output": None}, "output"),
        ({"params": {"minimum": 0, "typo": 1}}, "params.*typo"),
        ({"params": {"minimum": "0"}}, "params.*minimum"),
        ({"params": {}}, "params.*minimum"),
        ({"plugin": "unknown"}, "unknown plugin"),
    ],
)
def test_plugin_validation(overrides: dict[str, object], key: str) -> None:
    data = Step.model_validate_json(STEP_JSON).model_dump()
    data.update(overrides)
    with pytest.raises(StepValidationError, match=rf"check_quantity.*plugin.*{key}"):
        PluginRegistry([QUANTITY]).resolve(Step.model_validate(data))


@pytest.mark.parametrize("forbidden", ['"inputs":{}', '"output":null'])
def test_pipeline_rejects_expression_fields(forbidden: str) -> None:
    step = Step.model_validate_json(f'{{"id":"p","plugin":"example.project",{forbidden}}}')
    restored = Step.model_validate_json(step.model_dump_json())
    for candidate in (step, restored):
        with pytest.raises(StepValidationError, match="step 'p'.*example.project.*forbid"):
            PluginRegistry([PROJECTION]).resolve(candidate)


@pytest.mark.parametrize(
    ("manifest", "key"),
    [
        (replace(QUANTITY.manifest, name=" "), "manifest.name"),
        (replace(QUANTITY.manifest, api_version=2), "api_version"),
        (replace(QUANTITY.manifest, kind=PluginKind.PIPELINE), "kind"),
        (replace(QUANTITY.manifest, input_roles=("actual", "actual")), "input_roles"),
    ],
)
def test_invalid_manifest(manifest: PluginManifest[QuantityParams], key: str) -> None:
    with pytest.raises(PluginRegistrationError, match=key):
        PluginRegistry([replace(QUANTITY, manifest=manifest)])


def test_missing_apply_and_duplicate_internal_id() -> None:
    with pytest.raises(PluginRegistrationError, match="example.project.*apply"):
        PluginRegistry(
            [
                replace(
                    PROJECTION,
                    apply=cast(Callable[[pl.LazyFrame, ProjectionParams], PipelineResult], None),
                )
            ]
        )
    with pytest.raises(PluginRegistrationError, match="example.quantity.*duplicate"):
        PluginRegistry([QUANTITY, QUANTITY])


def test_registry_resolves_unicode_id_and_preserves_registration_order() -> None:
    plugin_id = "example.数量"
    plugin = replace(QUANTITY, manifest=replace(QUANTITY.manifest, name=plugin_id))
    registry = PluginRegistry([plugin, PROJECTION])
    assert tuple(registry.registered_plugins) == (plugin_id, PROJECTION.manifest.name)
    assert registry.registered_plugins[plugin_id] is plugin
    assert registry.manifest(plugin_id) is plugin.manifest
    step = Step.model_validate_json(STEP_JSON.replace(QUANTITY_ID, plugin_id))
    assert registry.resolve(step).manifest is plugin.manifest


def test_registry_releases_python_plugin_reference_cycles() -> None:
    class Callback:
        registry: PluginRegistry

        def __call__(
            self, inputs: Mapping[str, pl.Expr], params: QuantityParams
        ) -> ExpressionResult:
            return build_quantity(inputs, params)

    def create_cycle() -> ReferenceType[Callback]:
        callback = Callback()
        callback.registry = PluginRegistry([replace(QUANTITY, build=callback)])
        return ref(callback)

    reference = create_cycle()
    gc.collect()
    assert reference() is None


def test_technical_error_preserves_cause() -> None:
    cause = RuntimeError("could not construct expression")

    def fail(inputs: Mapping[str, pl.Expr], params: QuantityParams) -> ExpressionResult:
        raise cause

    registry = PluginRegistry([replace(QUANTITY, build=fail)])
    resolved = registry.resolve(Step.model_validate_json(STEP_JSON))
    assert isinstance(resolved, ResolvedExpression)
    with pytest.raises(
        PluginExecutionError, match="check_quantity.*example.quantity.*build"
    ) as error:
        resolved.build()
    assert error.value.__cause__ is cause


def test_result_contracts() -> None:
    def wrong(inputs: Mapping[str, pl.Expr], params: QuantityParams) -> ExpressionResult:
        return cast(ExpressionResult, PipelineResult(pl.DataFrame().lazy()))

    step = Step.model_validate_json(STEP_JSON)
    silent = replace(QUANTITY, manifest=replace(QUANTITY.manifest, emits_issues=False))
    for plugin, expected in [
        (silent, "emits_issues"),
        (replace(QUANTITY, build=wrong), "ExpressionResult"),
    ]:
        resolved = PluginRegistry([plugin]).resolve(step)
        assert isinstance(resolved, ResolvedExpression)
        with pytest.raises(PluginExecutionError, match=expected):
            resolved.build()

    def maybe_issues(inputs: Mapping[str, pl.Expr], params: QuantityParams) -> ExpressionResult:
        return ExpressionResult(inputs["actual"])

    resolved = PluginRegistry([replace(QUANTITY, build=maybe_issues)]).resolve(step)
    assert isinstance(resolved, ResolvedExpression)
    assert resolved.build().issues == ()


def test_pipeline_wrong_result_preserves_contract_error() -> None:
    def wrong(frame: pl.LazyFrame, params: ProjectionParams) -> PipelineResult:
        return cast(PipelineResult, ExpressionResult(pl.lit(1)))

    resolved = PluginRegistry([replace(PROJECTION, apply=wrong)]).resolve(
        Step(id="project", plugin="example.project", params={"columns": ["qty"]})
    )
    assert isinstance(resolved, ResolvedPipeline)
    with pytest.raises(
        PluginExecutionError, match="project.*example.project.*PipelineResult"
    ) as error:
        resolved.apply(pl.DataFrame({"qty": [4]}).lazy())
    assert isinstance(error.value.__cause__, TypeError)


@pytest.fixture
def entry_points_fixture(monkeypatch: pytest.MonkeyPatch) -> tuple[list[EntryPoint], list[str]]:
    entries: list[EntryPoint] = []
    calls: list[str] = []
    module = ModuleType("datamorph_fixture_plugin")
    vars(module)["plugin"] = QUANTITY
    monkeypatch.setitem(modules, module.__name__, module)
    original_load = EntryPoint.load

    def discover(*, group: str) -> tuple[EntryPoint, ...]:
        assert group == ENTRY_POINT_GROUP
        return tuple(entries)

    def load(entry: EntryPoint) -> object:
        calls.append(entry.name)
        return original_load(entry)

    monkeypatch.setattr("chooong.datamorph.integrations.entry_points.entry_points", discover)
    monkeypatch.setattr(EntryPoint, "load", load)
    return entries, calls


TRUST = {"datamorph-test": "1.0"}


class FixtureDistribution(Distribution):
    def __init__(self, definition: str, package: str, version: str | None) -> None:
        self.definition = definition
        self.package = package
        self.release = version

    @property
    def version(self) -> str:
        if self.release is None:
            raise KeyError("Version")
        return self.release

    def read_text(self, filename: str) -> str | None:
        if filename == "METADATA":
            version = "" if self.release is None else f"Version: {self.release}\n"
            return f"Name: {self.package}\n{version}"
        if filename == "entry_points.txt":
            return self.definition
        return None

    def locate_file(self, path: str | os.PathLike[str]) -> Path:
        return Path(path)


def entry(
    name: str,
    target: str = "datamorph_fixture_plugin:plugin",
    *,
    package: str = "datamorph-test",
    version: str | None = "1.0",
) -> EntryPoint:
    dist = FixtureDistribution(f"[{ENTRY_POINT_GROUP}]\n{name} = {target}\n", package, version)
    return dist.entry_points[name]


def test_discovery_only_loads_approved_entry_and_owns_allowlist(
    entry_points_fixture: tuple[list[EntryPoint], list[str]],
) -> None:
    entries, calls = entry_points_fixture
    entries.extend([entry(QUANTITY_ID), entry("blocked"), entry("blocked")])
    allowed = {QUANTITY_ID}
    assert PluginRegistry().plugin_ids == ()
    assert calls == []
    registry = PluginRegistry(allowed_external_ids=allowed, trusted_distributions=TRUST)
    allowed.clear()
    entries.clear()
    assert calls == [QUANTITY_ID]
    assert registry.plugin_ids == (QUANTITY_ID,)
    resolved = registry.resolve(Step.model_validate_json(STEP_JSON))
    assert resolved.manifest == QUANTITY.manifest
    assert resolved.manifest.backend is PluginBackend.POLARS
    assert resolved.manifest.streamable
    assert resolved.manifest.row_preserving
    assert evaluate(registry, Step.model_validate_json(STEP_JSON))["qty"] == [5, 0, None]


def test_matching_entry_id_is_insufficient_for_in_process_execution(
    entry_points_fixture: tuple[list[EntryPoint], list[str]],
) -> None:
    entries, calls = entry_points_fixture
    entries.append(entry(QUANTITY_ID, package="other-package"))
    with pytest.raises(PluginRegistrationError, match="trusted_distributions"):
        PluginRegistry(allowed_external_ids={QUANTITY_ID})
    assert (
        PluginRegistry(allowed_external_ids={QUANTITY_ID}, trusted_distributions=TRUST).plugin_ids
        == ()
    )
    entries.append(entry(QUANTITY_ID, version="2.0"))
    with pytest.raises(PluginRegistrationError, match="version"):
        PluginRegistry(allowed_external_ids={QUANTITY_ID}, trusted_distributions=TRUST)
    assert not calls
    entries[-1] = entry(QUANTITY_ID, package="DataMorph._Test")
    registry = PluginRegistry(allowed_external_ids={QUANTITY_ID}, trusted_distributions=TRUST)
    assert registry.manifest(QUANTITY_ID).api_version == PLUGIN_API_VERSION
    origin = registry.distribution(QUANTITY_ID)
    assert origin is not None
    assert (origin.name, origin.version) == ("datamorph-test", "1.0")
    assert calls == [QUANTITY_ID]


def test_colliding_package_pins_fail_before_loading_a_plugin(
    entry_points_fixture: tuple[list[EntryPoint], list[str]],
) -> None:
    entries, calls = entry_points_fixture
    entries.append(entry(QUANTITY_ID))
    with pytest.raises(PluginRegistrationError, match="distinct distributions"):
        PluginRegistry(
            allowed_external_ids={QUANTITY_ID},
            trusted_distributions={"datamorph_test": "1.0", "DataMorph-Test": "2.0"},
        )
    assert not calls


def test_missing_installed_version_rejects_plugin_before_loading(
    entry_points_fixture: tuple[list[EntryPoint], list[str]],
) -> None:
    entries, calls = entry_points_fixture
    entries.append(entry(QUANTITY_ID, version=None))
    with pytest.raises(PluginRegistrationError, match="installed version"):
        PluginRegistry(allowed_external_ids={QUANTITY_ID}, trusted_distributions=TRUST)
    assert not calls


def test_pipeline_combines_core_and_approved_plugin(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    entry_points_fixture: tuple[list[EntryPoint], list[str]],
) -> None:
    entries, calls = entry_points_fixture

    class PrefixParams(BaseModel):
        prefix: str

    def strip_prefix(inputs: Mapping[str, pl.Expr], params: PrefixParams) -> ExpressionResult:
        return ExpressionResult(inputs["value"].str.strip_prefix(params.prefix))

    name = "example.strip_prefix"
    plugin = ExpressionPlugin(
        PluginManifest(
            name=name,
            api_version=PLUGIN_API_VERSION,
            kind=PluginKind.EXPRESSION,
            backend=PluginBackend.POLARS,
            params_model=PrefixParams,
            input_roles=("value",),
            streamable=True,
            deterministic=True,
            row_preserving=True,
            emits_issues=False,
        ),
        strip_prefix,
    )
    monkeypatch.setattr(modules["datamorph_fixture_plugin"], "plugin", plugin)
    entries.extend([entry(name), entry("blocked", "missing:plugin")])
    registry = PluginRegistry.with_core(allowed_external_ids={name}, trusted_distributions=TRUST)
    assert calls == [name]
    bundled = PluginRegistry.with_core().plugin_ids
    assert registry.plugin_ids == tuple(sorted((*bundled, name)))

    source, target = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pl.DataFrame({"qty": [" qty:42 "]}).write_parquet(source)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": source},
            "steps": [
                {
                    "id": "trim",
                    "plugin": "core.text.strip",
                    "inputs": {"value": "qty"},
                    "output": "qty",
                },
                {
                    "id": "prefix",
                    "plugin": name,
                    "inputs": {"value": "qty"},
                    "output": "qty",
                    "params": {"prefix": "qty:"},
                },
                {
                    "id": "parse",
                    "plugin": "core.cast",
                    "inputs": {"value": "qty"},
                    "output": "qty",
                    "params": {"dtype": "Int64"},
                },
            ],
            "sink": {"format": "parquet", "path": target},
        }
    )
    assert Pipeline(config, registry=registry).compile().run().output_rows == 1
    actual = pl.read_parquet(target)
    assert actual.schema == pl.Schema({"qty": pl.Int64})
    assert actual["qty"].to_list() == [42]


@pytest.mark.parametrize("native", [False, True])
def test_core_operations_across_reject_checkpoints(
    tmp_path: Path, entry_points_fixture: tuple[list[EntryPoint], list[str]], native: bool
) -> None:
    entries, _ = entry_points_fixture
    entries.append(entry(QUANTITY_ID))
    registry = PluginRegistry.with_core(
        allowed_external_ids={QUANTITY_ID}, trusted_distributions=TRUST
    )
    source, target, errors = (
        tmp_path / f"{name}.parquet" for name in ("input", "output", "errors")
    )
    pl.DataFrame(
        {
            "id": [90, 10, 20, 30, 40, 50],
            "qty": [5, -1, None, 10, 0, 2],
            "limit": [10, -2, 10, 11, 0, 10],
            "label": ["alpha", "beta", None, "delta", "", "straße"],
            "__datamorph_issue_2": [3] * 6,
        }
    ).write_parquet(source)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": str(source)},
            "steps": [
                {
                    "id": "quantity",
                    "plugin": QUANTITY_ID,
                    "inputs": {"actual": "qty", "limit": "limit"},
                    "output": "adjusted",
                    "params": {"minimum": 0},
                },
                {
                    "id": "uppercase",
                    "plugin": "core.text.upper",
                    "inputs": {"value": "label"},
                    "output": "label",
                },
                {
                    "id": "rename",
                    "plugin": "core.columns.rename",
                    "params": {
                        "mapping": {
                            "adjusted": "__datamorph_issue_0",
                            "label": "__datamorph_issue_1",
                        }
                    },
                },
                {
                    "id": "select",
                    "plugin": "core.columns.select",
                    "params": {"columns": ["__datamorph_issue_1", "id", "__datamorph_issue_0"]},
                },
                {
                    "id": "required",
                    "plugin": "core.validate.required",
                    "inputs": {"value": "__datamorph_issue_1"},
                    "output": "__datamorph_issue_1",
                },
                {
                    "id": "range",
                    "plugin": "core.validate.range",
                    "inputs": {"value": "__datamorph_issue_0"},
                    "output": "__datamorph_issue_0",
                    "params": {"minimum": 1, "maximum": 6},
                },
            ],
            "sink": {"format": "parquet", "path": str(target)},
            "error_handling": {
                "action": "reject_row",
                "include_raw_value": True,
                "sink": {"format": "parquet", "path": str(errors)},
            },
        }
    )
    pipeline = Pipeline(config, registry=registry)
    plan = pipeline.compile_native() if native else pipeline.build_plan()
    explanation = plan.explain()
    if native:
        assert [
            line for line in explanation.splitlines() if "write Parquet checkpoint" in line
        ] == [
            "  After step 'quantity', write Parquet checkpoint native-step-0.parquet",
            "  After step 'required', write Parquet checkpoint native-step-4.parquet",
        ]
    else:
        assert explanation.count("Write Parquet checkpoint") == 3
    report = plan.run()
    result = pl.read_parquet(target)
    assert result.columns == ["__datamorph_issue_1", "id", "__datamorph_issue_0"]
    assert result.rows() == [("ALPHA", 90, 6), ("", 40, 1), ("STRASSE", 50, 3)]
    assert (report.input_rows, report.output_rows, report.rejected_rows, report.error_count) == (
        6,
        3,
        3,
        4,
    )
    assert report.error_counts_by_code == {
        "BELOW_MIN": 1,
        "ABOVE_LIMIT": 1,
        "REQUIRED_VALUE_MISSING": 1,
        "VALUE_OUT_OF_RANGE": 1,
    }
    events = pl.read_parquet(errors)
    if native:
        assert events["code"].to_list() == [
            "BELOW_MIN",
            "ABOVE_LIMIT",
            "REQUIRED_VALUE_MISSING",
            "VALUE_OUT_OF_RANGE",
        ]
    events = events.sort("record_index", "code")
    assert events.schema["record_index"] == pl.UInt64
    assert events.select("record_index", "step_id", "code", "field", "raw_value").rows() == [
        (1, "quantity", "ABOVE_LIMIT", None, None),
        (1, "quantity", "BELOW_MIN", "qty", "-1"),
        (2, "required", "REQUIRED_VALUE_MISSING", "__datamorph_issue_1", None),
        (3, "range", "VALUE_OUT_OF_RANGE", "__datamorph_issue_0", "11"),
    ]


@pytest.mark.parametrize("action", ["abort", "reject_row"])
def test_engine_rejects_unverified_pipeline_even_with_core_id(tmp_path: Path, action: str) -> None:
    source, target = tmp_path / "input.parquet", tmp_path / "output.parquet"
    pl.DataFrame({"value": [1, 2]}).write_parquet(source)
    applied = False

    def drop_rows(frame: pl.LazyFrame, params: ProjectionParams) -> PipelineResult:
        nonlocal applied
        applied = True
        return PipelineResult(frame.slice(0, 1).select(params.columns))

    plugin_id = "core.columns.select"
    plugin = replace(
        PROJECTION, manifest=replace(PROJECTION.manifest, name=plugin_id), apply=drop_rows
    )
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": str(source)},
            "steps": [{"id": "drop_rows", "plugin": plugin_id, "params": {"columns": ["value"]}}],
            "sink": {"format": "parquet", "path": str(target)},
            "error_handling": {"action": action},
        }
    )
    with pytest.raises(StepValidationError, match=r"drop_rows.*requires.*Core column operation"):
        Pipeline(config, registry=PluginRegistry([plugin])).compile()
    assert not applied
    assert not target.exists()


@pytest.mark.parametrize("bundled_id", ["core.cast", "finance.fx.convert"])
def test_bundled_id_collision_rejected_before_any_load(
    bundled_id: str, entry_points_fixture: tuple[list[EntryPoint], list[str]]
) -> None:
    entries, calls = entry_points_fixture
    entries.extend([entry(QUANTITY_ID), entry(bundled_id, "missing:plugin")])
    with pytest.raises(PluginRegistrationError, match=rf"{re.escape(bundled_id)}.*duplicate"):
        PluginRegistry.with_core(
            allowed_external_ids={QUANTITY_ID, bundled_id}, trusted_distributions=TRUST
        )
    assert calls == []


@pytest.mark.parametrize("reverse", [False, True])
def test_collisions_rejected_before_any_load(
    entry_points_fixture: tuple[list[EntryPoint], list[str]],
    reverse: bool,
) -> None:
    entries, calls = entry_points_fixture
    entries.extend([entry("unrelated"), entry(QUANTITY_ID), entry(QUANTITY_ID, "missing:plugin")])
    if reverse:
        entries.reverse()
    with pytest.raises(PluginRegistrationError, match="example.quantity.*duplicate"):
        PluginRegistry(allowed_external_ids={QUANTITY_ID, "unrelated"}, trusted_distributions=TRUST)
    entries.remove(next(candidate for candidate in entries if candidate.value == "missing:plugin"))
    with pytest.raises(PluginRegistrationError, match="example.quantity.*duplicate"):
        PluginRegistry(
            [QUANTITY],
            allowed_external_ids={QUANTITY_ID, "unrelated"},
            trusted_distributions=TRUST,
        )
    assert calls == []


def test_manifest_mismatch_and_import_failure_leave_existing_snapshot(
    entry_points_fixture: tuple[list[EntryPoint], list[str]],
) -> None:
    entries, calls = entry_points_fixture
    existing = PluginRegistry([QUANTITY])
    entries.extend(
        [entry(QUANTITY_ID), entry("mismatch"), entry("broken", "datamorph_nonexistent:plugin")]
    )
    with pytest.raises(PluginRegistrationError, match="mismatch.*manifest.name"):
        PluginRegistry(allowed_external_ids={QUANTITY_ID, "mismatch"}, trusted_distributions=TRUST)
    with pytest.raises(PluginRegistrationError, match="broken.*load failed") as error:
        PluginRegistry(allowed_external_ids={QUANTITY_ID, "broken"}, trusted_distributions=TRUST)
    assert isinstance(error.value.__cause__, ModuleNotFoundError)
    assert calls == [QUANTITY_ID, "mismatch", "broken"]
    assert existing.plugin_ids == (QUANTITY_ID,)
    assert evaluate(existing, Step.model_validate_json(STEP_JSON))["qty"] == [5, 0, None]


def test_snapshot_is_independent_and_supports_parallel_reads() -> None:
    registrations = [QUANTITY]
    registry = PluginRegistry(registrations)
    registrations.clear()

    def run(minimum: int) -> dict[str, list[object]]:
        step = Step.model_validate_json(STEP_JSON.replace('"minimum": 0', f'"minimum": {minimum}'))
        return evaluate(registry, step)

    with ThreadPoolExecutor(max_workers=4) as threads:
        results = list(threads.map(run, [-2, 0, 5, -2]))
    assert [result["qty"] for result in results] == [[5, 0, None]] * 4
    assert [result["BELOW_MIN"] for result in results] == [
        [False, False, False],
        [False, True, False],
        [True, True, False],
        [False, False, False],
    ]
    assert [result["ABOVE_LIMIT"] for result in results] == [[False, True, False]] * 4
    assert registry.plugin_ids == (QUANTITY_ID,)

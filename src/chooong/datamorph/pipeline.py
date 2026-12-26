"""Compile and execute single-file pipelines."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from functools import cache
from pathlib import Path

import polars as pl
from polars.exceptions import PolarsError

from chooong.datamorph.adapters.filesystem import (
    Destination,
    ErrorTarget,
    FileSystemPolicy,
    PathScope,
    SourceVersion,
    check_paths,
    same_file,
)
from chooong.datamorph.adapters.generation import (
    validate_artifact_name,
)
from chooong.datamorph.adapters.native_plan import (
    NativeBatchStep,
    NativeExecutionPlan,
    NativeExpressionStep,
)
from chooong.datamorph.adapters.parquet import (
    scan,
    validate_parquet_schema,
)
from chooong.datamorph.adapters.resources import verify_cgroup
from chooong.datamorph.adapters.text_io import (
    check_text_schema,
    text_source_schema,
)
from chooong.datamorph.core.config import (
    Action,
    ParquetSink,
    ParquetSource,
    PipelineConfig,
)
from chooong.datamorph.core.diagnostics import DiagnosticPolicy
from chooong.datamorph.core.errors import (
    DataMorphError,
    ErrorContext,
    ErrorOperation,
    PublicationError,
    ResourceLimitError,
    SchemaError,
    SourceChangedError,
    file_errors,
)
from chooong.datamorph.core.planning import (
    EngineStep,
    validate_steps,
)
from chooong.datamorph.core.plugin_api import (
    ExpressionPluginBase,
    PluginBackend,
    PythonBatchPlugin,
    ResolvedExpression,
    ResolvedPythonBatch,
    Step,
    StepValidationError,
    step_error_location,
)
from chooong.datamorph.core.reject import (
    CompiledExpression,
)
from chooong.datamorph.core.resources import MAX_JSON_DEPTH, ResourceBudget, limit
from chooong.datamorph.core.schema import check_json_structure, check_parquet_type
from chooong.datamorph.plugins.columns.projection import ResolvedColumns
from chooong.datamorph.plugins.records import ResolvedRecords
from chooong.datamorph.registry import PluginRegistry
from chooong.datamorph.rust import _native_ubl_available
from chooong.datamorph_specialized.xml_order import XML_EXTRACT, XML_VALIDATE


@cache
def _default_registry() -> PluginRegistry:
    return PluginRegistry.with_core()


class PipelineAbort(DataMorphError, RuntimeError):
    """A rule rejected the run before publication."""

    def __init__(
        self, code: str, step_id: str, plugin_id: str, field: str | None, message: str
    ) -> None:
        self.code = code
        self.step_id = step_id
        self.plugin_id = plugin_id
        self.field = field
        self.context = ErrorContext(ErrorOperation.RUN, step_id=step_id, plugin_id=plugin_id)
        super().__init__(
            f"{code}: step {step_id!r}, plugin {plugin_id!r}, field {field!r}: {message}"
        )


@dataclass(frozen=True, slots=True)
class ExecutionReport:
    input_rows: int
    output_rows: int
    rejected_rows: int
    error_count: int
    error_counts_by_code: Mapping[str, int]
    output_file: Path
    error_file: Path | None
    duplicate_rows_removed: int = 0
    manifest_file: Path | None = None


class PartialPublicationError(PublicationError, RuntimeError):
    """The output was published before publishing diagnostics failed."""

    code = "PARTIAL_PUBLICATION"

    def __init__(self, output_file: Path, error_file: Path) -> None:
        self.output_file = output_file
        self.error_file = error_file
        self.context = ErrorContext(ErrorOperation.PUBLISH, error_file)
        super().__init__(
            f"published output {output_file}; failed to publish error file {error_file}"
        )


@dataclass(frozen=True, slots=True, eq=False)
class ExecutionPlan:
    """Reusable Rust-backed plan with isolated state for every call to run()."""

    source_file: Path
    output_file: Path
    overwrite: bool
    output_schema: pl.Schema = field(repr=False)
    _native: NativeExecutionPlan = field(repr=False)
    _error_file: Path | None = field(repr=False)

    def explain(self) -> str:
        """Describe the planned execution without running a sink."""
        return self._native.explain()

    def run(self) -> ExecutionReport:
        """Stream to a private file and publish only after validation succeeds."""
        with file_errors(ErrorOperation.RUN):
            report = self._native.run()
            if report.manifest_file is None:
                return replace(report, output_file=self.output_file, error_file=self._error_file)
            return report


@dataclass(frozen=True, slots=True)
class _ValidatedSteps:
    resolved: tuple[EngineStep, ...]
    expressions: tuple[CompiledExpression | None, ...]
    schema: pl.Schema


@dataclass(frozen=True, slots=True)
class _PlanFiles:
    source: Path
    target: Destination
    version: SourceVersion
    error: ErrorTarget | None
    manifest: Destination | None
    scope: PathScope | None


@dataclass(frozen=True, slots=True)
class Pipeline:
    config: PipelineConfig
    registry: PluginRegistry = field(default_factory=_default_registry)
    filesystem: FileSystemPolicy | None = None
    diagnostic_key: bytes | None = field(default=None, repr=False)

    def compile(self) -> ExecutionPlan:
        """Validate the Python API contract and bind the Rust file plan."""
        with file_errors(ErrorOperation.COMPILE):
            self.check_budgets(self.config.execution.budgets)
            files = self._plan_files()
            validated = self._validate_steps(files.source, files.error)
            native = self._compile_native(validated)
            if files.scope is not None:
                files.scope.check()
            if check_paths(files.source, files.target, files.error) != files.version:
                raise SourceChangedError(f"source changed after compile; recompile: {files.source}")
            if files.manifest is not None and same_file(files.source, files.manifest.path):
                raise ValueError("source and publication manifest must designate different files")
            return ExecutionPlan(
                files.source,
                files.target.path,
                files.target.overwrite,
                validated.schema,
                native,
                files.error.destination.path if files.error is not None else None,
            )

    def compile_native(self) -> NativeExecutionPlan:
        """Compile a local file pipeline with native and registered Python plugins."""
        return self._compile_native()

    def _compile_native(self, validated: _ValidatedSteps | None = None) -> NativeExecutionPlan:
        execution = self.config.execution
        settings = self.config.error_handling
        diagnostics = DiagnosticPolicy(
            settings.action is Action.REJECT_ROW
            and settings.sink is not None
            and settings.include_raw_value,
            settings.raw_value_rules if settings.action is Action.REJECT_ROW else (),
            self.diagnostic_key,
        )
        host_steps: dict[int, NativeBatchStep | NativeExpressionStep] = {}
        for index, step in enumerate(self.config.steps):
            with step_error_location(index, step.id, step.plugin):
                plugin = self.registry.registered_plugins.get(step.plugin)
                bundled = self._uses_bundled_plugin(step.plugin)
                if bundled and not isinstance(plugin, PythonBatchPlugin):
                    continue
                if plugin is not None:
                    resolved = (
                        self.resolve_plugin(step)
                        if validated is None
                        else validated.resolved[index]
                    )
                    if bundled and (
                        (plugin is not XML_VALIDATE and plugin is not XML_EXTRACT)
                        or _native_ubl_available()
                    ):
                        continue
                    if isinstance(resolved, ResolvedPythonBatch):
                        host_steps[index] = NativeBatchStep(
                            index, resolved, execution.python_batch_size, execution.budgets
                        )
                        continue
                    if isinstance(resolved, ResolvedExpression):
                        compiled = None if validated is None else validated.expressions[index]
                        host_steps[index] = NativeExpressionStep(
                            index,
                            resolved,
                            diagnostics,
                            compiled,
                        )
                        continue
                raise StepValidationError(
                    "the native plan requires a bundled plugin or a registered Python expression",
                    context=ErrorContext(
                        ErrorOperation.COMPILE,
                        step_id=step.id,
                        plugin_id=step.plugin,
                        config_path=("plugin",),
                    ),
                )
        base = Path.cwd()
        publication = self.config.publication
        manifest = base / publication.manifest if publication is not None else None
        return NativeExecutionPlan._compile(
            self.config.model_dump_json(exclude_unset=True).encode(),
            base,
            self.diagnostic_key,
            self.scope(),
            manifest,
            host_steps,
        )

    def _uses_bundled_plugin(self, plugin_id: str) -> bool:
        plugin = self.registry.registered_plugins.get(plugin_id)
        return plugin is not None and plugin is _default_registry().registered_plugins.get(
            plugin_id
        )

    def _supports_native_plugins(self) -> bool:
        return all(
            self._uses_bundled_plugin(step.plugin)
            or isinstance(
                self.registry.registered_plugins.get(step.plugin),
                (ExpressionPluginBase, PythonBatchPlugin),
            )
            for step in self.config.steps
        )

    def _plan_files(self) -> _PlanFiles:
        scope = self.scope()
        source = self.config.source.path.resolve()
        sink = self.config.sink
        target = Destination(sink.path.parent.resolve() / sink.path.name, sink.overwrite)
        error = self.error_target()
        version = check_paths(source, target, error)
        manifest = self.manifest_target(source, target, error)
        return _PlanFiles(source, target, version, error, manifest, scope)

    def _validate_steps(self, source: Path, error: ErrorTarget | None) -> _ValidatedSteps:
        source_config = self.config.source
        sink_config = self.config.sink
        settings = self.config.error_handling
        if isinstance(source_config, ParquetSource):
            try:
                schema = scan(source).collect_schema()
            except PolarsError as exc:
                raise SchemaError("could not read the source schema") from exc
        else:
            schema = text_source_schema(source_config)
        if not schema:
            raise SchemaError("source must have at least one column")
        for name, dtype in schema.items():
            check_parquet_type(name, dtype)
        resolved = self.resolve_steps()
        if (
            self.config.execution.budgets.memory_bytes is None
            and source_config.max_rows is None
            and any(isinstance(step, ResolvedRecords) for step in resolved)
        ):
            raise ResourceLimitError(
                "stateful duplicate processing requires source.max_rows or a hard RAM budget"
            )
        compiled: tuple[CompiledExpression | None, ...] = ()
        if resolved:
            # Python plugin contracts use Polars types and expressions. Only
            # their schemas are checked here, against an empty frame.
            compiled, schema = validate_steps(
                schema,
                resolved,
                diagnostics=DiagnosticPolicy(
                    error is not None and settings.include_raw_value,
                    settings.raw_value_rules,
                    self.diagnostic_key,
                ),
                execution=self.config.execution,
            )
        if isinstance(sink_config, ParquetSink):
            validate_parquet_schema(schema, sink_config.wide_integers)
        else:
            check_text_schema(schema, sink_config)
        return _ValidatedSteps(resolved, compiled, schema)

    def check_budgets(self, budget: ResourceBudget) -> None:
        verify_cgroup(budget)
        limit("pipeline steps", len(self.config.steps), budget.max_steps)
        if budget.max_config_bytes is not None:
            size = len(self.config.model_dump_json().encode("utf-8"))
            limit("configuration bytes", size, budget.max_config_bytes)
        if budget.max_parameter_items is not None:
            try:
                check_json_structure(
                    [step.params for step in self.config.steps],
                    budget.max_json_depth or MAX_JSON_DEPTH,
                    budget.max_parameter_items,
                )
            except ResourceLimitError as cause:
                raise ResourceLimitError(
                    "plugin parameters exceed the configured structure budget"
                ) from cause

    def error_target(self) -> ErrorTarget | None:
        sink = self.config.error_handling.sink
        if sink is None:
            return None
        path = sink.path
        return ErrorTarget(
            Destination(path.parent.resolve() / path.name, sink.overwrite),
            sink.format,
        )

    def scope(self) -> PathScope | None:
        if self.filesystem is None:
            return None
        sinks = [self.config.sink.path.absolute()]
        if self.config.error_handling.sink is not None:
            sinks.append(self.config.error_handling.sink.path.absolute())
        if self.config.publication is not None:
            sinks.append(self.config.publication.manifest.absolute())
        scratch = self.config.execution.scratch_directory
        scope = PathScope(
            self.filesystem,
            self.config.source.path.absolute(),
            tuple(sinks),
            scratch.absolute() if scratch is not None else None,
        )
        scope.check()
        return scope

    def manifest_target(
        self, source: Path, target: Destination, error: ErrorTarget | None
    ) -> Destination | None:
        config = self.config.publication
        if config is None:
            return None
        if os.name != "posix":
            raise ValueError("generation publication requires POSIX directory sync and locking")
        path = config.manifest.parent.resolve() / config.manifest.name
        destinations = (target,) if error is None else (target, error.destination)
        names = {path.name.casefold()}
        if same_file(source, path):
            raise ValueError("source and publication manifest must designate different files")
        for destination in destinations:
            name = destination.path.name
            validate_artifact_name(name)
            if not destination.path.parent.samefile(path.parent):
                raise ValueError("generation sinks and manifest must share one existing directory")
            if name.casefold() in names or same_file(destination.path, path):
                raise ValueError("generation sink and manifest filenames must be distinct")
            names.add(name.casefold())
        return Destination(path, config.overwrite)

    def resolve_steps(self) -> tuple[EngineStep, ...]:
        resolved: list[EngineStep] = []
        for index, step in enumerate(self.config.steps):
            with step_error_location(index, step.id, step.plugin):
                resolved.append(self.resolve_plugin(step))
        return tuple(resolved)

    def resolve_plugin(self, step: Step) -> EngineStep:
        resolved = self.registry.resolve(step)
        if isinstance(resolved, (ResolvedColumns, ResolvedRecords)):
            return resolved
        manifest = resolved.manifest
        is_batch = isinstance(resolved, ResolvedPythonBatch)
        if is_batch and not self.config.execution.allow_python_batch:
            raise StepValidationError(
                f"step {step.id!r}, plugin {step.plugin!r}: "
                "Python batch execution requires execution.allow_python_batch=true"
            )
        if (
            not isinstance(resolved, (ResolvedExpression, ResolvedPythonBatch))
            or (not is_batch and manifest.backend not in (PluginBackend.POLARS, PluginBackend.RUST))
            or not manifest.row_preserving
            or not manifest.streamable
        ):
            raise StepValidationError(
                f"step {step.id!r}, plugin {step.plugin!r}: the engine requires "
                f"a row-preserving, streamable expression or a Core column operation (got "
                f"{manifest.kind}/{manifest.backend}, "
                f"row_preserving={manifest.row_preserving}, "
                f"streamable={manifest.streamable})"
            )
        if self.config.error_handling.action is Action.REJECT_ROW and not manifest.deterministic:
            raise StepValidationError(
                f"step {step.id!r}, plugin {step.plugin!r}: "
                "reject_row requires a deterministic expression"
            )
        return resolved

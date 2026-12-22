"""Compile and execute single-file pipelines."""

from __future__ import annotations

import os
from collections.abc import Callable, Mapping
from contextlib import ExitStack
from dataclasses import dataclass, field, replace
from functools import cache
from pathlib import Path
from tempfile import TemporaryDirectory
from types import MappingProxyType
from typing import BinaryIO, Never
from uuid import uuid4

import polars as pl
from polars.exceptions import PolarsError
from polars.io.partition import FileProviderArgs

from chooong.datamorph.adapters.acl import secure_workspace
from chooong.datamorph.adapters.checkpoints import BatchFilter, Diagnostics, RejectPlan
from chooong.datamorph.adapters.filesystem import (
    Destination,
    ErrorTarget,
    FileSystemPolicy,
    PathScope,
    SourceVersion,
    check_paths,
    same_file,
    stat_if_present,
)
from chooong.datamorph.adapters.generation import (
    PublicationDurabilityError,
    PublicationManifest,
    commit_publication_generation,
    sync_directory,
    validate_artifact_name,
    write_artifact,
    write_manifest,
)
from chooong.datamorph.adapters.native_plan import (
    NativeBatchStep,
    NativeExecutionPlan,
    NativeExpressionStep,
)
from chooong.datamorph.adapters.parquet import (
    ROW_GROUP_SIZE,
    parquet_projection,
    scan,
    write_adaptive_parquet,
    write_parquet,
)
from chooong.datamorph.adapters.publication import (
    missing_names_alias,
)
from chooong.datamorph.adapters.resources import RunBudget, verify_cgroup
from chooong.datamorph.adapters.text_io import (
    TextReader,
    check_text_schema,
    text_reader,
    write_text,
)
from chooong.datamorph.adapters.workspace import hold_workspace
from chooong.datamorph.core.batch import validate_record_sizes
from chooong.datamorph.core.config import (
    Action,
    Format,
    ParquetSink,
    ParquetSource,
    PipelineConfig,
    SinkConfig,
    SourceChecks,
    TextSinkConfig,
    TextSourceConfig,
)
from chooong.datamorph.core.diagnostics import DiagnosticPolicy
from chooong.datamorph.core.errors import (
    ConfigurationError,
    DataMorphError,
    ErrorContext,
    ErrorOperation,
    ExecutionError,
    PublicationError,
    ResourceLimitError,
    SchemaError,
    SourceChangedError,
    SourceError,
    file_errors,
)
from chooong.datamorph.core.planning import (
    EngineStep,
    compile_steps,
    index_source,
    project_output,
    reserve_names,
)
from chooong.datamorph.core.plugin_api import (
    ExpressionPluginBase,
    PluginBackend,
    PythonBatchPlugin,
    ResolvedExpression,
    ResolvedPythonBatch,
    ResolvedStep,
    Step,
    StepValidationError,
    step_error_location,
)
from chooong.datamorph.core.reject import (
    BoundIssue,
    Checkpoint,
    CompiledExpression,
    CompiledSource,
    CompiledStep,
)
from chooong.datamorph.core.resources import MAX_JSON_DEPTH, ResourceBudget, limit
from chooong.datamorph.core.schema import check_json_structure, check_parquet_type
from chooong.datamorph.plugins.columns.projection import ResolvedColumns
from chooong.datamorph.plugins.records import Remove, ResolvedRecords
from chooong.datamorph.registry import PluginRegistry
from chooong.datamorph.rust import _native_ubl_available, decode_validation_key, file_sha256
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
    """Reusable lazy plan with isolated state for every call to run()."""

    source_file: Path
    output_file: Path
    overwrite: bool
    source_version: SourceVersion = field(repr=False)
    steps: tuple[ResolvedStep, ...] = field(repr=False)
    _checked: pl.LazyFrame | None = field(repr=False)
    output_schema: pl.Schema = field(repr=False)
    issues: tuple[BoundIssue, ...] = field(repr=False)
    validation_key: str | None = field(repr=False)
    reject: RejectPlan | None = field(repr=False)
    error: ErrorTarget | None = field(repr=False)
    source_format: Format = field(repr=False)
    sink: SinkConfig = field(repr=False)
    abort_at_checkpoint: bool = field(repr=False)
    manifest_target: Destination | None = field(repr=False)
    scope: PathScope | None = field(repr=False)
    scratch: Path | None = field(repr=False)
    text: TextExecution | None = field(repr=False)
    wide_projection: tuple[pl.Expr, ...] = field(repr=False)
    source_checks: SourceChecks = field(repr=False)
    budgets: ResourceBudget = field(repr=False)
    _native: NativeExecutionPlan | None = field(default=None, repr=False, kw_only=True)

    @property
    def checked(self) -> pl.LazyFrame:
        if self._checked is not None:
            return self._checked
        assert self.text is not None
        return self.text.reader.scan()

    def explain(self) -> str:
        """Describe the planned execution without running a sink."""
        if self._native is not None:
            return self._native.explain()
        steps = "\n".join(
            f"  {step.id}: {step.plugin}"
            + (
                f" -> {step.output}"
                if isinstance(step, (ResolvedExpression, ResolvedPythonBatch))
                else ""
            )
            for step in self.steps
        )
        header = (
            f"{self.source_format.label} scan: {self.source_file}\nSteps:\n{steps or '  (none)'}\n"
        )
        execution = (
            "Polars with global duplicate processing"
            if any(isinstance(step, ResolvedRecords) for step in self.steps)
            else "Polars streaming"
        )
        if self.manifest_target is not None:
            header += f"Generation manifest: {self.manifest_target.path}\n"
        if self.reject is not None:
            diagnostics = (
                Diagnostics(self.error.destination.path, self.error.format)
                if self.error is not None
                else None
            )
            logical_io = self.reject.explain(self.output_file, self.sink.format.label, diagnostics)
            action = "abort on issue" if self.abort_at_checkpoint else "reject rows"
            return f"{header}Mode: {execution}, {action} at issue checkpoints\n{logical_io}"
        return (
            f"{header}Mode: {execution}, abort on issue\n"
            f"{self.sink.format.label} sink: {self.output_file} (overwrite={self.overwrite})\n"
            f"{self.checked.explain(engine='streaming')}"
        )

    def run(self) -> ExecutionReport:
        """Stream to a private file and publish only after validation succeeds."""
        with file_errors(ErrorOperation.RUN):
            if self._native is not None:
                report = self._native.run()
                if report.manifest_file is None:
                    return replace(
                        report,
                        output_file=self.output_file,
                        error_file=self.error.destination.path if self.error is not None else None,
                    )
                return report
            try:
                return self.run_with_source_errors(RunBudget.start(self.budgets))
            except PolarsError as cause:
                if isinstance(cause, DataMorphError):
                    raise
                raise ExecutionError("pipeline execution failed") from cause

    def run_with_source_errors(self, budget: RunBudget) -> ExecutionReport:
        if self.text is None:
            return self.run_staged(budget)
        source_error: DataMorphError | None = None

        def capture(failure: DataMorphError) -> None:
            nonlocal source_error
            source_error = failure

        execution = self.text.bind(self, capture)
        try:
            return execution.run_staged(budget)
        except PolarsError as cause:
            if source_error is not None and not isinstance(cause, DataMorphError):
                raise source_error from cause
            raise

    def run_staged(self, budget: RunBudget) -> ExecutionReport:
        output = Destination(self.output_file, self.overwrite)
        self.check_source()
        self.check_source_digest()
        if self.manifest_target is not None:
            return self.run_generation(self.manifest_target, budget)
        output.check(require_absent=True)
        output_version = output.snapshot() if output.overwrite else None
        error = self.error.destination if self.error is not None else None
        if error is not None:
            error.check(require_absent=True)
            self.check_missing_names(output.path, error.path)
        error_version = error.snapshot() if error is not None and error.overwrite else None
        with ExitStack() as stack:
            staged = self.stage(stack, self.output_file.parent) / f"output.{self.sink.format}"
            diagnostics = None
            if self.error is not None:
                directory = self.stage(stack, self.error.destination.path.parent)
                diagnostics = Diagnostics(
                    directory / f"errors.{self.error.format}", self.error.format
                )
            report = self.write_staged(
                staged, diagnostics, self.checkpoint_directory(stack), budget
            )
            self.check_source()
            budget.deadline()
            output.publish(staged, output_version)
            if error is not None and diagnostics is not None:
                try:
                    error.publish(diagnostics.path, error_version)
                except OSError as exc:
                    raise PartialPublicationError(self.output_file, error.path) from exc
        return report

    def run_generation(self, target: Destination, budget: RunBudget) -> ExecutionReport:
        target.check(require_absent=True)
        expected = target.snapshot() if target.overwrite else None
        parent = target.path.parent
        with ExitStack() as stack:
            workspace = self.stage(stack, parent)
            output = workspace / f"output.{self.sink.format}"
            diagnostics = (
                Diagnostics(workspace / f"errors.{self.error.format}", self.error.format)
                if self.error is not None
                else None
            )
            report = self.write_staged(
                output, diagnostics, self.checkpoint_directory(stack), budget
            )
            self.check_source()
            with file_errors(ErrorOperation.PUBLISH, target.path):
                return self.publish_generation(
                    target, expected, output, diagnostics, report, budget
                )

    def publish_generation(
        self,
        target: Destination,
        expected: SourceVersion | None,
        output: Path,
        diagnostics: Diagnostics | None,
        report: ExecutionReport,
        budget: RunBudget,
    ) -> ExecutionReport:
        workspace = output.parent
        artifacts = workspace / "artifacts"
        artifacts.mkdir(mode=0o700)
        errors = (
            write_artifact(diagnostics.path, artifacts, self.error.destination.path.name)
            if diagnostics is not None and self.error is not None
            else None
        )
        manifest = PublicationManifest(
            schema_version=1,
            run_id=uuid4(),
            output=write_artifact(output, artifacts, self.output_file.name),
            errors=errors,
            input_rows=report.input_rows,
            output_rows=report.output_rows,
            rejected_rows=report.rejected_rows,
            duplicate_rows_removed=report.duplicate_rows_removed,
            error_count=report.error_count,
            error_counts_by_code=dict(report.error_counts_by_code),
        )
        pending = workspace / "manifest.json"
        write_manifest(pending, manifest)
        sync_directory(artifacts)
        sync_directory(workspace)
        generation = target.path.parent / manifest.generation
        failure = commit_publication_generation(
            (artifacts, generation, pending, target.path),
            budget.deadline,
            lambda: target.prepare_commit(pending, expected, durable=True),
            sync_directory,
        )
        if failure is not None:
            if not isinstance(failure, OSError):
                raise failure
            raise PublicationDurabilityError(target.path) from failure
        return replace(
            report,
            output_file=generation / manifest.output.name,
            error_file=generation / errors.name if errors is not None else None,
            manifest_file=target.path,
        )

    @staticmethod
    def check_missing_names(output: Path, error: Path) -> None:
        if (
            stat_if_present(output, follow_symlinks=False) is None
            and stat_if_present(error, follow_symlinks=False) is None
            and same_file(output.parent, error.parent)
            and missing_names_alias(output.parent, output.name, error.name)
        ):
            raise ConfigurationError("source, result and error sink must designate different files")

    @staticmethod
    def stage(stack: ExitStack, parent: Path) -> Path:
        directory = TemporaryDirectory(prefix=".datamorph-run-", dir=parent)
        path = Path(directory.name)
        with ExitStack() as staged:
            try:
                secure_workspace(path)
                staged.enter_context(hold_workspace(path))
            except BaseException:
                directory.cleanup()
                raise
            staged.callback(directory.cleanup)
            stack.callback(staged.pop_all().close)
        return path

    def checkpoint_directory(self, stack: ExitStack) -> Path | None:
        if self.scratch is None or self.reject is None:
            return None
        return self.stage(stack, self.scratch)

    def write_staged(
        self,
        staged: Path,
        diagnostics: Diagnostics | None,
        scratch: Path | None,
        budget: RunBudget,
    ) -> ExecutionReport:
        report = self.write_pipeline(staged, diagnostics, scratch, budget)
        self.check_row_count(report.input_rows)
        budget.outputs(staged, *(() if diagnostics is None else (diagnostics.path,)))
        return report

    def check_row_count(self, rows: int) -> None:
        if rows < self.source_checks.min_rows:
            raise SourceError(
                f"source has {rows} rows, below min_rows={self.source_checks.min_rows}"
            )
        limit("source rows", rows, self.source_checks.max_rows)

    def check_source_digest(self) -> None:
        expected = self.source_checks.sha256
        if expected is not None:
            with file_errors(ErrorOperation.READ_SOURCE, self.source_file):
                actual = file_sha256(self.source_file)
            if actual != expected:
                raise SourceError("source sha256 does not match the configured digest")

    def write_pipeline(
        self,
        staged: Path,
        diagnostics: Diagnostics | None,
        scratch: Path | None,
        budget: RunBudget,
    ) -> ExecutionReport:
        if self.reject is not None:
            counts = self.reject.write(
                staged,
                diagnostics,
                self.write_result,
                abort=self.abort if self.abort_at_checkpoint else None,
                scratch=scratch,
                budget=budget,
            )
            return ExecutionReport(
                input_rows=counts.output_rows
                + counts.rejected_rows
                + counts.duplicate_rows_removed,
                output_rows=counts.output_rows,
                rejected_rows=counts.rejected_rows,
                error_count=counts.by_code.total(),
                error_counts_by_code=MappingProxyType(counts.by_code),
                output_file=self.output_file,
                error_file=self.error.destination.path if self.error is not None else None,
                duplicate_rows_removed=counts.duplicate_rows_removed,
            )
        rows = self.write_checked(staged)
        return ExecutionReport(
            input_rows=rows,
            output_rows=rows,
            rejected_rows=0,
            error_count=0,
            error_counts_by_code=MappingProxyType({}),
            output_file=self.output_file,
            error_file=None,
        )

    def check_source(self) -> None:
        if self.scope is not None:
            self.scope.check()
        # Polars caches the Parquet metadata read during schema collection.
        version = check_paths(
            self.source_file, Destination(self.output_file, self.overwrite), self.error
        )
        if version != self.source_version:
            raise SourceChangedError(f"source changed after compile; recompile: {self.source_file}")
        if self.manifest_target is not None and same_file(
            self.source_file, self.manifest_target.path
        ):
            raise ValueError("source and publication manifest must designate different files")

    def write_parquet_result(self, frame: pl.LazyFrame, staged: Path) -> int:
        if self.source_format is Format.PARQUET:
            return write_parquet(frame, staged)
        return write_adaptive_parquet(frame, staged)

    def write_result(
        self, frame: pl.LazyFrame, staged: Path, validate: BatchFilter | None = None
    ) -> int:
        if isinstance(self.sink, ParquetSink):
            return self.write_parquet_result(frame.with_columns(self.wide_projection), staged)
        return write_text(
            frame, staged, self.output_schema, self.sink, validate=validate, budget=self.budgets
        )

    def write_checked(self, staged: Path) -> int:
        if not isinstance(self.sink, ParquetSink):
            return write_text(
                self.checked,
                staged,
                self.output_schema,
                self.sink,
                validate=self.validate_batch,
                budget=self.budgets,
            )
        frame = self.checked.with_columns(self.wide_projection)
        if self.source_format is not Format.PARQUET:
            return write_adaptive_parquet(frame, staged, validate=self.validate_batch)
        if self.validation_key is None:
            return write_parquet(frame, staged)

        # A Polars partition can open its target after a sibling aborts the
        # sink. Give it an open file so it cannot recreate the workspace.
        with staged.open("wb", buffering=0) as stream:

            def file_provider(args: FileProviderArgs) -> BinaryIO:
                self.validate_issue(args.partition_keys.item())
                if args.index_in_partition != 0:
                    raise RuntimeError("Parquet sink attempted to split the output")
                return stream

            target = pl.PartitionBy(
                staged.parent,
                key=self.validation_key,
                include_key=False,
                approximate_bytes_per_file=None,
                file_path_provider=file_provider,
            )
            frame.sink_parquet(target, row_group_size=ROW_GROUP_SIZE, engine="streaming")
            empty_result = stream.tell() == 0
        if empty_result:
            empty = pl.LazyFrame(schema=self.output_schema).with_columns(self.wide_projection)
            empty.sink_parquet(staged, engine="streaming")
            return 0
        # Polars exposes the row count in the staged Parquet metadata when
        # the sink target is a stream instead of a path.
        return int(scan(staged).select(pl.len()).collect().item())

    def validate_batch(self, batch: pl.DataFrame) -> pl.DataFrame:
        if self.validation_key is None:
            return batch
        codes = batch[self.validation_key]
        invalid = codes.filter(codes != 0)
        if len(invalid):
            self.validate_issue(invalid[0])
        return batch.drop(self.validation_key)

    def validate_issue(self, code: int) -> None:
        result = decode_validation_key(code, len(self.issues))
        if result is None:
            return
        index, invalid_mask = result
        issue = self.issues[index]
        if invalid_mask:
            raise issue.null_mask()
        self.abort(issue)

    @staticmethod
    def abort(issue: BoundIssue) -> Never:
        raise PipelineAbort(
            issue.rule.code,
            issue.step_id,
            issue.plugin_id,
            issue.rule.field,
            issue.rule.message,
        )


@dataclass(frozen=True, slots=True)
class TextExecution:
    reader: TextReader
    steps: tuple[CompiledStep, ...]

    def bind(
        self, plan: ExecutionPlan, report_error: Callable[[DataMorphError], None]
    ) -> ExecutionPlan:
        # A new source callback per run communicates typed read errors across
        # the Python/Polars boundary without shared mutable state or rescanning.
        frame = self.reader.scan(report_error)
        if plan.reject is not None:
            reject = replace(plan.reject, source=index_source(frame, plan.reject.index))
            return replace(plan, reject=reject)
        for step in self.steps:
            frame = step.apply(frame)
        checked = project_output(frame, list(plan.output_schema), plan.issues, plan.validation_key)
        return replace(plan, _checked=checked)


@dataclass(frozen=True, slots=True)
class _PreparedPlan:
    plan: ExecutionPlan
    compiled_steps: tuple[CompiledStep, ...]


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
        """Resolve the steps and validate the source and result schemas."""
        with file_errors(ErrorOperation.COMPILE):
            source, sink = self.config.source, self.config.sink
            if (
                not self.config.steps
                and self.config.error_handling.action is Action.ABORT
                and not isinstance(source, ParquetSource)
                and not isinstance(sink, ParquetSink)
            ):
                return self._compile_text_copy(source, sink)
            prepared = self._build_plan()
            plan = prepared.plan
            if not self._supports_native_plugins():
                return plan
            native = self._compile_native(prepared)
            plan.check_source()
            return replace(plan, _native=native)

    def compile_native(self) -> NativeExecutionPlan:
        """Compile a local file pipeline with native and registered Python plugins."""
        return self._compile_native()

    def _compile_native(self, prepared: _PreparedPlan | None = None) -> NativeExecutionPlan:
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
                if isinstance(plugin, (ExpressionPluginBase, PythonBatchPlugin)):
                    resolved = (
                        self.resolve_plugin(step)
                        if prepared is None
                        else prepared.plan.steps[index]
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
                        compiled = None if prepared is None else prepared.compiled_steps[index]
                        host_steps[index] = NativeExpressionStep(
                            index,
                            resolved,
                            diagnostics,
                            compiled if isinstance(compiled, CompiledExpression) else None,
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

    def build_plan(self) -> ExecutionPlan:
        return self._build_plan().plan

    def _plan_files(self) -> _PlanFiles:
        scope = self.scope()
        source = self.config.source.path.resolve()
        sink = self.config.sink
        target = Destination(sink.path.parent.resolve() / sink.path.name, sink.overwrite)
        error = self.error_target()
        version = check_paths(source, target, error)
        manifest = self.manifest_target(source, target, error)
        return _PlanFiles(source, target, version, error, manifest, scope)

    def _compile_text_copy(
        self, source_config: TextSourceConfig, sink_config: TextSinkConfig
    ) -> ExecutionPlan:
        budgets = self.config.execution.budgets
        self.check_budgets(budgets)
        files = self._plan_files()
        reader = text_reader(files.source, source_config, budgets)
        schema = pl.Schema({column.name: column.dtype for column in reader.columns})
        for name, dtype in schema.items():
            check_parquet_type(name, dtype)
        check_text_schema(schema, sink_config)
        scratch = self.config.execution.scratch_directory
        plan = ExecutionPlan(
            source_file=files.source,
            output_file=files.target.path,
            overwrite=files.target.overwrite,
            source_version=files.version,
            steps=(),
            _checked=None,
            output_schema=schema,
            issues=(),
            validation_key=None,
            reject=None,
            error=files.error,
            source_format=source_config.format,
            sink=sink_config,
            abort_at_checkpoint=False,
            manifest_target=files.manifest,
            scope=files.scope,
            scratch=scratch.resolve() if scratch is not None else None,
            text=TextExecution(reader, ()),
            wide_projection=(),
            source_checks=source_config,
            budgets=budgets,
            _native=self._compile_native(),
        )
        plan.check_source()
        return plan

    def _build_plan(self) -> _PreparedPlan:
        budgets = self.config.execution.budgets
        self.check_budgets(budgets)
        files = self._plan_files()
        source_config = self.config.source
        sink_config = self.config.sink
        settings = self.config.error_handling
        source = files.source
        reader = (
            None
            if isinstance(source_config, ParquetSource)
            else text_reader(source, source_config, budgets)
        )
        frame = scan(source) if reader is None else reader.scan()
        if reader is None and budgets.max_record_bytes is not None:
            frame = frame.map_batches(
                lambda batch: validate_record_sizes(batch, budgets.max_record_bytes),
                predicate_pushdown=False,
                projection_pushdown=False,
                slice_pushdown=False,
                streamable=True,
            )
        try:
            schema = frame.collect_schema()
        except PolarsError as exc:
            raise SchemaError("could not read the source schema") from exc
        if not schema:
            raise SchemaError("source must have at least one column")
        for name, dtype in schema.items():
            check_parquet_type(name, dtype)
        resolved_steps = self.resolve_steps()
        if any(isinstance(step, ResolvedRecords) for step in resolved_steps):
            self.check_stateful_source(frame, budgets)
        names = reserve_names(schema, resolved_steps)
        removes_duplicates = any(
            isinstance(step, ResolvedRecords) and isinstance(step.operation, Remove)
            for step in resolved_steps
        )
        staged_checks = removes_duplicates or settings.action is Action.REJECT_ROW
        reject_index = next(names) if staged_checks else None
        diagnostics = DiagnosticPolicy(
            files.error is not None and settings.include_raw_value,
            settings.raw_value_rules,
            self.diagnostic_key,
        )
        source_step: CompiledSource | None = None
        if reader is not None and settings.action is Action.REJECT_ROW:
            source_step = reader.bind_rejections(names, diagnostics)
            reader = replace(reader, issues=source_step.issues)
            frame = reader.scan()
        indexed_source = index_source(frame, reject_index) if reject_index is not None else frame
        frame = (
            Checkpoint(indexed_source, source_step.issues).valid()
            if source_step is not None
            else indexed_source
        )
        compiled_steps, frame, schema = compile_steps(
            frame,
            schema,
            resolved_steps,
            names,
            reject_rows=reject_index is not None,
            diagnostics=diagnostics,
            execution=self.config.execution,
        )
        issues = [issue for step_plan in compiled_steps for issue in step_plan.issues]
        reject = None
        if reject_index is not None:
            stages = compiled_steps if source_step is None else (source_step, *compiled_steps)
            reject = RejectPlan(
                indexed_source,
                stages,
                reject_index,
                tuple(schema),
                removes_duplicates,
                partition_checkpoints=reader is not None,
                stream_last=reader is not None and not isinstance(sink_config, ParquetSink),
            )
        key = next(names) if issues and reject is None else None
        wide_projection = (
            parquet_projection(schema, sink_config.wide_integers)
            if isinstance(sink_config, ParquetSink)
            else ()
        )
        if not isinstance(sink_config, ParquetSink):
            check_text_schema(schema, sink_config)
        scratch = self.config.execution.scratch_directory
        plan = ExecutionPlan(
            source,
            files.target.path,
            files.target.overwrite,
            files.version,
            resolved_steps,
            project_output(frame, list(schema), issues, key),
            schema,
            tuple(issues),
            key,
            reject,
            files.error,
            source_config.format,
            sink_config,
            removes_duplicates and settings.action is Action.ABORT,
            files.manifest,
            files.scope,
            scratch.resolve() if scratch is not None else None,
            TextExecution(reader, compiled_steps) if reader is not None else None,
            wide_projection,
            source_config,
            budgets,
        )
        plan.check_source()
        return _PreparedPlan(plan, compiled_steps)

    def check_stateful_source(self, frame: pl.LazyFrame, budgets: ResourceBudget) -> None:
        maximum = self.config.source.max_rows
        if budgets.memory_bytes is not None:
            return
        if maximum is None:
            raise ResourceLimitError(
                "stateful duplicate processing requires source.max_rows or a hard RAM budget"
            )
        if isinstance(self.config.source, ParquetSource):
            rows = int(frame.select(pl.len().cast(pl.UInt64)).collect(engine="streaming").item())
            limit("stateful source rows", rows, maximum)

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

"""Compile and execute single-file pipelines."""

from __future__ import annotations

import errno
import os
import stat
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass, field, replace
from itertools import count
from pathlib import Path
from tempfile import TemporaryDirectory
from types import MappingProxyType
from typing import Final, Never
from uuid import uuid4

import polars as pl
import polars.selectors as cs
from polars.exceptions import PolarsError
from polars.io.partition import FileProviderArgs, SinkedPathsCallbackArgs

from chooong.datamorph.core.acl import _secure_workspace
from chooong.datamorph.core.batch import _build_batch
from chooong.datamorph.core.config import (
    ParquetSink,
    ParquetSource,
    PipelineConfig,
    _Action,
    _ErrorFormat,
    _Format,
    _SinkConfig,
)
from chooong.datamorph.core.diagnostics import _DiagnosticPolicy
from chooong.datamorph.core.errors import (
    ConfigurationError,
    DataMorphError,
    ErrorContext,
    ErrorOperation,
    ExecutionError,
    PublicationConflictError,
    PublicationError,
    SchemaError,
    SourceChangedError,
    SourceError,
    _file_errors,
)
from chooong.datamorph.core.filesystem import FileSystemPolicy, _PathScope
from chooong.datamorph.core.generation import (
    PublicationDurabilityError,
    PublicationManifest,
    _sync_directory,
    _validate_artifact_name,
    _write_artifact,
    _write_manifest,
)
from chooong.datamorph.core.parquet import ROW_GROUP_SIZE, _write_adaptive_parquet
from chooong.datamorph.core.plugin_api import (
    IssueRule,
    PluginBackend,
    ResolvedExpression,
    ResolvedPythonBatch,
    ResolvedStep,
    Step,
    StepValidationError,
)
from chooong.datamorph.core.publication import (
    _missing_names_alias,
    _publication_lock,
    _set_publication_permissions,
)
from chooong.datamorph.core.registry import PluginRegistry
from chooong.datamorph.core.reject import (
    _BoundIssue,
    _Checkpoint,
    _CompiledColumns,
    _CompiledExpression,
    _CompiledRecords,
    _CompiledSource,
    _CompiledStep,
    _Diagnostics,
    _RejectPlan,
    _scan,
    _write_parquet,
)
from chooong.datamorph.core.schema import _check_parquet_type
from chooong.datamorph.core.text_io import (
    _check_text_schema,
    _text_reader,
    _TextReader,
    _write_text,
)
from chooong.datamorph.core.workspace import _hold_workspace
from chooong.datamorph.plugins.columns.projection import _ResolvedColumns
from chooong.datamorph.plugins.records import _Mark, _Remove, _ResolvedRecords

_DEFAULT_REGISTRY: Final = PluginRegistry.with_core()
type _EngineStep = ResolvedExpression | ResolvedPythonBatch | _ResolvedColumns | _ResolvedRecords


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


@dataclass(frozen=True, slots=True)
class _SourceVersion:
    device: int
    inode: int
    size: int
    modified_ns: int
    changed_ns: int

    @classmethod
    def from_stat(cls, info: os.stat_result) -> _SourceVersion:
        return cls(info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _stat(path: Path, *, follow_symlinks: bool = True) -> os.stat_result | None:
    try:
        return path.stat(follow_symlinks=follow_symlinks)
    except FileNotFoundError:
        return None


def _same_file(first: Path, second: Path) -> bool:
    if os.fspath(first.resolve()) == os.fspath(second.resolve()):
        return True
    before, after = _stat(first), _stat(second)
    return before is not None and after is not None and os.path.samestat(before, after)


def _occupied(path: Path) -> PublicationConflictError:
    failure = PublicationConflictError(errno.EEXIST, os.strerror(errno.EEXIST), path)
    failure.context = ErrorContext(ErrorOperation.PUBLISH, path)
    return failure


@dataclass(frozen=True, slots=True)
class _Destination:
    path: Path
    overwrite: bool

    def check(self, *, require_absent: bool = False) -> None:
        if require_absent and not self.overwrite and _stat(self.path, follow_symlinks=False):
            raise _occupied(self.path)
        info = _stat(self.path)
        if info is not None and not stat.S_ISREG(info.st_mode):
            raise ValueError(f"sink must be a regular file: {self.path}")

    def snapshot(self) -> _SourceVersion | None:
        info = _stat(self.path, follow_symlinks=False)
        return _SourceVersion.from_stat(info) if info is not None else None

    def publish(self, staged: Path, expected: _SourceVersion | None) -> None:
        if self.overwrite and expected is not None:
            with _publication_lock(self.path.parent):
                self.commit(staged, expected)
        else:
            self.commit(staged, expected)

    def commit(
        self, staged: Path, expected: _SourceVersion | None, *, durable: bool = False
    ) -> None:
        with _file_errors(ErrorOperation.PUBLISH, self.path):
            self._commit(staged, expected, durable=durable)

    def _commit(self, staged: Path, expected: _SourceVersion | None, *, durable: bool) -> None:
        current = None
        if self.overwrite and expected is not None:
            current = _stat(self.path, follow_symlinks=False)
            if current is None or _SourceVersion.from_stat(current) != expected:
                raise _occupied(self.path)
            if not stat.S_ISREG(current.st_mode):
                raise OSError(
                    errno.EINVAL, "overwrite requires a regular destination entry", self.path
                )
        if durable:
            with staged.open("rb") as file:
                _set_publication_permissions(staged, current, self.path)
                os.fsync(file.fileno())
        else:
            _set_publication_permissions(staged, current, self.path)
        if not self.overwrite or expected is None:
            # A free name always uses no-clobber, even if overwrite was enabled.
            os.link(staged, self.path)
        else:
            staged.replace(self.path)


@dataclass(frozen=True, slots=True)
class _ErrorTarget:
    destination: _Destination
    format: _ErrorFormat


def _check_paths(source: Path, output: _Destination, error: _ErrorTarget | None) -> _SourceVersion:
    with _file_errors(ErrorOperation.READ_SOURCE, source):
        source_stat = source.stat()
    if not stat.S_ISREG(source_stat.st_mode):
        raise SourceError(f"source must be a regular file: {source}")
    if _same_file(source, output.path):
        raise ConfigurationError("source and sink must designate different files")
    output.check()
    if error is not None:
        path = error.destination.path
        if _same_file(source, path) or _same_file(output.path, path):
            raise ConfigurationError("source, result and error sink must designate different files")
        error.destination.check()
    return _SourceVersion.from_stat(source_stat)


@dataclass(frozen=True, slots=True, eq=False)
class ExecutionPlan:
    """Reusable lazy plan with isolated state for every call to run()."""

    source_file: Path
    output_file: Path
    overwrite: bool
    _source_version: _SourceVersion = field(repr=False)
    _steps: tuple[ResolvedStep, ...] = field(repr=False)
    _checked: pl.LazyFrame = field(repr=False)
    _schema: pl.Schema = field(repr=False)
    _issues: tuple[_BoundIssue, ...] = field(repr=False)
    _validation_key: str | None = field(repr=False)
    _reject: _RejectPlan | None = field(repr=False)
    _error: _ErrorTarget | None = field(repr=False)
    _source_format: _Format = field(repr=False)
    _sink: _SinkConfig = field(repr=False)
    _abort_at_checkpoint: bool = field(repr=False)
    _manifest: _Destination | None = field(repr=False)
    _scope: _PathScope | None = field(repr=False)
    _scratch: Path | None = field(repr=False)
    _text: _TextExecution | None = field(repr=False)

    def explain(self) -> str:
        """Describe the planned execution without running a sink."""
        steps = "\n".join(
            f"  {step.id}: {step.plugin}"
            + (
                f" -> {step.output}"
                if isinstance(step, (ResolvedExpression, ResolvedPythonBatch))
                else ""
            )
            for step in self._steps
        )
        header = (
            f"{self._source_format.label} scan: {self.source_file}\nSteps:\n{steps or '  (none)'}\n"
        )
        execution = (
            "Polars with global duplicate processing"
            if any(isinstance(step, _ResolvedRecords) for step in self._steps)
            else "Polars streaming"
        )
        if self._manifest is not None:
            header += f"Generation manifest: {self._manifest.path}\n"
        if self._reject is not None:
            diagnostics = (
                _Diagnostics(self._error.destination.path, self._error.format)
                if self._error is not None
                else None
            )
            logical_io = self._reject.explain(
                self.output_file, self._sink.format.label, diagnostics
            )
            action = "abort on issue" if self._abort_at_checkpoint else "reject rows"
            return f"{header}Mode: {execution}, {action} at issue checkpoints\n{logical_io}"
        return (
            f"{header}Mode: {execution}, abort on issue\n"
            f"{self._sink.format.label} sink: {self.output_file} (overwrite={self.overwrite})\n"
            f"{self._checked.explain(engine='streaming')}"
        )

    def run(self) -> ExecutionReport:
        """Stream to a private file and publish only after validation succeeds."""
        with _file_errors(ErrorOperation.RUN):
            try:
                return self._run_with_source_errors()
            except PolarsError as cause:
                if isinstance(cause, DataMorphError):
                    raise
                raise ExecutionError("pipeline execution failed") from cause

    def _run_with_source_errors(self) -> ExecutionReport:
        if self._text is None:
            return self._run()
        source_error: DataMorphError | None = None

        def capture(failure: DataMorphError) -> None:
            nonlocal source_error
            source_error = failure

        execution = self._text.bind(self, capture)
        try:
            return execution._run()
        except PolarsError as cause:
            if source_error is not None and not isinstance(cause, DataMorphError):
                raise source_error from cause
            raise

    def _run(self) -> ExecutionReport:
        output = _Destination(self.output_file, self.overwrite)
        self._check_source()
        if self._manifest is not None:
            return self._run_generation(self._manifest)
        output.check(require_absent=True)
        output_version = output.snapshot() if output.overwrite else None
        error = self._error.destination if self._error is not None else None
        if error is not None:
            error.check(require_absent=True)
            self._check_missing_names(output.path, error.path)
        error_version = error.snapshot() if error is not None and error.overwrite else None
        with ExitStack() as stack:
            staged = self._stage(stack, self.output_file.parent) / f"output.{self._sink.format}"
            diagnostics = None
            if self._error is not None:
                directory = self._stage(stack, self._error.destination.path.parent)
                diagnostics = _Diagnostics(
                    directory / f"errors.{self._error.format}", self._error.format
                )
            report = self._write(staged, diagnostics, self._checkpoint_directory(stack))
            self._check_source()
            output.publish(staged, output_version)
            if error is not None and diagnostics is not None:
                try:
                    error.publish(diagnostics.path, error_version)
                except OSError as exc:
                    raise PartialPublicationError(self.output_file, error.path) from exc
        return report

    def _run_generation(self, target: _Destination) -> ExecutionReport:
        target.check(require_absent=True)
        expected = target.snapshot() if target.overwrite else None
        parent = target.path.parent
        with ExitStack() as stack:
            workspace = self._stage(stack, parent)
            output = workspace / f"output.{self._sink.format}"
            diagnostics = (
                _Diagnostics(workspace / f"errors.{self._error.format}", self._error.format)
                if self._error is not None
                else None
            )
            report = self._write(output, diagnostics, self._checkpoint_directory(stack))
            self._check_source()
            with _file_errors(ErrorOperation.PUBLISH, target.path):
                return self._publish_generation(target, expected, output, diagnostics, report)

    def _publish_generation(
        self,
        target: _Destination,
        expected: _SourceVersion | None,
        output: Path,
        diagnostics: _Diagnostics | None,
        report: ExecutionReport,
    ) -> ExecutionReport:
        workspace = output.parent
        artifacts = workspace / "artifacts"
        artifacts.mkdir(mode=0o700)
        errors = (
            _write_artifact(diagnostics.path, artifacts, self._error.destination.path.name)
            if diagnostics is not None and self._error is not None
            else None
        )
        manifest = PublicationManifest(
            schema_version=1,
            run_id=uuid4(),
            output=_write_artifact(output, artifacts, self.output_file.name),
            errors=errors,
            input_rows=report.input_rows,
            output_rows=report.output_rows,
            rejected_rows=report.rejected_rows,
            duplicate_rows_removed=report.duplicate_rows_removed,
            error_count=report.error_count,
            error_counts_by_code=dict(report.error_counts_by_code),
        )
        pending = workspace / "manifest.json"
        _write_manifest(pending, manifest)
        _sync_directory(artifacts)
        _sync_directory(workspace)
        generation = target.path.parent / manifest.generation
        with _publication_lock(target.path.parent):
            artifacts.rename(generation)
            _sync_directory(target.path.parent)
            target.commit(pending, expected, durable=True)
            try:
                _sync_directory(target.path.parent)
            except OSError as exc:
                raise PublicationDurabilityError(target.path) from exc
        return replace(
            report,
            output_file=generation / manifest.output.name,
            error_file=generation / errors.name if errors is not None else None,
            manifest_file=target.path,
        )

    @staticmethod
    def _check_missing_names(output: Path, error: Path) -> None:
        if (
            _stat(output, follow_symlinks=False) is None
            and _stat(error, follow_symlinks=False) is None
            and _same_file(output.parent, error.parent)
            and _missing_names_alias(output.parent, output.name, error.name)
        ):
            raise ConfigurationError("source, result and error sink must designate different files")

    @staticmethod
    def _stage(stack: ExitStack, parent: Path) -> Path:
        directory = TemporaryDirectory(prefix=".datamorph-run-", dir=parent)
        path = Path(directory.name)

        def cleanup() -> None:
            try:
                directory.cleanup()
            except OSError as exc:
                if exc.errno != errno.ENOTEMPTY:
                    raise
                # Polars can open the valid partition while aborting a failing one.
                directory.cleanup()

        with ExitStack() as staged:
            try:
                _secure_workspace(path)
                staged.enter_context(_hold_workspace(path))
            except BaseException:
                cleanup()
                raise
            staged.callback(cleanup)
            stack.callback(staged.pop_all().close)
        return path

    def _checkpoint_directory(self, stack: ExitStack) -> Path | None:
        if self._scratch is None or self._reject is None:
            return None
        return self._stage(stack, self._scratch)

    def _write(
        self, staged: Path, diagnostics: _Diagnostics | None, scratch: Path | None = None
    ) -> ExecutionReport:
        if self._reject is not None:
            counts = self._reject.write(
                staged,
                diagnostics,
                self._write_result,
                write_checkpoint=self._write_parquet_result,
                abort=self._abort if self._abort_at_checkpoint else None,
                scratch=scratch,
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
                error_file=self._error.destination.path if self._error is not None else None,
                duplicate_rows_removed=counts.duplicate_rows_removed,
            )
        rows = self._write_checked(staged)
        return ExecutionReport(
            input_rows=rows,
            output_rows=rows,
            rejected_rows=0,
            error_count=0,
            error_counts_by_code=MappingProxyType({}),
            output_file=self.output_file,
            error_file=None,
        )

    def _check_source(self) -> None:
        if self._scope is not None:
            self._scope.check()
        # Polars caches the Parquet metadata read during schema collection.
        version = _check_paths(
            self.source_file, _Destination(self.output_file, self.overwrite), self._error
        )
        if version != self._source_version:
            raise SourceChangedError(f"source changed after compile; recompile: {self.source_file}")
        if self._manifest is not None and _same_file(self.source_file, self._manifest.path):
            raise ValueError("source and publication manifest must designate different files")

    def _write_parquet_result(self, frame: pl.LazyFrame, staged: Path) -> int:
        if self._source_format is _Format.PARQUET:
            return _write_parquet(frame, staged)
        return _write_adaptive_parquet(frame, staged)

    def _write_result(self, frame: pl.LazyFrame, staged: Path) -> int:
        if isinstance(self._sink, ParquetSink):
            return self._write_parquet_result(frame, staged)
        return _write_text(frame, staged, self._schema, self._sink)

    def _write_checked(self, staged: Path) -> int:
        if not isinstance(self._sink, ParquetSink):
            return _write_text(
                self._checked, staged, self._schema, self._sink, validate=self._validate_batch
            )
        if self._source_format is not _Format.PARQUET:
            return _write_adaptive_parquet(self._checked, staged, validate=self._validate_batch)
        rows: int | None = None

        def finished(result: SinkedPathsCallbackArgs) -> None:
            nonlocal rows
            # Polars reports counts from the writer. Its native IdxSize is UInt64
            # in the big-index runtime, and the UInt32 reader rejects larger files.
            if len(result.paths) > 1:
                raise RuntimeError("expected at most one Parquet output")
            rows = result.paths[0].num_rows if result.paths else 0

        target: Path | pl.PartitionBy = staged
        if self._validation_key is not None:
            target = pl.PartitionBy(
                staged.parent,
                key=self._validation_key,
                include_key=False,
                approximate_bytes_per_file=None,
                file_path_provider=lambda args: self._staging_name(args, staged.name),
            )
        self._checked.sink_parquet(
            target,
            row_group_size=ROW_GROUP_SIZE,
            engine="streaming",
            sinked_paths_callback=finished,
        )
        if rows is None:
            raise RuntimeError("Polars did not report the completed Parquet sink")
        # A keyed sink does not open a file if the source is empty.
        if self._validation_key is not None and rows == 0:
            pl.LazyFrame(schema=self._schema).sink_parquet(staged, engine="streaming")
        return rows

    def _staging_name(self, args: FileProviderArgs, filename: str) -> str:
        # The callback sees only file metadata and a single native partition key.
        self._validate_issue(args.partition_keys.item())
        if args.index_in_partition != 0:
            raise RuntimeError("Parquet sink attempted to split the output")
        return filename

    def _validate_batch(self, batch: pl.DataFrame) -> pl.DataFrame:
        if self._validation_key is None:
            return batch
        codes = batch[self._validation_key]
        invalid = codes.filter(codes != 0)
        if len(invalid):
            self._validate_issue(invalid[0])
        return batch.drop(self._validation_key)

    def _validate_issue(self, code: int) -> None:
        if code > len(self._issues):
            issue = self._issues[code - len(self._issues) - 1]
            raise issue.null_mask()
        if code:
            self._abort(self._issues[code - 1])

    @staticmethod
    def _abort(issue: _BoundIssue) -> Never:
        raise PipelineAbort(
            issue.rule.code,
            issue.step_id,
            issue.plugin_id,
            issue.rule.field,
            issue.rule.message,
        )


def _internal_names(reserved: set[str]) -> Iterator[str]:
    for index in count():
        name = f"__datamorph_issue_{index}"
        if name not in reserved:
            yield name


def _project_output(
    frame: pl.LazyFrame,
    columns: list[str],
    issues: Sequence[_BoundIssue],
    key: str | None,
) -> pl.LazyFrame:
    output = cs.by_name(*columns)
    if key is None:
        return frame.select(output)
    # One native UInt64 partition key per row. Only the valid partition can
    # open a writer, so validation stays in the same backpressured sink path.
    # Check all null masks before considering any true mask on the same row.
    code = pl.coalesce(
        *(
            pl.when(pl.col(issue.alias).is_null()).then(pl.lit(index, dtype=pl.UInt64))
            for index, issue in enumerate(issues, start=len(issues) + 1)
        ),
        *(
            pl.when(pl.col(issue.alias)).then(pl.lit(index, dtype=pl.UInt64))
            for index, issue in enumerate(issues, start=1)
        ),
        pl.lit(0, dtype=pl.UInt64),
    )
    return frame.select(output, code.alias(key))


def _index_source(frame: pl.LazyFrame, index: str) -> pl.LazyFrame:
    return frame.with_row_index(index).with_columns(pl.col(index).cast(pl.UInt64))


@dataclass(frozen=True, slots=True)
class _TextExecution:
    reader: _TextReader
    steps: tuple[_CompiledStep, ...]

    def bind(
        self, plan: ExecutionPlan, report_error: Callable[[DataMorphError], None]
    ) -> ExecutionPlan:
        # A new source callback per run communicates typed read errors across
        # the Python/Polars boundary without shared mutable state or rescanning.
        frame = self.reader.scan(report_error)
        if plan._reject is not None:
            reject = replace(plan._reject, source=_index_source(frame, plan._reject.index))
            return replace(plan, _reject=reject)
        for step in self.steps:
            frame = step.apply(frame)
        checked = _project_output(frame, list(plan._schema), plan._issues, plan._validation_key)
        return replace(plan, _checked=checked)


def _compile_expression(
    frame: pl.LazyFrame,
    step: ResolvedExpression | ResolvedPythonBatch,
    schema: pl.Schema,
    names: Iterator[str],
    *,
    diagnostics: _DiagnosticPolicy,
    batch_size: int,
) -> tuple[_CompiledExpression, pl.LazyFrame, pl.Schema]:
    if isinstance(step, ResolvedPythonBatch):
        packed, result = _build_batch(step, schema, batch_size, next(names))
    else:
        packed, result = None, step.build(schema)
    compiled = _CompiledExpression(
        step.id,
        result.value.alias(step.output),
        tuple(_bind_issue(step, rule, names, diagnostics) for rule in result.issues),
        packed,
    )
    checked = compiled.apply(frame)
    try:
        checked_schema = checked.collect_schema()
    except PolarsError as exc:
        raise StepValidationError(
            f"step {step.id!r}, plugin {step.plugin!r}: invalid expression schema"
        ) from exc
    for issue in compiled.issues:
        if checked_schema.get(issue.alias) != pl.Boolean:
            raise StepValidationError(
                f"step {step.id!r}, plugin {step.plugin!r}: issue {issue.rule.code!r} "
                "must have a Boolean mask"
            )
    dtype = checked_schema[step.output]
    _check_parquet_type(step.output, dtype)
    return compiled, checked, pl.Schema({**schema, step.output: dtype})


def _bind_issue(
    step: ResolvedExpression | ResolvedPythonBatch,
    rule: IssueRule,
    names: Iterator[str],
    diagnostics: _DiagnosticPolicy,
) -> _BoundIssue:
    value = diagnostics.value(rule.field) if rule.raw_value is not None else None
    return _BoundIssue(
        next(names), step.id, step.plugin, rule, next(names) if value is not None else None, value
    )


def _compile_columns(
    frame: pl.LazyFrame, step: _ResolvedColumns, schema: pl.Schema
) -> tuple[_CompiledColumns, pl.LazyFrame, pl.Schema]:
    columns = step.bind(schema)
    # Keep the original row index and any pending masks through the projection.
    private = tuple(name for name in frame.collect_schema() if name not in schema)
    compiled = _CompiledColumns(
        step.id,
        (
            *(column.expression() for column in columns),
            *(pl.col(name) for name in private),
        ),
    )
    return (
        compiled,
        compiled.apply(frame),
        pl.Schema({column.target: schema[column.source] for column in columns}),
    )


def _reserve_names(schema: pl.Schema, steps: tuple[_EngineStep, ...]) -> Iterator[str]:
    reserved = set(schema)
    for step in steps:
        if isinstance(step, _ResolvedColumns):
            reserved.update(step.operation.targets)
        elif isinstance(step, _ResolvedRecords):
            if isinstance(step.operation, _Mark):
                reserved.add(step.operation.output)
        else:
            reserved.add(step.output)
    return _internal_names(reserved)


def _compile_steps(
    frame: pl.LazyFrame,
    schema: pl.Schema,
    steps: tuple[_EngineStep, ...],
    names: Iterator[str],
    *,
    reject_rows: bool,
    diagnostics: _DiagnosticPolicy,
    batch_size: int,
) -> tuple[tuple[_CompiledStep, ...], pl.LazyFrame, pl.Schema]:
    compiled_steps: list[_CompiledStep] = []
    for step in steps:
        if isinstance(step, _ResolvedColumns):
            projection, frame, schema = _compile_columns(frame, step, schema)
            compiled_steps.append(projection)
        elif isinstance(step, _ResolvedRecords):
            schema = step.schema(schema)
            records = _CompiledRecords(step.id, step.operation)
            frame = records.apply(frame)
            compiled_steps.append(records)
        else:
            expression, frame, schema = _compile_expression(
                frame, step, schema, names, diagnostics=diagnostics, batch_size=batch_size
            )
            if reject_rows and expression.issues:
                frame = _Checkpoint(frame, expression.issues).valid()
            compiled_steps.append(expression)
    return tuple(compiled_steps), frame, schema


@dataclass(frozen=True, slots=True)
class Pipeline:
    config: PipelineConfig
    registry: PluginRegistry = _DEFAULT_REGISTRY
    filesystem: FileSystemPolicy | None = None
    diagnostic_key: bytes | None = field(default=None, repr=False)

    def compile(self) -> ExecutionPlan:
        """Resolve the steps and validate the source and result schemas."""
        with _file_errors(ErrorOperation.COMPILE):
            return self._compile()

    def _compile(self) -> ExecutionPlan:
        scope = self._scope()
        source_config = self.config.source
        sink_config = self.config.sink
        source = source_config.path.resolve()
        sink = sink_config.path
        target = _Destination(sink.parent.resolve() / sink.name, sink_config.overwrite)
        settings = self.config.error_handling
        error = self._error_target()
        source_version = _check_paths(source, target, error)
        manifest = self._manifest(source, target, error)
        reader = (
            None
            if isinstance(source_config, ParquetSource)
            else _text_reader(source, source_config)
        )
        frame = _scan(source) if reader is None else reader.scan()
        try:
            schema = frame.collect_schema()
        except PolarsError as exc:
            raise SchemaError("could not read the source schema") from exc
        if not schema:
            raise SchemaError("source must have at least one column")
        for name, dtype in schema.items():
            _check_parquet_type(name, dtype)
        resolved_steps = tuple(self._resolve(step) for step in self.config.steps)
        names = _reserve_names(schema, resolved_steps)
        removes_duplicates = any(
            isinstance(step, _ResolvedRecords) and isinstance(step.operation, _Remove)
            for step in resolved_steps
        )
        staged_checks = removes_duplicates or settings.action is _Action.REJECT_ROW
        reject_index = next(names) if staged_checks else None
        diagnostics = _DiagnosticPolicy(
            error is not None and settings.include_raw_value,
            settings.raw_value_rules,
            self.diagnostic_key,
        )
        source_step: _CompiledSource | None = None
        if reader is not None and settings.action is _Action.REJECT_ROW:
            source_step = reader.bind_rejections(names, diagnostics)
            reader = replace(reader, issues=source_step.issues)
            frame = reader.scan()
        indexed_source = _index_source(frame, reject_index) if reject_index is not None else frame
        frame = (
            _Checkpoint(indexed_source, source_step.issues).valid()
            if source_step is not None
            else indexed_source
        )
        compiled_steps, frame, schema = _compile_steps(
            frame,
            schema,
            resolved_steps,
            names,
            reject_rows=reject_index is not None,
            diagnostics=diagnostics,
            batch_size=self.config.execution.python_batch_size,
        )
        issues = [issue for step_plan in compiled_steps for issue in step_plan.issues]
        reject = None
        if reject_index is not None:
            stages = compiled_steps if source_step is None else (source_step, *compiled_steps)
            reject = _RejectPlan(
                indexed_source, stages, reject_index, tuple(schema), removes_duplicates
            )
        key = next(names) if issues and reject is None else None
        if not isinstance(sink_config, ParquetSink):
            _check_text_schema(schema, sink_config)
        plan = ExecutionPlan(
            source,
            target.path,
            target.overwrite,
            source_version,
            resolved_steps,
            _project_output(frame, list(schema), issues, key),
            schema,
            tuple(issues),
            key,
            reject,
            error,
            source_config.format,
            sink_config,
            removes_duplicates and settings.action is _Action.ABORT,
            manifest,
            scope,
            self.config.execution.scratch_directory.resolve()
            if self.config.execution.scratch_directory is not None
            else None,
            _TextExecution(reader, compiled_steps) if reader is not None else None,
        )
        plan._check_source()
        return plan

    def _error_target(self) -> _ErrorTarget | None:
        sink = self.config.error_handling.sink
        if sink is None:
            return None
        path = sink.path
        return _ErrorTarget(
            _Destination(path.parent.resolve() / path.name, sink.overwrite),
            sink.format,
        )

    def _scope(self) -> _PathScope | None:
        if self.filesystem is None:
            return None
        sinks = [self.config.sink.path.absolute()]
        if self.config.error_handling.sink is not None:
            sinks.append(self.config.error_handling.sink.path.absolute())
        if self.config.publication is not None:
            sinks.append(self.config.publication.manifest.absolute())
        scratch = self.config.execution.scratch_directory
        scope = _PathScope(
            self.filesystem,
            self.config.source.path.absolute(),
            tuple(sinks),
            scratch.absolute() if scratch is not None else None,
        )
        scope.check()
        return scope

    def _manifest(
        self, source: Path, target: _Destination, error: _ErrorTarget | None
    ) -> _Destination | None:
        config = self.config.publication
        if config is None:
            return None
        if os.name != "posix":
            raise ValueError("generation publication requires POSIX directory sync and locking")
        path = config.manifest.parent.resolve() / config.manifest.name
        destinations = (target,) if error is None else (target, error.destination)
        names = {path.name.casefold()}
        if _same_file(source, path):
            raise ValueError("source and publication manifest must designate different files")
        for destination in destinations:
            name = destination.path.name
            _validate_artifact_name(name)
            if not destination.path.parent.samefile(path.parent):
                raise ValueError("generation sinks and manifest must share one existing directory")
            if name.casefold() in names or _same_file(destination.path, path):
                raise ValueError("generation sink and manifest filenames must be distinct")
            names.add(name.casefold())
        return _Destination(path, config.overwrite)

    def _resolve(self, step: Step) -> _EngineStep:
        resolved = self.registry.resolve(step)
        if isinstance(resolved, (_ResolvedColumns, _ResolvedRecords)):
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
        if self.config.error_handling.action is _Action.REJECT_ROW and not manifest.deterministic:
            raise StepValidationError(
                f"step {step.id!r}, plugin {step.plugin!r}: "
                "reject_row requires a deterministic expression"
            )
        return resolved

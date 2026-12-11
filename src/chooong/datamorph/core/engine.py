"""Compile and execute single-file pipelines."""

from __future__ import annotations

import errno
import os
import stat
from collections.abc import Iterator, Mapping
from contextlib import ExitStack
from dataclasses import dataclass, field
from itertools import count
from pathlib import Path
from tempfile import TemporaryDirectory
from types import MappingProxyType
from typing import Final, Never

import polars as pl
import polars.selectors as cs
from polars.exceptions import PolarsError
from polars.io.partition import FileProviderArgs, SinkedPathsCallbackArgs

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
from chooong.datamorph.core.parquet import ROW_GROUP_SIZE, _write_adaptive_parquet
from chooong.datamorph.core.plugin_api import (
    PluginBackend,
    ResolvedExpression,
    ResolvedPythonBatch,
    ResolvedStep,
    Step,
    StepValidationError,
)
from chooong.datamorph.core.publication import _missing_names_alias, _publication_lock
from chooong.datamorph.core.registry import PluginRegistry
from chooong.datamorph.core.reject import (
    _BoundIssue,
    _Checkpoint,
    _CompiledColumns,
    _CompiledExpression,
    _CompiledRecords,
    _CompiledStep,
    _Diagnostics,
    _RejectPlan,
    _scan,
    _write_parquet,
)
from chooong.datamorph.core.schema import _check_parquet_type
from chooong.datamorph.core.text_io import _check_text_schema, _scan_text, _write_text
from chooong.datamorph.plugins.columns.projection import _ResolvedColumns
from chooong.datamorph.plugins.records import _Mark, _Remove, _ResolvedRecords

_DEFAULT_REGISTRY: Final = PluginRegistry.with_core()
type _EngineStep = ResolvedExpression | ResolvedPythonBatch | _ResolvedColumns | _ResolvedRecords


class PipelineAbort(RuntimeError):
    """A rule rejected the run before publication."""

    def __init__(
        self, code: str, step_id: str, plugin_id: str, field: str | None, message: str
    ) -> None:
        self.code = code
        self.step_id = step_id
        self.plugin_id = plugin_id
        self.field = field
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


class PartialPublicationError(RuntimeError):
    """The output was published before publishing diagnostics failed."""

    def __init__(self, output_file: Path, error_file: Path) -> None:
        self.output_file = output_file
        self.error_file = error_file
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


def _occupied(path: Path) -> FileExistsError:
    return FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), path)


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
        if not self.overwrite or expected is None:
            # A free name always uses no-clobber, even if overwrite was enabled.
            os.link(staged, self.path)
            return
        with _publication_lock(self.path.parent):
            if self.snapshot() != expected:
                raise _occupied(self.path)
            staged.replace(self.path)


@dataclass(frozen=True, slots=True)
class _ErrorTarget:
    destination: _Destination
    format: _ErrorFormat


def _check_paths(source: Path, output: _Destination, error: _ErrorTarget | None) -> _SourceVersion:
    source_stat = source.stat()
    if not stat.S_ISREG(source_stat.st_mode):
        raise ValueError(f"source must be a regular file: {source}")
    if _same_file(source, output.path):
        raise ValueError("source and sink must designate different files")
    output.check()
    if error is not None:
        path = error.destination.path
        if _same_file(source, path) or _same_file(output.path, path):
            raise ValueError("source, result and error sink must designate different files")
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
        output = _Destination(self.output_file, self.overwrite)
        self._check_source()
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
            report = self._write(staged, diagnostics)
            self._check_source()
            output.publish(staged, output_version)
            if error is not None and diagnostics is not None:
                try:
                    error.publish(diagnostics.path, error_version)
                except OSError as exc:
                    raise PartialPublicationError(self.output_file, error.path) from exc
        return report

    @staticmethod
    def _check_missing_names(output: Path, error: Path) -> None:
        if (
            _stat(output, follow_symlinks=False) is None
            and _stat(error, follow_symlinks=False) is None
            and _same_file(output.parent, error.parent)
            and _missing_names_alias(output.parent, output.name, error.name)
        ):
            raise ValueError("source, result and error sink must designate different files")

    @staticmethod
    def _stage(stack: ExitStack, parent: Path) -> Path:
        directory = TemporaryDirectory(prefix=".datamorph-", dir=parent)

        def cleanup() -> None:
            try:
                directory.cleanup()
            except OSError as exc:
                if exc.errno != errno.ENOTEMPTY:
                    raise
                # Polars can open the valid partition while aborting a failing one.
                directory.cleanup()

        stack.callback(cleanup)
        return Path(directory.name)

    def _write(self, staged: Path, diagnostics: _Diagnostics | None) -> ExecutionReport:
        if self._reject is not None:
            counts = self._reject.write(
                staged,
                diagnostics,
                self._write_result,
                write_checkpoint=self._write_parquet_result,
                abort=self._abort if self._abort_at_checkpoint else None,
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
        # Polars caches the Parquet metadata read during schema collection.
        version = _check_paths(
            self.source_file, _Destination(self.output_file, self.overwrite), self._error
        )
        if version != self._source_version:
            raise RuntimeError(f"source changed after compile; recompile: {self.source_file}")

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
    issues: list[_BoundIssue],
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


def _compile_expression(
    frame: pl.LazyFrame,
    step: ResolvedExpression | ResolvedPythonBatch,
    schema: pl.Schema,
    names: Iterator[str],
    *,
    include_raw: bool,
    batch_size: int,
) -> tuple[_CompiledExpression, pl.LazyFrame, pl.Schema]:
    if isinstance(step, ResolvedPythonBatch):
        packed, result = _build_batch(step, schema, batch_size, next(names))
    else:
        packed, result = None, step.build(schema)
    compiled = _CompiledExpression(
        step.id,
        result.value.alias(step.output),
        tuple(
            _BoundIssue(
                next(names),
                step.id,
                step.plugin,
                rule,
                next(names) if include_raw and rule.raw_value is not None else None,
            )
            for rule in result.issues
        ),
        packed,
    )
    checked = compiled.apply(frame)
    try:
        checked_schema = checked.collect_schema()
    except PolarsError as exc:
        raise StepValidationError(
            f"step {step.id!r}, plugin {step.plugin!r}: invalid expression schema: {exc}"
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
    include_raw: bool,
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
                frame, step, schema, names, include_raw=include_raw, batch_size=batch_size
            )
            if reject_rows and expression.issues:
                frame = _Checkpoint(frame, expression.issues).valid()
            compiled_steps.append(expression)
    return tuple(compiled_steps), frame, schema


@dataclass(frozen=True, slots=True)
class Pipeline:
    config: PipelineConfig
    registry: PluginRegistry = _DEFAULT_REGISTRY

    def compile(self) -> ExecutionPlan:
        """Resolve the steps and validate the source and result schemas."""
        source_config = self.config.source
        sink_config = self.config.sink
        source = source_config.path.resolve()
        sink = sink_config.path
        target = _Destination(sink.parent.resolve() / sink.name, sink_config.overwrite)
        settings = self.config.error_handling
        error = None
        if settings.sink is not None:
            path = settings.sink.path
            error = _ErrorTarget(
                _Destination(path.parent.resolve() / path.name, settings.sink.overwrite),
                settings.sink.format,
            )
        source_version = _check_paths(source, target, error)
        frame = (
            _scan(source)
            if isinstance(source_config, ParquetSource)
            else _scan_text(source, source_config)
        )
        schema = frame.collect_schema()
        if not schema:
            raise ValueError("source must have at least one column")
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
        indexed_source = frame
        if reject_index is not None:
            indexed_source = frame.with_row_index(reject_index).with_columns(
                pl.col(reject_index).cast(pl.UInt64)
            )
        compiled_steps, frame, schema = _compile_steps(
            indexed_source,
            schema,
            resolved_steps,
            names,
            reject_rows=reject_index is not None,
            include_raw=error is not None and settings.include_raw_value,
            batch_size=self.config.execution.python_batch_size,
        )
        issues = [issue for step_plan in compiled_steps for issue in step_plan.issues]
        reject = None
        if reject_index is not None:
            reject = _RejectPlan(
                indexed_source, compiled_steps, reject_index, tuple(schema), removes_duplicates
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
        )
        plan._check_source()
        return plan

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
                f"a row-preserving, streamable expression or a bundled pipeline operation (got "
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

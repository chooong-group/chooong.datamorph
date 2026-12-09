"""Compile and execute single-file, row-preserving Parquet pipelines."""

from __future__ import annotations

import errno
import os
import stat
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from itertools import count
from pathlib import Path
from tempfile import TemporaryDirectory
from types import MappingProxyType
from typing import Final

import polars as pl
import polars.selectors as cs
from polars.exceptions import PolarsError
from polars.io.partition import FileProviderArgs, SinkedPathsCallbackArgs

from chooong.datamorph._config import PipelineConfig
from chooong.datamorph.plugins import (
    ExpressionResult,
    IssueRule,
    PluginBackend,
    PluginExecutionError,
    PluginRegistry,
    ResolvedExpression,
    Step,
    StepValidationError,
)

_ROW_GROUP_SIZE: Final = 8_192
_DEFAULT_REGISTRY: Final = PluginRegistry.with_core()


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


@dataclass(frozen=True, slots=True)
class _BoundIssue:
    alias: str
    step_id: str
    plugin_id: str
    rule: IssueRule

    def abort(self) -> PipelineAbort:
        return PipelineAbort(
            self.rule.code, self.step_id, self.plugin_id, self.rule.field, self.rule.message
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


def _check_paths(source: Path, target: Path, *, require_absent: bool = False) -> _SourceVersion:
    source_stat = source.stat()
    if not stat.S_ISREG(source_stat.st_mode):
        raise ValueError(f"source must be a regular Parquet file: {source}")
    if source.resolve() == target.resolve():
        raise ValueError("source and sink must designate different files")
    try:
        target_stat = target.stat()
    except FileNotFoundError:
        target_stat = None
    if target_stat is not None and os.path.samestat(source_stat, target_stat):
        raise ValueError("source and sink must designate different files")
    if require_absent and (target_stat is not None or target.is_symlink()):
        raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), target)
    if target_stat is not None and not stat.S_ISREG(target_stat.st_mode):
        raise ValueError(f"sink must be a regular Parquet file: {target}")
    return _SourceVersion.from_stat(source_stat)


@dataclass(frozen=True, slots=True, eq=False)
class ExecutionPlan:
    """Reusable lazy plan with isolated state for every call to run()."""

    source_file: Path
    output_file: Path
    overwrite: bool
    _source_version: _SourceVersion = field(repr=False)
    _steps: tuple[ResolvedExpression, ...] = field(repr=False)
    _checked: pl.LazyFrame = field(repr=False)
    _schema: pl.Schema = field(repr=False)
    _issues: tuple[_BoundIssue, ...] = field(repr=False)
    _validation_key: str | None = field(repr=False)

    def explain(self) -> str:
        """Describe the optimized plan without running a sink."""
        steps = "\n".join(f"  {step.id}: {step.plugin} -> {step.output}" for step in self._steps)
        return (
            f"Parquet scan: {self.source_file}\n"
            f"Steps:\n{steps or '  (none)'}\n"
            "Mode: Polars streaming, abort on issue\n"
            f"Parquet sink: {self.output_file} (overwrite={self.overwrite})\n"
            f"{self._checked.explain(engine='streaming')}"
        )

    def run(self) -> ExecutionReport:
        """Stream to a private file and publish only after validation succeeds."""
        self._check_source(require_absent=not self.overwrite)
        with TemporaryDirectory(prefix=".datamorph-", dir=self.output_file.parent) as directory:
            staged = Path(directory) / "output.parquet"
            rows = self._write_checked(staged)
            self._check_source()
            if self.overwrite:
                staged.replace(self.output_file)
            else:
                # An atomic link fails if another run has already published the name.
                os.link(staged, self.output_file)

        return ExecutionReport(
            input_rows=rows,
            output_rows=rows,
            rejected_rows=0,
            error_count=0,
            error_counts_by_code=MappingProxyType({}),
            output_file=self.output_file,
            error_file=None,
        )

    def _check_source(self, *, require_absent: bool = False) -> None:
        # Polars caches the Parquet metadata read during schema collection.
        version = _check_paths(self.source_file, self.output_file, require_absent=require_absent)
        if version != self._source_version:
            raise RuntimeError(f"source changed after compile; recompile: {self.source_file}")

    def _write_checked(self, staged: Path) -> int:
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
            row_group_size=_ROW_GROUP_SIZE,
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
        code: int = args.partition_keys.item()
        if code > len(self._issues):
            issue = self._issues[code - len(self._issues) - 1]
            raise PluginExecutionError(
                f"step {issue.step_id!r}, plugin {issue.plugin_id!r}: "
                f"issue {issue.rule.code!r} produced a null mask value"
            )
        if code:
            raise self._issues[code - 1].abort()
        if args.index_in_partition != 0:
            raise RuntimeError("Parquet sink attempted to split the output")
        return filename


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


def _check_step(step: Step, resolved: ResolvedExpression, schema: pl.Schema) -> None:
    for role, name in step.inputs.items():
        if name not in schema:
            raise StepValidationError(
                f"step {step.id!r}, plugin {step.plugin!r}: missing input column {name!r} "
                f"for role {role!r}"
            )
    for constraint in resolved.manifest.input_dtypes:
        name = step.inputs[constraint.role]
        if schema[name] != constraint.dtype:
            raise StepValidationError(
                f"step {step.id!r}, plugin {step.plugin!r}: input column {name!r} "
                f"requires {constraint.dtype}, got {schema[name]}"
            )


def _compile_step(
    frame: pl.LazyFrame,
    step: ResolvedExpression,
    result: ExpressionResult,
    issues: tuple[_BoundIssue, ...],
) -> tuple[pl.LazyFrame, pl.Schema]:
    checked = frame.with_columns(
        result.value.alias(step.output),
        *(issue.rule.invalid.alias(issue.alias) for issue in issues),
    )
    try:
        schema = checked.collect_schema()
    except PolarsError as exc:
        raise StepValidationError(
            f"step {step.id!r}, plugin {step.plugin!r}: invalid expression schema: {exc}"
        ) from exc
    for issue in issues:
        if schema.get(issue.alias) != pl.Boolean:
            raise StepValidationError(
                f"step {step.id!r}, plugin {step.plugin!r}: issue {issue.rule.code!r} "
                "must have a Boolean mask"
            )
    return checked, schema


@dataclass(frozen=True, slots=True)
class Pipeline:
    config: PipelineConfig
    registry: PluginRegistry = _DEFAULT_REGISTRY

    def compile(self) -> ExecutionPlan:
        """Resolve the steps and check the schema using Parquet metadata."""
        source = self.config.source.path.resolve()
        sink = self.config.sink.path
        target = sink.parent.resolve() / sink.name
        source_version = _check_paths(source, target)
        frame = pl.scan_parquet(
            source, glob=False, hive_partitioning=False, low_memory=True, parallel="none"
        )
        schema = frame.collect_schema()
        columns = list(schema)
        if not columns:
            raise ValueError("source Parquet must have at least one column")
        reserved = set(columns) | {step.output for step in self.config.steps if step.output}
        names = _internal_names(reserved)
        resolved_steps: list[ResolvedExpression] = []
        issues: list[_BoundIssue] = []

        for step in self.config.steps:
            resolved = self.registry.resolve(step)
            manifest = resolved.manifest
            if (
                not isinstance(resolved, ResolvedExpression)
                or manifest.backend is not PluginBackend.POLARS
                or not manifest.row_preserving
                or not manifest.streamable
            ):
                raise StepValidationError(
                    f"step {step.id!r}, plugin {step.plugin!r}: the engine requires "
                    f"a row-preserving, streamable Polars expression (got "
                    f"{manifest.kind}/{manifest.backend}, "
                    f"row_preserving={manifest.row_preserving}, "
                    f"streamable={manifest.streamable})"
                )
            _check_step(step, resolved, schema)
            result = resolved.build()
            step_issues = tuple(
                _BoundIssue(next(names), step.id, step.plugin, rule) for rule in result.issues
            )
            frame, checked_schema = _compile_step(frame, resolved, result, step_issues)
            if resolved.output not in columns:
                columns.append(resolved.output)
            schema = pl.Schema({name: checked_schema[name] for name in columns})
            issues.extend(step_issues)
            resolved_steps.append(resolved)

        key = next(names) if issues else None
        plan = ExecutionPlan(
            source,
            target,
            self.config.sink.overwrite,
            source_version,
            tuple(resolved_steps),
            _project_output(frame, columns, issues, key),
            schema,
            tuple(issues),
            key,
        )
        plan._check_source()
        return plan

"""Compile and execute single-file, row-preserving Parquet pipelines."""

from __future__ import annotations

import os
import stat
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from tempfile import TemporaryDirectory
from types import MappingProxyType
from typing import Final

import polars as pl
import polars.selectors as cs
from polars.exceptions import PolarsError

from chooong.datamorph._builtins import BUILTIN_REGISTRY
from chooong.datamorph._config import PipelineConfig
from chooong.datamorph.plugins import (
    ExpressionResult,
    IssueRule,
    PluginBackend,
    PluginRegistry,
    ResolvedExpression,
    Step,
    StepValidationError,
)

_ROW_GROUP_SIZE: Final = 65_536
_ROW_COUNT: Final = "rows"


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


def _check_paths(source: Path, target: Path) -> _SourceVersion:
    source_stat = source.stat()
    if not stat.S_ISREG(source_stat.st_mode):
        raise ValueError(f"source must be a regular Parquet file: {source}")
    if source.resolve() == target.resolve():
        raise ValueError("source and sink must designate different files")
    try:
        target_stat = target.stat()
    except FileNotFoundError:
        pass
    else:
        if os.path.samestat(source_stat, target_stat):
            raise ValueError("source and sink must designate different files")
        if not stat.S_ISREG(target_stat.st_mode):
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
    _columns: tuple[str, ...] = field(repr=False)
    _issues: tuple[_BoundIssue, ...] = field(repr=False)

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
        self._check_source()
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

    def _check_source(self) -> None:
        # Polars caches the Parquet metadata read during schema collection.
        if _check_paths(self.source_file, self.output_file) != self._source_version:
            raise RuntimeError(f"source changed after compile; recompile: {self.source_file}")

    def _write_checked(self, staged: Path) -> int:
        # Count non-null and null values alike, with UInt64 before the reduction.
        ones = cs.by_name(self._columns[0]).as_expr().is_null().is_not_null().cast(pl.UInt64)
        status = self._checked.select(
            ones.sum().alias(_ROW_COUNT),
            *(pl.col(issue.alias).any() for issue in self._issues),
        )
        output = self._checked.select(cs.by_name(*self._columns)).sink_parquet(
            staged, row_group_size=_ROW_GROUP_SIZE, engine="streaming", lazy=True
        )
        # The streaming multiplexer feeds both consumers from the same evaluated rows.
        summary, _ = pl.collect_all([status, output], engine="streaming")
        for issue in self._issues:
            if summary.item(0, issue.alias):
                raise issue.abort()
        rows: int = summary.item(0, _ROW_COUNT)
        return rows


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
    registry: PluginRegistry = BUILTIN_REGISTRY

    def compile(self) -> ExecutionPlan:
        """Resolve the steps and check the schema using Parquet metadata."""
        source = self.config.source.path.resolve()
        sink = self.config.sink.path
        target = sink.parent.resolve() / sink.name
        source_version = _check_paths(source, target)
        frame = pl.scan_parquet(source, glob=False, hive_partitioning=False, low_memory=True)
        schema = frame.collect_schema()
        columns = list(schema)
        if not columns:
            raise ValueError("source Parquet must have at least one column")
        reserved = set(columns) | {step.output for step in self.config.steps} | {_ROW_COUNT}
        resolved_steps: list[ResolvedExpression] = []
        issues: list[_BoundIssue] = []
        alias_index = 0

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
            step_issues: list[_BoundIssue] = []
            for rule in result.issues:
                alias = f"__datamorph_issue_{alias_index}"
                while alias in reserved:
                    alias_index += 1
                    alias = f"__datamorph_issue_{alias_index}"
                alias_index += 1
                step_issues.append(_BoundIssue(alias, step.id, step.plugin, rule))
            frame, checked_schema = _compile_step(frame, resolved, result, tuple(step_issues))
            if resolved.output not in columns:
                columns.append(resolved.output)
            schema = pl.Schema({name: checked_schema[name] for name in columns})
            issues.extend(step_issues)
            resolved_steps.append(resolved)

        plan = ExecutionPlan(
            source,
            target,
            self.config.sink.overwrite,
            source_version,
            tuple(resolved_steps),
            frame,
            tuple(columns),
            tuple(issues),
        )
        plan._check_source()
        return plan

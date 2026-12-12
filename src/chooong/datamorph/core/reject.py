"""Streaming issue checkpoints for the reject-row execution mode."""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from enum import Enum, auto
from pathlib import Path
from typing import ClassVar, Final, Never

import polars as pl
import polars.selectors as cs
from polars.io.partition import SinkedPathsCallbackArgs

from chooong.datamorph.core.config import _ErrorFormat
from chooong.datamorph.core.diagnostics import _DiagnosticValue
from chooong.datamorph.core.errors import ErrorContext, ErrorOperation
from chooong.datamorph.core.parquet import ROW_GROUP_SIZE
from chooong.datamorph.core.plugin_api import IssueRule, PluginExecutionError
from chooong.datamorph.plugins.records import _RecordsOperation

_ERROR_SCHEMA: Final = pl.Schema(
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


@dataclass(frozen=True, slots=True)
class _BoundIssue:
    alias: str
    step_id: str
    plugin_id: str
    rule: IssueRule
    raw_alias: str | None = None
    diagnostic_value: _DiagnosticValue | None = None

    def null_mask(self) -> PluginExecutionError:
        return PluginExecutionError(
            f"step {self.step_id!r}, plugin {self.plugin_id!r}: "
            f"issue {self.rule.code!r} produced a null mask value",
            context=ErrorContext(
                ErrorOperation.RUN, step_id=self.step_id, plugin_id=self.plugin_id
            ),
        )

    def raw_expression(self) -> tuple[pl.Expr, ...]:
        if self.raw_alias is None or self.rule.raw_value is None or self.diagnostic_value is None:
            return ()
        value = pl.when(pl.col(self.alias)).then(self.rule.raw_value)
        return (self.diagnostic_value.expression(value).alias(self.raw_alias),)

    def event(self) -> pl.Expr:
        raw = pl.col(self.raw_alias) if self.raw_alias is not None else pl.lit(None, pl.String)
        return pl.struct(
            pl.lit(self.step_id).alias("step_id"),
            pl.lit(self.plugin_id).alias("plugin"),
            pl.lit(self.rule.code).alias("code"),
            pl.lit(self.rule.message).alias("message"),
            pl.lit(self.rule.field, pl.String).alias("field"),
            raw.alias("raw_value"),
        )


@dataclass(frozen=True, slots=True)
class _CompiledExpression:
    id: str
    value: pl.Expr
    issues: tuple[_BoundIssue, ...]
    packed: pl.Expr | None = None

    def apply(self, frame: pl.LazyFrame) -> pl.LazyFrame:
        if self.packed is not None:
            frame = frame.with_columns(self.packed)
        masks = tuple(issue.rule.invalid.alias(issue.alias) for issue in self.issues)
        raw = tuple(expr for issue in self.issues for expr in issue.raw_expression())
        # Materialize each mask once before using it to redact non-matching raw values.
        # The value and raw expressions still see the step's original columns.
        if raw:
            frame = frame.with_columns(masks).with_columns(self.value, *raw)
        else:
            frame = frame.with_columns(self.value, *masks)
        if self.packed is not None:
            frame = frame.drop(self.packed.meta.output_name())
        return frame


@dataclass(frozen=True, slots=True)
class _CompiledColumns:
    id: str
    columns: tuple[pl.Expr, ...]
    issues: ClassVar[tuple[_BoundIssue, ...]] = ()

    def apply(self, frame: pl.LazyFrame) -> pl.LazyFrame:
        return frame.select(self.columns)


@dataclass(frozen=True, slots=True)
class _CompiledRecords:
    id: str
    operation: _RecordsOperation
    issues: ClassVar[tuple[_BoundIssue, ...]] = ()

    def apply(self, frame: pl.LazyFrame) -> pl.LazyFrame:
        return self.operation.apply(frame)


@dataclass(frozen=True, slots=True)
class _CompiledSource:
    issues: tuple[_BoundIssue, ...]
    id: ClassVar[str] = "source"

    def apply(self, frame: pl.LazyFrame) -> pl.LazyFrame:
        # A text reader attaches the validation flags while parsing the record.
        return frame


type _CompiledStep = _CompiledExpression | _CompiledColumns | _CompiledRecords | _CompiledSource


def _scan(path: Path) -> pl.LazyFrame:
    return pl.scan_parquet(
        path, glob=False, hive_partitioning=False, low_memory=True, parallel="none"
    )


def _write_parquet(frame: pl.LazyFrame, path: Path) -> int:
    rows: int | None = None

    def finished(result: SinkedPathsCallbackArgs) -> None:
        nonlocal rows
        rows = result.paths[0].num_rows if result.paths else 0

    frame.sink_parquet(
        path, row_group_size=ROW_GROUP_SIZE, engine="streaming", sinked_paths_callback=finished
    )
    if rows is None:
        raise RuntimeError("Polars did not report the completed Parquet sink")
    return rows


@dataclass(frozen=True, slots=True)
class _Diagnostics:
    path: Path
    format: _ErrorFormat

    def write(self, frame: pl.LazyFrame) -> None:
        if self.format is _ErrorFormat.NDJSON:
            frame.sink_ndjson(self.path, engine="streaming")
        else:
            _write_parquet(frame, self.path)
        self.path.chmod(0o600)


@dataclass(frozen=True, slots=True)
class _Rejections:
    output_rows: int
    rejected_rows: int
    by_code: Counter[str]
    duplicate_rows_removed: int


@dataclass(frozen=True, slots=True)
class _Checkpoint:
    frame: pl.LazyFrame
    issues: tuple[_BoundIssue, ...]

    def rejected(self) -> pl.Expr:
        return pl.any_horizontal(pl.col(issue.alias) for issue in self.issues)

    def count(
        self, by_code: Counter[str], abort: Callable[[_BoundIssue], Never] | None = None
    ) -> int:
        # Keep sums wide even when using the default (UInt32) Polars runtime.
        totals = self.frame.select(
            self.rejected().cast(pl.UInt64).sum().alias("rejected_rows"),
            *(
                expr
                for issue in self.issues
                for expr in (
                    pl.col(issue.alias).cast(pl.UInt64).sum().alias(issue.alias),
                    pl.col(issue.alias)
                    .is_null()
                    .cast(pl.UInt64)
                    .sum()
                    .alias(issue.alias + "_null"),
                )
            ),
        ).collect(engine="streaming")
        for issue in self.issues:
            if totals[issue.alias + "_null"].item():
                raise issue.null_mask()
            hits: int = totals[issue.alias].item()
            if hits:
                by_code[issue.rule.code] += hits
        rejected = int(totals.item(0, 0))
        if abort is not None and rejected:
            abort(self._first_issue())
        return rejected

    def valid(self) -> pl.LazyFrame:
        private = [issue.alias for issue in self.issues]
        private.extend(issue.raw_alias for issue in self.issues if issue.raw_alias is not None)
        return self.frame.filter(~self.rejected()).drop(private)

    def _first_issue(self) -> _BoundIssue:
        flags = (
            self.frame.filter(self.rejected())
            .select(pl.col(issue.alias) for issue in self.issues)
            .head(1)
            .collect(engine="streaming")
            .row(0)
        )
        return next(issue for flag, issue in zip(flags, self.issues, strict=True) if flag)

    def events(self, index: str) -> pl.LazyFrame:
        rejected = self.frame.filter(self.rejected())
        position = pl.col(index).alias("record_index")
        if len(self.issues) == 1:
            return rejected.select(position, self.issues[0].event().alias("event")).unnest("event")
        return (
            rejected.select(
                position,
                pl.concat_list(
                    pl.when(pl.col(issue.alias)).then(issue.event()) for issue in self.issues
                )
                .list.drop_nulls()
                .alias("event"),
            )
            .explode("event", empty_as_null=False)
            .unnest("event")
        )


class _DiagnosticRoute(Enum):
    DISABLED = auto()
    EMPTY = auto()
    DIRECT = auto()
    FRAGMENTS = auto()


@dataclass(frozen=True, slots=True)
class _RejectStage:
    step: _CompiledStep
    checkpoint: str | None = None
    fragment: str | None = None


@dataclass(frozen=True, slots=True)
class _RejectPlan:
    source: pl.LazyFrame
    steps: tuple[_CompiledStep, ...]
    index: str
    output_columns: tuple[str, ...]
    removes_duplicates: bool = False

    def _stages(self) -> Iterator[_RejectStage]:
        for number, step in enumerate(self.steps):
            if step.issues:
                yield _RejectStage(step, f"step-{number}.parquet", f"step-{number}-errors.parquet")
            else:
                yield _RejectStage(step)

    def _diagnostic_route(self, *, enabled: bool) -> _DiagnosticRoute:
        if not enabled:
            return _DiagnosticRoute.DISABLED
        checkpoints = sum(bool(step.issues) for step in self.steps)
        if checkpoints == 0:
            return _DiagnosticRoute.EMPTY
        if checkpoints == 1:
            return _DiagnosticRoute.DIRECT
        return _DiagnosticRoute.FRAGMENTS

    def explain(self, output: Path, label: str, diagnostics: _Diagnostics | None) -> str:
        route = self._diagnostic_route(enabled=diagnostics is not None)
        lines = ["Planned logical I/O (physical device traffic is measured separately)"]
        if self.removes_duplicates:
            lines.append("  Count original source rows for duplicate-removal reporting")
        for stage in self._stages():
            lines.append(f"  Evaluate step {stage.step.id!r}")
            if stage.checkpoint is not None:
                lines.extend(
                    (
                        f"    Write Parquet checkpoint {stage.checkpoint}",
                        f"    Read {stage.checkpoint} for counts and null-mask validation",
                    )
                )
                if route in (_DiagnosticRoute.DIRECT, _DiagnosticRoute.FRAGMENTS):
                    lines.append(f"    Read {stage.checkpoint} for diagnostics")
                if route is _DiagnosticRoute.FRAGMENTS:
                    lines.append(f"    Write Parquet error fragment {stage.fragment}")
                elif route is _DiagnosticRoute.DIRECT and diagnostics is not None:
                    lines.append(f"    Write {diagnostics.format} error sink {diagnostics.path}")
                lines.append(f"    Read {stage.checkpoint} for valid rows")
        lines.append(f"  Write {label} result sink {output}")
        if diagnostics is not None and route is not _DiagnosticRoute.DIRECT:
            if route is _DiagnosticRoute.FRAGMENTS:
                lines.append("  Read and concatenate Parquet error fragments")
            elif route is _DiagnosticRoute.EMPTY:
                lines.append("  Create empty diagnostic records with the error schema")
            lines.append(f"  Write {diagnostics.format} error sink {diagnostics.path}")
        return "\n".join(lines)

    def write(
        self,
        output: Path,
        diagnostics: _Diagnostics | None,
        write_result: Callable[[pl.LazyFrame, Path], int],
        *,
        write_checkpoint: Callable[[pl.LazyFrame, Path], int],
        abort: Callable[[_BoundIssue], Never] | None = None,
        scratch: Path | None = None,
    ) -> _Rejections:
        frame = self.source
        route = self._diagnostic_route(enabled=diagnostics is not None)
        checkpoint_path: Path | None = None
        fragments: list[Path] = []
        by_code: Counter[str] = Counter()
        rejected_rows = 0
        source_rows = None
        for stage in self._stages():
            step = stage.step
            frame = step.apply(frame)
            if stage.checkpoint is None:
                continue
            path = (scratch or output.parent) / stage.checkpoint
            checkpoint_rows = write_checkpoint(frame, path)
            if isinstance(step, _CompiledSource):
                source_rows = checkpoint_rows
            if checkpoint_path is not None:
                checkpoint_path.unlink()
            checkpoint_path = path
            checkpoint = _Checkpoint(_scan(path), step.issues)
            rejected_rows += checkpoint.count(by_code, abort)
            if diagnostics is not None:
                events = checkpoint.events(self.index)
                if route is _DiagnosticRoute.DIRECT:
                    diagnostics.write(events)
                elif stage.fragment is not None:
                    fragment = (scratch or diagnostics.path.parent) / stage.fragment
                    _write_parquet(events, fragment)
                    fragments.append(fragment)
            frame = checkpoint.valid()

        rows = write_result(frame.select(cs.by_name(*self.output_columns)), output)
        if checkpoint_path is not None:
            checkpoint_path.unlink()
        if diagnostics is not None:
            self._finish_diagnostics(diagnostics, route, fragments)
        removed = self._duplicate_count(rows, rejected_rows, source_rows)
        return _Rejections(rows, rejected_rows, by_code, removed)

    @staticmethod
    def _finish_diagnostics(
        diagnostics: _Diagnostics, route: _DiagnosticRoute, fragments: list[Path]
    ) -> None:
        if route is _DiagnosticRoute.FRAGMENTS:
            diagnostics.write(pl.concat([_scan(path) for path in fragments], parallel=False))
        elif route is _DiagnosticRoute.EMPTY:
            diagnostics.write(pl.LazyFrame(schema=_ERROR_SCHEMA))

    def _duplicate_count(
        self, output_rows: int, rejected_rows: int, source_rows: int | None
    ) -> int:
        if not self.removes_duplicates:
            return 0
        if source_rows is None:
            source_rows = int(self.source.select(pl.len()).collect(engine="streaming").item())
        return source_rows - output_rows - rejected_rows

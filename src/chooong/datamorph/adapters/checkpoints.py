"""Materialize and read reject checkpoints on the local filesystem."""

from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Never, Self

import polars as pl
import polars.selectors as cs
from polars.io.plugins import register_io_source

from chooong.datamorph.adapters.parquet import (
    ROW_GROUP_SIZE,
    ParquetGroups,
    scan_checkpoint,
    write_adaptive_parquet,
)
from chooong.datamorph.adapters.resources import RunBudget
from chooong.datamorph.adapters.text_io import open_ndjson_output
from chooong.datamorph.core.config import ErrorFormat
from chooong.datamorph.core.errors import DataMorphError
from chooong.datamorph.core.reject import (
    ERROR_SCHEMA,
    BoundIssue,
    Checkpoint,
    CompiledSource,
    CompiledStep,
)
from chooong.datamorph.rust import (
    CheckpointEvents,
    CheckpointStage,
    partition_checkpoint_batch,
    plan_checkpoints,
)


@dataclass(frozen=True, slots=True)
class Diagnostics:
    path: Path
    format: ErrorFormat

    def write(self, frame: pl.LazyFrame) -> None:
        if self.format is ErrorFormat.NDJSON:
            try:
                with open_ndjson_output(self.path, None) as writer:
                    frame.sink_batches(
                        lambda batch: writer.write(batch.__arrow_c_stream__()),
                        engine="streaming",
                        lazy=False,
                    )
            except OSError as cause:
                if isinstance(cause, DataMorphError):
                    raise
                # The previous Polars sink supplied a message-only OSError.
                directory = isinstance(cause, IsADirectoryError)
                if not directory:
                    with suppress(OSError):
                        directory = self.path.is_dir()
                if directory:
                    raise IsADirectoryError(
                        f"expected a file path; '{self.path}' is a directory"
                    ) from cause
                raise type(cause)(str(cause)) from cause
        else:
            write_adaptive_parquet(frame, self.path)
        self.path.chmod(0o600)


def checkpoint_events(path: Path, index: str, issues: tuple[BoundIssue, ...]) -> pl.LazyFrame:
    rules = [
        (
            issue.alias,
            issue.step_id,
            issue.plugin_id,
            issue.rule.code,
            issue.rule.message,
            issue.rule.field,
            issue.raw_alias,
        )
        for issue in issues
    ]

    def batches(
        with_columns: list[str] | None,
        predicate: pl.Expr | None,
        n_rows: int | None,
        batch_size: int | None,
    ) -> Iterator[pl.DataFrame]:
        events = CheckpointEvents(path, index, rules)
        maximum = min(batch_size or ROW_GROUP_SIZE, ROW_GROUP_SIZE)
        remaining = n_rows
        while remaining is None or remaining > 0:
            arrow = events.read(maximum)
            if arrow is None:
                return
            batch = pl.DataFrame(arrow)
            if predicate is not None:
                batch = batch.filter(predicate)
            if remaining is not None:
                batch = batch.head(remaining)
                remaining -= batch.height
            yield batch if with_columns is None else batch.select(cs.by_name(*with_columns))

    return register_io_source(batches, schema=ERROR_SCHEMA, validate_schema=True)


@dataclass(frozen=True, slots=True)
class Rejections:
    output_rows: int
    rejected_rows: int
    by_code: Counter[str]
    duplicate_rows_removed: int


class DiagnosticRoute(StrEnum):
    DISABLED = "disabled"
    EMPTY = "empty"
    DIRECT = "direct"
    FRAGMENTS = "fragments"


@dataclass(frozen=True, slots=True)
class RejectStage:
    step: CompiledStep
    checkpoint: str | None = None
    fragment: str | None = None
    direct_result: bool = False

    @classmethod
    def bind(cls, step: CompiledStep, checkpoint: CheckpointStage | None) -> Self:
        if checkpoint is None:
            return cls(step)
        return cls(step, checkpoint.checkpoint, checkpoint.fragment, checkpoint.direct_result)

    def explain_checkpoint(self, *, partitioned: bool) -> tuple[str, ...]:
        if partitioned:
            return (
                f"    Write valid rows to {self.checkpoint}",
                "    Stage matching and null masks separately for validation",
                "    Read rejected rows for counts and null-mask validation",
            )
        return (
            f"    Write Parquet checkpoint {self.checkpoint}",
            f"    Read {self.checkpoint} for counts and null-mask validation",
        )


@dataclass(slots=True)
class RejectPartition:
    checkpoint: Checkpoint
    index: str
    path: Path
    rejected: ParquetGroups | None = None

    def valid(self, batch: pl.DataFrame) -> pl.DataFrame:
        issues = self.checkpoint.issue_columns()
        split = partition_checkpoint_batch(
            batch.rechunk().__arrow_c_stream__(),
            [issue.alias for issue in self.checkpoint.issues],
            issues,
            self.index,
        )
        if split is not None:
            valid, rejected = split
            if rejected is not None:
                self.write_rejected(pl.DataFrame(rejected))
            return pl.DataFrame(valid)
        # An empty Arrow stream does not expose a record batch.
        mask = batch.select(self.checkpoint.needs_validation()).to_series()
        if mask.any():
            self.write_rejected(batch.select(cs.by_name(self.index, *issues)).filter(mask))
            batch = batch.filter(~mask)
        return batch.drop(issues)

    def write_rejected(self, batch: pl.DataFrame) -> None:
        if self.rejected is None:
            self.rejected = ParquetGroups(self.path)
        self.rejected.write(batch)

    def finish(self) -> int:
        if self.rejected is None:
            return 0
        # A writer is opened only after observing at least one invalid row.
        return self.rejected.finish(self.checkpoint.frame, None)

    def close(self) -> None:
        if self.rejected is not None:
            self.rejected.close()


@contextmanager
def partitioned(checkpoint: Checkpoint, path: Path, index: str) -> Iterator[RejectPartition]:
    partition = RejectPartition(checkpoint, index, path.with_suffix(".rejected.parquet"))
    try:
        yield partition
    finally:
        partition.close()


type BatchFilter = Callable[[pl.DataFrame], pl.DataFrame]
type ResultWriter = Callable[[pl.LazyFrame, Path, BatchFilter | None], int]


@dataclass(frozen=True, slots=True)
class StageFiles:
    rows: int
    valid: pl.LazyFrame
    checkpoint: Checkpoint | None
    rejected: Path | None = None
    output_rows: int | None = None


@dataclass(frozen=True, slots=True)
class RejectPlan:
    source: pl.LazyFrame
    steps: tuple[CompiledStep, ...]
    index: str
    output_columns: tuple[str, ...]
    removes_duplicates: bool = False
    partition_checkpoints: bool = False
    stream_last: bool = False

    def stages(self, *, diagnostics: bool) -> tuple[DiagnosticRoute, Iterator[RejectStage]]:
        route, checkpoints = plan_checkpoints(
            [bool(step.issues) for step in self.steps], diagnostics, self.stream_last
        )
        return DiagnosticRoute(route), (
            RejectStage.bind(step, checkpoint)
            for step, checkpoint in zip(self.steps, checkpoints, strict=True)
        )

    def explain(self, output: Path, label: str, diagnostics: Diagnostics | None) -> str:
        route, stages = self.stages(diagnostics=diagnostics is not None)
        lines = ["Planned logical I/O (physical device traffic is measured separately)"]
        if self.removes_duplicates:
            lines.append("  Count original source rows for duplicate-removal reporting")
        for stage in stages:
            lines.append(f"  Evaluate step {stage.step.id!r}")
            if stage.checkpoint is not None:
                lines.extend(self.explain_stage(stage))
                if route in (DiagnosticRoute.DIRECT, DiagnosticRoute.FRAGMENTS):
                    source = "rejected rows" if self.partition_checkpoints else stage.checkpoint
                    lines.append(f"    Read {source} for diagnostics")
                if route is DiagnosticRoute.FRAGMENTS:
                    lines.append(f"    Write Parquet error fragment {stage.fragment}")
                elif route is DiagnosticRoute.DIRECT and diagnostics is not None:
                    lines.append(f"    Write {diagnostics.format} error sink {diagnostics.path}")
        lines.append(f"  Write {label} result sink {output}")
        if diagnostics is not None and route is not DiagnosticRoute.DIRECT:
            if route is DiagnosticRoute.FRAGMENTS:
                lines.append("  Read and concatenate Parquet error fragments")
            elif route is DiagnosticRoute.EMPTY:
                lines.append("  Create empty diagnostic records with the error schema")
            lines.append(f"  Write {diagnostics.format} error sink {diagnostics.path}")
        return "\n".join(lines)

    def explain_stage(self, stage: RejectStage) -> tuple[str, ...]:
        if stage.direct_result:
            return (
                "    Stream valid rows directly to the result sink",
                "    Stage matching and null masks separately for validation",
            )
        return (
            *stage.explain_checkpoint(partitioned=self.partition_checkpoints),
            f"    Read {stage.checkpoint} for valid rows",
        )

    def write(
        self,
        output: Path,
        diagnostics: Diagnostics | None,
        write_result: ResultWriter,
        *,
        abort: Callable[[BoundIssue], Never] | None = None,
        scratch: Path | None = None,
        budget: RunBudget,
    ) -> Rejections:
        frame = self.source
        route, stages = self.stages(diagnostics=diagnostics is not None)
        checkpoint_path: Path | None = None
        fragments: list[Path] = []
        by_code: Counter[str] = Counter()
        rejected_rows = 0
        source_rows = None
        output_rows = None
        for stage in stages:
            step = stage.step
            frame = step.apply(frame)
            if stage.checkpoint is None:
                continue
            path = (scratch or output.parent) / stage.checkpoint
            files = self.materialize(stage, frame, path, output=output, write_result=write_result)
            budget.scratch(path.parent)
            if isinstance(step, CompiledSource):
                source_rows = files.rows
            if checkpoint_path is not None:
                checkpoint_path.unlink()
            checkpoint_path = path if files.output_rows is None else None
            checkpoint = files.checkpoint
            if checkpoint is not None:
                rejected_rows += checkpoint.count(by_code, abort)
                budget.errors(by_code.total())
            if diagnostics is not None:
                events_path = (files.rejected or path) if checkpoint is not None else None
                fragment = self.write_events(stage, events_path, diagnostics, route, path.parent)
                if fragment is not None:
                    budget.scratch(fragment.parent)
                    fragments.append(fragment)
            if files.rejected is not None:
                files.rejected.unlink()
            frame = files.valid
            output_rows = files.output_rows
        rows = (
            write_result(frame.select(cs.by_name(*self.output_columns)), output, None)
            if output_rows is None
            else output_rows
        )
        if checkpoint_path is not None:
            checkpoint_path.unlink()
        self.finish_diagnostics(diagnostics, route, fragments)
        removed = self.duplicate_count(rows, rejected_rows, source_rows)
        return Rejections(rows, rejected_rows, by_code, removed)

    def materialize(
        self,
        stage: RejectStage,
        frame: pl.LazyFrame,
        path: Path,
        *,
        output: Path,
        write_result: ResultWriter,
    ) -> StageFiles:
        if self.partition_checkpoints:
            checkpoint = Checkpoint(frame, stage.step.issues)
            direct = stage.direct_result
            with partitioned(checkpoint, path, self.index) as partition:
                if direct:
                    rows = write_result(frame, output, partition.valid)
                else:
                    rows = write_adaptive_parquet(frame, path, validate=partition.valid)
                invalid = partition.finish()
            rejected = partition.path if invalid else None
            events = (
                Checkpoint(scan_checkpoint(rejected), stage.step.issues)
                if rejected is not None
                else None
            )
            return StageFiles(
                rows + invalid,
                frame if direct else scan_checkpoint(path),
                events,
                rejected,
                output_rows=rows if direct else None,
            )
        rows = write_adaptive_parquet(frame, path)
        checkpoint = Checkpoint(scan_checkpoint(path), stage.step.issues)
        return StageFiles(rows, checkpoint.valid(), checkpoint)

    def write_events(
        self,
        stage: RejectStage,
        events_path: Path | None,
        diagnostics: Diagnostics,
        route: DiagnosticRoute,
        scratch: Path,
    ) -> Path | None:
        if route is DiagnosticRoute.DIRECT:
            events = (
                pl.LazyFrame(schema=ERROR_SCHEMA)
                if events_path is None
                else checkpoint_events(events_path, self.index, stage.step.issues)
            )
            diagnostics.write(events)
        elif events_path is not None and stage.fragment is not None:
            fragment = scratch / stage.fragment
            write_adaptive_parquet(
                checkpoint_events(events_path, self.index, stage.step.issues), fragment
            )
            return fragment
        return None

    @staticmethod
    def finish_diagnostics(
        diagnostics: Diagnostics | None, route: DiagnosticRoute, fragments: list[Path]
    ) -> None:
        if diagnostics is None:
            return
        if route is DiagnosticRoute.FRAGMENTS and fragments:
            diagnostics.write(
                pl.concat([scan_checkpoint(path) for path in fragments], parallel=False)
            )
        elif route in (DiagnosticRoute.EMPTY, DiagnosticRoute.FRAGMENTS):
            diagnostics.write(pl.LazyFrame(schema=ERROR_SCHEMA))

    def duplicate_count(self, output_rows: int, rejected_rows: int, source_rows: int | None) -> int:
        if not self.removes_duplicates:
            return 0
        if source_rows is None:
            source_rows = int(self.source.select(pl.len()).collect(engine="streaming").item())
        return source_rows - output_rows - rejected_rows

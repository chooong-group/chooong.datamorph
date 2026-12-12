"""Materialize and read reject checkpoints on the local filesystem."""

from collections import Counter
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from enum import Enum, auto
from pathlib import Path
from typing import Never

import polars as pl
import polars.selectors as cs

from chooong.datamorph.adapters.parquet import scan, write_parquet
from chooong.datamorph.adapters.resources import RunBudget
from chooong.datamorph.core.config import ErrorFormat
from chooong.datamorph.core.reject import (
    ERROR_SCHEMA,
    BoundIssue,
    Checkpoint,
    CompiledSource,
    CompiledStep,
)


@dataclass(frozen=True, slots=True)
class Diagnostics:
    path: Path
    format: ErrorFormat

    def write(self, frame: pl.LazyFrame) -> None:
        if self.format is ErrorFormat.NDJSON:
            frame.sink_ndjson(self.path, engine="streaming")
        else:
            write_parquet(frame, self.path)
        self.path.chmod(0o600)


@dataclass(frozen=True, slots=True)
class Rejections:
    output_rows: int
    rejected_rows: int
    by_code: Counter[str]
    duplicate_rows_removed: int


class DiagnosticRoute(Enum):
    DISABLED = auto()
    EMPTY = auto()
    DIRECT = auto()
    FRAGMENTS = auto()


@dataclass(frozen=True, slots=True)
class RejectStage:
    step: CompiledStep
    checkpoint: str | None = None
    fragment: str | None = None


@dataclass(frozen=True, slots=True)
class RejectPlan:
    source: pl.LazyFrame
    steps: tuple[CompiledStep, ...]
    index: str
    output_columns: tuple[str, ...]
    removes_duplicates: bool = False

    def stages(self) -> Iterator[RejectStage]:
        for number, step in enumerate(self.steps):
            if step.issues:
                yield RejectStage(step, f"step-{number}.parquet", f"step-{number}-errors.parquet")
            else:
                yield RejectStage(step)

    def diagnostic_route(self, *, enabled: bool) -> DiagnosticRoute:
        if not enabled:
            return DiagnosticRoute.DISABLED
        checkpoints = sum(bool(step.issues) for step in self.steps)
        if checkpoints == 0:
            return DiagnosticRoute.EMPTY
        if checkpoints == 1:
            return DiagnosticRoute.DIRECT
        return DiagnosticRoute.FRAGMENTS

    def explain(self, output: Path, label: str, diagnostics: Diagnostics | None) -> str:
        route = self.diagnostic_route(enabled=diagnostics is not None)
        lines = ["Planned logical I/O (physical device traffic is measured separately)"]
        if self.removes_duplicates:
            lines.append("  Count original source rows for duplicate-removal reporting")
        for stage in self.stages():
            lines.append(f"  Evaluate step {stage.step.id!r}")
            if stage.checkpoint is not None:
                lines.extend(
                    (
                        f"    Write Parquet checkpoint {stage.checkpoint}",
                        f"    Read {stage.checkpoint} for counts and null-mask validation",
                    )
                )
                if route in (DiagnosticRoute.DIRECT, DiagnosticRoute.FRAGMENTS):
                    lines.append(f"    Read {stage.checkpoint} for diagnostics")
                if route is DiagnosticRoute.FRAGMENTS:
                    lines.append(f"    Write Parquet error fragment {stage.fragment}")
                elif route is DiagnosticRoute.DIRECT and diagnostics is not None:
                    lines.append(f"    Write {diagnostics.format} error sink {diagnostics.path}")
                lines.append(f"    Read {stage.checkpoint} for valid rows")
        lines.append(f"  Write {label} result sink {output}")
        if diagnostics is not None and route is not DiagnosticRoute.DIRECT:
            if route is DiagnosticRoute.FRAGMENTS:
                lines.append("  Read and concatenate Parquet error fragments")
            elif route is DiagnosticRoute.EMPTY:
                lines.append("  Create empty diagnostic records with the error schema")
            lines.append(f"  Write {diagnostics.format} error sink {diagnostics.path}")
        return "\n".join(lines)

    def write(
        self,
        output: Path,
        diagnostics: Diagnostics | None,
        write_result: Callable[[pl.LazyFrame, Path], int],
        *,
        write_checkpoint: Callable[[pl.LazyFrame, Path], int],
        abort: Callable[[BoundIssue], Never] | None = None,
        scratch: Path | None = None,
        budget: RunBudget,
    ) -> Rejections:
        frame = self.source
        route = self.diagnostic_route(enabled=diagnostics is not None)
        checkpoint_path: Path | None = None
        fragments: list[Path] = []
        by_code: Counter[str] = Counter()
        rejected_rows = 0
        source_rows = None
        for stage in self.stages():
            step = stage.step
            frame = step.apply(frame)
            if stage.checkpoint is None:
                continue
            path = (scratch or output.parent) / stage.checkpoint
            checkpoint_rows = write_checkpoint(frame, path)
            budget.scratch(path.parent)
            if isinstance(step, CompiledSource):
                source_rows = checkpoint_rows
            if checkpoint_path is not None:
                checkpoint_path.unlink()
            checkpoint_path = path
            checkpoint = Checkpoint(scan(path), step.issues)
            rejected_rows += checkpoint.count(by_code, abort)
            budget.errors(by_code.total())
            if diagnostics is not None:
                events = checkpoint.events(self.index)
                if route is DiagnosticRoute.DIRECT:
                    diagnostics.write(events)
                elif stage.fragment is not None:
                    fragment = (scratch or output.parent) / stage.fragment
                    write_parquet(events, fragment)
                    budget.scratch(fragment.parent)
                    fragments.append(fragment)
            frame = checkpoint.valid()

        rows = write_result(frame.select(cs.by_name(*self.output_columns)), output)
        if checkpoint_path is not None:
            checkpoint_path.unlink()
        if diagnostics is not None:
            self.finish_diagnostics(diagnostics, route, fragments)
        removed = self.duplicate_count(rows, rejected_rows, source_rows)
        return Rejections(rows, rejected_rows, by_code, removed)

    @staticmethod
    def finish_diagnostics(
        diagnostics: Diagnostics, route: DiagnosticRoute, fragments: list[Path]
    ) -> None:
        if route is DiagnosticRoute.FRAGMENTS:
            diagnostics.write(pl.concat([scan(path) for path in fragments], parallel=False))
        elif route is DiagnosticRoute.EMPTY:
            diagnostics.write(pl.LazyFrame(schema=ERROR_SCHEMA))

    def duplicate_count(self, output_rows: int, rejected_rows: int, source_rows: int | None) -> int:
        if not self.removes_duplicates:
            return 0
        if source_rows is None:
            source_rows = int(self.source.select(pl.len()).collect(engine="streaming").item())
        return source_rows - output_rows - rejected_rows

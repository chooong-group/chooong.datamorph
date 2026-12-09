"""Streaming issue checkpoints for the reject-row execution mode."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Final

import polars as pl
import polars.selectors as cs
from polars.io.partition import SinkedPathsCallbackArgs

from chooong.datamorph._config import _ErrorFormat
from chooong.datamorph.plugins import IssueRule, PluginExecutionError

ROW_GROUP_SIZE: Final = 8_192
_RAW_VALUE_CHARS: Final = 256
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

    def null_mask(self) -> PluginExecutionError:
        return PluginExecutionError(
            f"step {self.step_id!r}, plugin {self.plugin_id!r}: "
            f"issue {self.rule.code!r} produced a null mask value"
        )

    def raw_expression(self) -> tuple[pl.Expr, ...]:
        if self.raw_alias is None or self.rule.raw_value is None:
            return ()
        value = pl.when(pl.col(self.alias)).then(self.rule.raw_value)
        return (value.cast(pl.String).str.slice(0, _RAW_VALUE_CHARS).alias(self.raw_alias),)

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
class _CompiledStep:
    value: pl.Expr
    issues: tuple[_BoundIssue, ...]

    def apply(self, frame: pl.LazyFrame) -> pl.LazyFrame:
        masks = tuple(issue.rule.invalid.alias(issue.alias) for issue in self.issues)
        raw = tuple(expr for issue in self.issues for expr in issue.raw_expression())
        # Materialize each mask once before using it to redact non-matching raw values.
        # The value and raw expressions still see the step's original columns.
        if raw:
            return frame.with_columns(masks).with_columns(self.value, *raw)
        return frame.with_columns(self.value, *masks)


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


@dataclass(frozen=True, slots=True)
class _Checkpoint:
    frame: pl.LazyFrame
    issues: tuple[_BoundIssue, ...]

    def rejected(self) -> pl.Expr:
        return pl.any_horizontal(pl.col(issue.alias) for issue in self.issues)

    def count(self, by_code: Counter[str]) -> int:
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
        return int(totals.item(0, 0))

    def valid(self) -> pl.LazyFrame:
        private = [issue.alias for issue in self.issues]
        private.extend(issue.raw_alias for issue in self.issues if issue.raw_alias is not None)
        return self.frame.filter(~self.rejected()).drop(private)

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


@dataclass(frozen=True, slots=True)
class _RejectPlan:
    source: pl.LazyFrame
    steps: tuple[_CompiledStep, ...]
    index: str
    output_columns: tuple[str, ...]

    def write(self, output: Path, diagnostics: _Diagnostics | None) -> _Rejections:
        frame = self.source
        total_checkpoints = sum(bool(step.issues) for step in self.steps)
        checkpoint_path: Path | None = None
        fragments: list[Path] = []
        by_code: Counter[str] = Counter()
        rejected_rows = 0
        for number, step in enumerate(self.steps):
            frame = step.apply(frame)
            if not step.issues:
                continue
            path = output.parent / f"step-{number}.parquet"
            _write_parquet(frame, path)
            if checkpoint_path is not None:
                checkpoint_path.unlink()
            checkpoint_path = path
            checkpoint = _Checkpoint(_scan(path), step.issues)
            rejected_rows += checkpoint.count(by_code)
            if diagnostics is not None:
                events = checkpoint.events(self.index)
                if total_checkpoints == 1:
                    diagnostics.write(events)
                else:
                    fragment = diagnostics.path.parent / f"step-{number}-errors.parquet"
                    _write_parquet(events, fragment)
                    fragments.append(fragment)
            frame = checkpoint.valid()

        rows = _write_parquet(frame.select(cs.by_name(*self.output_columns)), output)
        if checkpoint_path is not None:
            checkpoint_path.unlink()
        if diagnostics is not None and total_checkpoints != 1:
            if fragments:
                diagnostics.write(pl.concat([_scan(path) for path in fragments], parallel=False))
            else:
                diagnostics.write(pl.LazyFrame(schema=_ERROR_SCHEMA))
        return _Rejections(rows, rejected_rows, by_code)

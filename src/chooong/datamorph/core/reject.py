"""Compiled steps and the reject-row rules applied to their results."""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from typing import ClassVar, Final, Never

import polars as pl

from chooong.datamorph.core.diagnostics import DiagnosticValue
from chooong.datamorph.core.errors import ErrorContext, ErrorOperation
from chooong.datamorph.core.plugin_api import IssueRule, PluginExecutionError
from chooong.datamorph.rust import IssueMaskCounts

ERROR_SCHEMA: Final = pl.Schema(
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
class BoundIssue:
    alias: str
    step_id: str
    plugin_id: str
    rule: IssueRule
    raw_alias: str | None = None
    diagnostic_value: DiagnosticValue | None = None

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
class CompiledExpression:
    id: str
    value: pl.Expr
    issues: tuple[BoundIssue, ...]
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
class CompiledColumns:
    id: str
    columns: tuple[pl.Expr, ...]
    issues: ClassVar[tuple[BoundIssue, ...]] = ()

    def apply(self, frame: pl.LazyFrame) -> pl.LazyFrame:
        return frame.select(self.columns)


@dataclass(frozen=True, slots=True)
class CompiledRecords:
    id: str
    operation: Callable[[pl.LazyFrame], pl.LazyFrame]
    issues: ClassVar[tuple[BoundIssue, ...]] = ()

    def apply(self, frame: pl.LazyFrame) -> pl.LazyFrame:
        return self.operation(frame)


@dataclass(frozen=True, slots=True)
class CompiledSource:
    issues: tuple[BoundIssue, ...]
    id: ClassVar[str] = "source"

    def apply(self, frame: pl.LazyFrame) -> pl.LazyFrame:
        # A text reader attaches the validation flags while parsing the record.
        return frame


type CompiledStep = CompiledExpression | CompiledColumns | CompiledRecords | CompiledSource


@dataclass(frozen=True, slots=True)
class Checkpoint:
    frame: pl.LazyFrame
    issues: tuple[BoundIssue, ...]

    def rejected(self) -> pl.Expr:
        return pl.any_horizontal(pl.col(issue.alias) for issue in self.issues)

    def needs_validation(self) -> pl.Expr:
        # A null mask is a technical error even when another rule matched.
        return pl.any_horizontal(pl.col(issue.alias).fill_null(True) for issue in self.issues)

    def issue_columns(self) -> list[str]:
        return [
            name
            for issue in self.issues
            for name in (issue.alias, issue.raw_alias)
            if name is not None
        ]

    def count(
        self, by_code: Counter[str], abort: Callable[[BoundIssue], Never] | None = None
    ) -> int:
        totals = IssueMaskCounts(len(self.issues))
        self.frame.select(pl.col(issue.alias) for issue in self.issues).sink_batches(
            lambda batch: totals.append(batch.__arrow_c_stream__()),
            maintain_order=True,
            engine="streaming",
            lazy=False,
        )
        if (invalid := totals.first_null_mask) is not None:
            raise self.issues[invalid].null_mask()
        for issue, hits in zip(self.issues, totals.hits, strict=True):
            if hits:
                by_code[issue.rule.code] += hits
        rejected = totals.rejected
        if abort is not None and rejected:
            first = totals.first_hit
            assert first is not None
            abort(self.issues[first])
        return rejected

    def valid(self) -> pl.LazyFrame:
        return self.frame.filter(~self.rejected()).drop(self.issue_columns())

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

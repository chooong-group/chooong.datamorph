"""Compiled steps and the reject-row rules applied to their results."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

import polars as pl

from chooong.datamorph.core.diagnostics import DiagnosticValue
from chooong.datamorph.core.errors import ErrorContext, ErrorOperation
from chooong.datamorph.core.plugin_api import IssueRule, PluginExecutionError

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


@dataclass(frozen=True, slots=True)
class CompiledExpression:
    id: str
    value: pl.Expr
    issues: tuple[BoundIssue, ...]
    input_schema: pl.Schema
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

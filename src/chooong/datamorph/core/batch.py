"""Validate and execute bounded Python callback batches."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from typing import Final

import polars as pl
import polars.selectors as cs

from chooong.datamorph.core.errors import ErrorContext, ErrorOperation, ResourceLimitError
from chooong.datamorph.core.plugin_api import (
    BatchInput,
    BatchResult,
    ExpressionResult,
    IssueRule,
    PluginExecutionError,
    ResolvedPythonBatch,
    StepValidationError,
    check_input_schema,
    step_label,
)
from chooong.datamorph.core.resources import ResourceBudget

VALUE: Final = "value"


def bounded_batches(
    frame: pl.DataFrame, *, rows: int, maximum_bytes: int | None
) -> Iterator[pl.DataFrame]:
    for part in frame.iter_slices(rows):
        if maximum_bytes is None or part.estimated_size() <= maximum_bytes:
            yield part
        elif part.height == 1:
            raise ResourceLimitError("one record exceeds the batch byte budget")
        else:
            yield from bounded_batches(part, rows=part.height // 2, maximum_bytes=maximum_bytes)


def validate_record_sizes(frame: pl.DataFrame, maximum: int | None) -> pl.DataFrame:
    if (
        maximum is not None
        and frame.estimated_size() > maximum
        and any(row.estimated_size() > maximum for row in frame.iter_slices(1))
    ):
        raise ResourceLimitError("one decoded record exceeds the record byte budget")
    return frame


@dataclass(frozen=True, slots=True)
class BatchAdapter:
    step: ResolvedPythonBatch
    schema: pl.Schema
    fields: tuple[pl.Field, ...]
    size: int
    budget: ResourceBudget

    @classmethod
    def bind(
        cls, step: ResolvedPythonBatch, schema: pl.Schema, size: int, budget: ResourceBudget
    ) -> BatchAdapter:
        try:
            check_input_schema(step.inputs, step.manifest.input_dtypes, schema)
        except ValueError as exc:
            raise StepValidationError(f"{step_label(step.id, step.plugin)}: {exc}") from exc
        fields = (
            pl.Field(VALUE, step.output_dtype),
            *(pl.Field(f"mask_{index}", pl.Boolean()) for index in range(len(step.issues))),
        )
        return cls(
            step,
            pl.Schema({role: schema[name] for role, name in step.inputs.items()}),
            fields,
            min(size, budget.max_batch_rows or size),
            budget,
        )

    def evaluate(self, struct: pl.Series) -> pl.Series:
        return self.evaluate_frame(struct.struct.unnest())

    def evaluate_frame(self, frame: pl.DataFrame) -> pl.Series:
        if frame.is_empty():
            return pl.Series(dtype=pl.Struct(self.fields))
        frame = validate_record_sizes(frame, self.budget.max_record_bytes)
        batches = bounded_batches(frame, rows=self.size, maximum_bytes=self.budget.max_batch_bytes)
        return pl.concat([self.evaluate_batch(batch) for batch in batches])

    def evaluate_batch(self, frame: pl.DataFrame) -> pl.Series:
        if frame.schema != self.schema:
            raise self.error("input schema differs from the compiled schema")
        # Compare with an independent Series handle even if a callback mutates its input.
        row_ids = pl.int_range(frame.height, dtype=pl.UInt64, eager=True)
        result = self.step.apply(BatchInput(frame, row_ids.clone()))
        self.validate_contract(result, row_ids)
        return pl.DataFrame(
            column.alias(field.name)
            for field, column in zip(self.fields, (result.value, *result.masks), strict=True)
        ).to_struct()

    def validate_contract(self, result: BatchResult, row_ids: pl.Series) -> None:
        if not isinstance(result, BatchResult):
            raise self.error("callback must return BatchResult")
        if not isinstance(result.row_ids, pl.Series) or not result.row_ids.equals(
            row_ids, check_dtypes=True
        ):
            raise self.error("row IDs must match the input in length, dtype and order")
        if not isinstance(result.value, pl.Series) or len(result.value) != len(row_ids):
            raise self.error("value must be a Series with the input row count")
        if result.value.dtype != self.step.output_dtype:
            raise self.error(f"value requires {self.step.output_dtype}, got {result.value.dtype}")
        if not isinstance(result.masks, tuple) or len(result.masks) != len(self.step.issues):
            raise self.error("mask count must match the declared issues")
        for issue, mask in zip(self.step.issues, result.masks, strict=True):
            if (
                not isinstance(mask, pl.Series)
                or mask.dtype != pl.Boolean
                or len(mask) != len(row_ids)
                or mask.null_count()
            ):
                raise self.error(
                    f"issue {issue.code!r} requires a non-null Boolean mask "
                    "with the input row count"
                )

    def error(self, message: str) -> PluginExecutionError:
        return PluginExecutionError(
            f"{step_label(self.step.id, self.step.plugin)}: {message}",
            context=ErrorContext(
                ErrorOperation.RUN, step_id=self.step.id, plugin_id=self.step.plugin
            ),
        )


def build_batch(
    step: ResolvedPythonBatch, schema: pl.Schema, size: int, alias: str, budget: ResourceBudget
) -> tuple[pl.Expr, ExpressionResult]:
    adapter = BatchAdapter.bind(step, schema, size, budget)
    inputs = {role: cs.by_name(name).as_expr() for role, name in step.inputs.items()}
    packed = (
        pl.struct(expr.alias(role) for role, expr in inputs.items())
        .map_batches(adapter.evaluate, return_dtype=pl.Struct(adapter.fields), is_elementwise=True)
        .alias(alias)
    )
    unpack = pl.col(alias).struct
    issues = tuple(
        IssueRule(
            unpack.field(field.name),
            issue.code,
            issue.message,
            field=step.inputs[issue.input_role] if issue.input_role is not None else None,
            raw_value=inputs[issue.input_role] if issue.input_role is not None else None,
        )
        for issue, field in zip(step.issues, adapter.fields[1:], strict=True)
    )
    return packed, ExpressionResult(unpack.field(VALUE), issues)

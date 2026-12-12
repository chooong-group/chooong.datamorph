"""Adapt approved Python callbacks to elementwise Polars expressions."""

from dataclasses import dataclass
from typing import Final

import polars as pl
import polars.selectors as cs

from chooong.datamorph.core.errors import ErrorContext, ErrorOperation
from chooong.datamorph.core.plugin_api import (
    BatchInput,
    BatchResult,
    ExpressionResult,
    IssueRule,
    PluginExecutionError,
    ResolvedPythonBatch,
    StepValidationError,
    _check_input_schema,
    _context,
)

_VALUE: Final = "value"


@dataclass(frozen=True, slots=True)
class _BatchAdapter:
    step: ResolvedPythonBatch
    schema: pl.Schema
    fields: tuple[pl.Field, ...]
    size: int

    def evaluate(self, struct: pl.Series) -> pl.Series:
        frame = struct.struct.unnest()
        if frame.is_empty():
            return pl.Series(dtype=pl.Struct(self.fields))
        return pl.concat([self._evaluate_batch(batch) for batch in frame.iter_slices(self.size)])

    def _evaluate_batch(self, frame: pl.DataFrame) -> pl.Series:
        if frame.schema != self.schema:
            raise self._error("input schema differs from the compiled schema")
        # Compare with an independent Series handle even if a callback mutates its input.
        row_ids = pl.int_range(frame.height, dtype=pl.UInt64, eager=True)
        result = self.step.apply(BatchInput(frame, row_ids.clone()))
        self._check(result, row_ids)
        return pl.DataFrame(
            column.alias(field.name)
            for field, column in zip(self.fields, (result.value, *result.masks), strict=True)
        ).to_struct()

    def _check(self, result: BatchResult, row_ids: pl.Series) -> None:
        if not isinstance(result, BatchResult):
            raise self._error("callback must return BatchResult")
        if not isinstance(result.row_ids, pl.Series) or not result.row_ids.equals(
            row_ids, check_dtypes=True
        ):
            raise self._error("row IDs must match the input in length, dtype and order")
        if not isinstance(result.value, pl.Series) or len(result.value) != len(row_ids):
            raise self._error("value must be a Series with the input row count")
        if result.value.dtype != self.step.output_dtype:
            raise self._error(f"value requires {self.step.output_dtype}, got {result.value.dtype}")
        if not isinstance(result.masks, tuple) or len(result.masks) != len(self.step.issues):
            raise self._error("mask count must match the declared issues")
        for issue, mask in zip(self.step.issues, result.masks, strict=True):
            if (
                not isinstance(mask, pl.Series)
                or mask.dtype != pl.Boolean
                or len(mask) != len(row_ids)
                or mask.null_count()
            ):
                raise self._error(
                    f"issue {issue.code!r} requires a non-null Boolean mask "
                    "with the input row count"
                )

    def _error(self, message: str) -> PluginExecutionError:
        return PluginExecutionError(
            f"{_context(self.step.id, self.step.plugin)}: {message}",
            context=ErrorContext(
                ErrorOperation.RUN, step_id=self.step.id, plugin_id=self.step.plugin
            ),
        )


def _build_batch(
    step: ResolvedPythonBatch, schema: pl.Schema, size: int, alias: str
) -> tuple[pl.Expr, ExpressionResult]:
    try:
        _check_input_schema(step.inputs, step.manifest.input_dtypes, schema)
    except ValueError as exc:
        raise StepValidationError(f"{_context(step.id, step.plugin)}: {exc}") from exc

    inputs = {role: cs.by_name(name).as_expr() for role, name in step.inputs.items()}
    fields = (
        pl.Field(_VALUE, step.output_dtype),
        *(pl.Field(f"mask_{index}", pl.Boolean()) for index in range(len(step.issues))),
    )
    adapter = _BatchAdapter(
        step, pl.Schema({role: schema[name] for role, name in step.inputs.items()}), fields, size
    )
    packed = (
        pl.struct(expr.alias(role) for role, expr in inputs.items())
        .map_batches(adapter.evaluate, return_dtype=pl.Struct(fields), is_elementwise=True)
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
        for issue, field in zip(step.issues, fields[1:], strict=True)
    )
    return packed, ExpressionResult(unpack.field(_VALUE), issues)

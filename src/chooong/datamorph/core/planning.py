"""Compile transformations and issue masks without opening files."""

from collections.abc import Iterator, Sequence

import polars as pl
import polars.selectors as cs
from polars.exceptions import PolarsError

from chooong.datamorph.core.batch import build_batch
from chooong.datamorph.core.config import Execution
from chooong.datamorph.core.diagnostics import DiagnosticPolicy
from chooong.datamorph.core.plugin_api import (
    IssueRule,
    ResolvedExpression,
    ResolvedPythonBatch,
    StepValidationError,
    step_error_location,
)
from chooong.datamorph.core.reject import (
    BoundIssue,
    Checkpoint,
    CompiledColumns,
    CompiledExpression,
    CompiledRecords,
    CompiledStep,
)
from chooong.datamorph.core.schema import check_parquet_type
from chooong.datamorph.plugins.columns.projection import ResolvedColumns
from chooong.datamorph.plugins.records import Mark, ResolvedRecords
from chooong.datamorph.rust import InternalNames, validation_keys

type EngineStep = ResolvedExpression | ResolvedPythonBatch | ResolvedColumns | ResolvedRecords


def internal_names(reserved: set[str]) -> Iterator[str]:
    return InternalNames(reserved)


def project_output(
    frame: pl.LazyFrame,
    columns: list[str],
    issues: Sequence[BoundIssue],
    key: str | None,
) -> pl.LazyFrame:
    output = cs.by_name(*columns)
    if key is None:
        return frame.select(output)
    # One native UInt64 partition key per row. Only the valid partition can
    # open a writer, so validation stays in the same backpressured sink path.
    # Check all null masks before considering any true mask on the same row.
    keys = validation_keys(len(issues))
    code = pl.coalesce(
        *(
            pl.when(pl.col(issue.alias).is_null()).then(pl.lit(index, dtype=pl.UInt64))
            for issue, (_, index) in zip(issues, keys, strict=True)
        ),
        *(
            pl.when(pl.col(issue.alias)).then(pl.lit(index, dtype=pl.UInt64))
            for issue, (index, _) in zip(issues, keys, strict=True)
        ),
        pl.lit(0, dtype=pl.UInt64),
    )
    return frame.select(output, code.alias(key))


def index_source(frame: pl.LazyFrame, index: str) -> pl.LazyFrame:
    return frame.with_row_index(index).with_columns(pl.col(index).cast(pl.UInt64))


def compile_expression(
    frame: pl.LazyFrame,
    step: ResolvedExpression | ResolvedPythonBatch,
    schema: pl.Schema,
    names: Iterator[str],
    *,
    diagnostics: DiagnosticPolicy,
    execution: Execution,
) -> tuple[CompiledExpression, pl.LazyFrame, pl.Schema]:
    if isinstance(step, ResolvedPythonBatch):
        packed, result = build_batch(
            step, schema, execution.python_batch_size, next(names), execution.budgets
        )
    else:
        packed, result = None, step.build(schema)
    compiled = CompiledExpression(
        step.id,
        result.value.alias(step.output),
        tuple(bind_issue(step, rule, names, diagnostics) for rule in result.issues),
        schema,
        packed,
    )
    checked = compiled.apply(frame)
    try:
        checked_schema = checked.collect_schema()
    except PolarsError as exc:
        raise StepValidationError(
            f"step {step.id!r}, plugin {step.plugin!r}: invalid expression schema"
        ) from exc
    for issue in compiled.issues:
        if checked_schema.get(issue.alias) != pl.Boolean:
            raise StepValidationError(
                f"step {step.id!r}, plugin {step.plugin!r}: issue {issue.rule.code!r} "
                "must have a Boolean mask"
            )
    dtype = checked_schema[step.output]
    check_parquet_type(step.output, dtype)
    return compiled, checked, pl.Schema({**schema, step.output: dtype})


def bind_issue(
    step: ResolvedExpression | ResolvedPythonBatch,
    rule: IssueRule,
    names: Iterator[str],
    diagnostics: DiagnosticPolicy,
) -> BoundIssue:
    value = diagnostics.value(rule.field) if rule.raw_value is not None else None
    return BoundIssue(
        next(names), step.id, step.plugin, rule, next(names) if value is not None else None, value
    )


def compile_columns(
    frame: pl.LazyFrame, step: ResolvedColumns, schema: pl.Schema
) -> tuple[CompiledColumns, pl.LazyFrame, pl.Schema]:
    columns = step.bind(schema)
    # Keep the original row index and any pending masks through the projection.
    private = tuple(name for name in frame.collect_schema() if name not in schema)
    compiled = CompiledColumns(
        step.id,
        (
            *(column.expression() for column in columns),
            *(pl.col(name) for name in private),
        ),
    )
    return (
        compiled,
        compiled.apply(frame),
        pl.Schema({column.target: schema[column.source] for column in columns}),
    )


def reserve_names(schema: pl.Schema, steps: tuple[EngineStep, ...]) -> Iterator[str]:
    reserved = set(schema)
    for step in steps:
        if isinstance(step, ResolvedColumns):
            reserved.update(step.operation.targets)
        elif isinstance(step, ResolvedRecords):
            if isinstance(step.operation, Mark):
                reserved.add(step.operation.output)
        else:
            reserved.add(step.output)
    return internal_names(reserved)


def compile_steps(
    frame: pl.LazyFrame,
    schema: pl.Schema,
    steps: tuple[EngineStep, ...],
    names: Iterator[str],
    *,
    reject_rows: bool,
    diagnostics: DiagnosticPolicy,
    execution: Execution,
) -> tuple[tuple[CompiledStep, ...], pl.LazyFrame, pl.Schema]:
    compiled_steps: list[CompiledStep] = []
    for index, step in enumerate(steps):
        with step_error_location(index, step.id, step.plugin):
            if isinstance(step, ResolvedColumns):
                projection, frame, schema = compile_columns(frame, step, schema)
                compiled_steps.append(projection)
            elif isinstance(step, ResolvedRecords):
                schema = step.schema(schema)
                records = CompiledRecords(step.id, step.operation.apply)
                frame = records.apply(frame)
                compiled_steps.append(records)
            else:
                expression, frame, schema = compile_expression(
                    frame, step, schema, names, diagnostics=diagnostics, execution=execution
                )
                if reject_rows and expression.issues:
                    frame = Checkpoint(frame, expression.issues).valid()
                compiled_steps.append(expression)
    return tuple(compiled_steps), frame, schema

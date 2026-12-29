"""Compile transformations and issue masks without opening files."""

from collections.abc import Iterator

import polars as pl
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
    CompiledExpression,
)
from chooong.datamorph.core.schema import check_parquet_type
from chooong.datamorph.plugins.columns.projection import ResolvedColumns
from chooong.datamorph.plugins.records import Mark, ResolvedRecords
from chooong.datamorph.rust import InternalNames

type EngineStep = ResolvedExpression | ResolvedPythonBatch | ResolvedColumns | ResolvedRecords


def internal_names(reserved: set[str]) -> Iterator[str]:
    return InternalNames(reserved)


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


def validate_steps(
    schema: pl.Schema,
    steps: tuple[EngineStep, ...],
    *,
    diagnostics: DiagnosticPolicy,
    execution: Execution,
) -> tuple[tuple[CompiledExpression | None, ...], pl.Schema]:
    """Check Python plugin contracts against each step's visible schema."""
    names = reserve_names(schema, steps)
    expressions: list[CompiledExpression | None] = []
    for index, step in enumerate(steps):
        expression = None
        with step_error_location(index, step.id, step.plugin):
            if isinstance(step, ResolvedColumns):
                schema = pl.Schema(
                    {column.target: schema[column.source] for column in step.bind(schema)}
                )
            elif isinstance(step, ResolvedRecords):
                schema = step.schema(schema)
            else:
                expression, _, schema = compile_expression(
                    pl.LazyFrame(schema=schema),
                    step,
                    schema,
                    names,
                    diagnostics=diagnostics,
                    execution=execution,
                )
        expressions.append(expression)
    return tuple(expressions), schema

"""Use the Rust file executor from the Python pipeline API."""

from __future__ import annotations

import errno
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path, WindowsPath
from typing import TYPE_CHECKING, ClassVar

import polars as pl
import polars.selectors as cs
from polars.exceptions import ComputeError, PolarsError
from pydantic import BaseModel

from chooong.datamorph.adapters.filesystem import PathScope
from chooong.datamorph.adapters.generation import PublicationDurabilityError
from chooong.datamorph.core.batch import BatchAdapter
from chooong.datamorph.core.diagnostics import DiagnosticPolicy
from chooong.datamorph.core.errors import (
    ConfigPath,
    ConfigurationError,
    DataMorphError,
    DataMorphIOError,
    ErrorContext,
    ErrorOperation,
    ExecutionError,
    FileAccessError,
    MissingFileError,
    OutputLimitError,
    PublicationConflictError,
    PublicationIOError,
    ResourceLimitError,
    SchemaError,
    SourceChangedError,
    SourceError,
    SourceErrorCode,
    SourceLimitError,
    SourceRecordError,
)
from chooong.datamorph.core.planning import reserve_names
from chooong.datamorph.core.plugin_api import (
    PluginExecutionError,
    ResolvedExpression,
    ResolvedPythonBatch,
    StepValidationError,
    step_error_location,
)
from chooong.datamorph.core.resources import ResourceBudget
from chooong.datamorph.rust import _NativeFilePlan, _NativePlanError

if TYPE_CHECKING:
    from chooong.datamorph.core.reject import CompiledExpression
    from chooong.datamorph.pipeline import ExecutionReport
    from chooong.datamorph.rust import TextBatch


class _Failure(BaseModel):
    code: str
    message: str
    operation: ErrorOperation | None
    record_index: int | None
    field: str | None
    step_id: str | None
    plugin_id: str | None
    path: Path | None
    published_output: Path | None
    config_path: ConfigPath | None


def _public_path(path: Path | None) -> Path | None:
    if not isinstance(path, WindowsPath):
        return path
    extended = "\\\\?\\"
    unc = extended + "UNC\\"
    text = str(path)
    if text.startswith(unc):
        return Path("\\\\" + text[len(unc) :])
    if text.startswith(extended) and len(path.drive) == len(extended) + 2:
        return Path(text[len(extended) :])
    return path


_ERROR_TYPES: dict[str, type[DataMorphError]] = {
    ConfigurationError.code: ConfigurationError,
    StepValidationError.code: StepValidationError,
    PluginExecutionError.code: PluginExecutionError,
    SourceChangedError.code: SourceChangedError,
    SourceError.code: SourceError,
    ResourceLimitError.code: ResourceLimitError,
    SchemaError.code: SchemaError,
}

_IO_ERRORS: dict[str, tuple[type[DataMorphIOError], int]] = {
    DataMorphIOError.code: (DataMorphIOError, errno.EIO),
    MissingFileError.code: (MissingFileError, errno.ENOENT),
    FileAccessError.code: (FileAccessError, errno.EACCES),
    PublicationIOError.code: (PublicationIOError, errno.EIO),
    PublicationConflictError.code: (PublicationConflictError, errno.EEXIST),
}


@dataclass(frozen=True, slots=True)
class _NativeIssue:
    code: str
    message: str
    field: str | None
    raw: bool = False
    raw_from_field: bool = False


@dataclass(frozen=True, slots=True)
class _BoundNativeBatch:
    adapter: BatchAdapter
    inputs: tuple[pl.Expr, ...]
    issues: tuple[_NativeIssue, ...]
    batch_independent: ClassVar[bool] = True

    def __call__(self, batch: TextBatch) -> object:
        frame = pl.DataFrame(batch).select(self.inputs)
        try:
            result = self.adapter.evaluate_frame(frame)
        except ResourceLimitError as exc:
            if exc.context is None:
                step = self.adapter.step
                exc.context = ErrorContext(
                    ErrorOperation.RUN, step_id=step.id, plugin_id=step.plugin
                )
            raise
        return result.struct.unnest().rechunk().__arrow_c_stream__()


@dataclass(frozen=True, slots=True)
class NativeBatchStep:
    """Bind the existing Python callback contract against the Rust step's input schema."""

    index: int
    step: ResolvedPythonBatch
    size: int
    budget: ResourceBudget

    def __call__(self, empty: TextBatch) -> _BoundNativeBatch:
        step = self.step
        with step_error_location(self.index, step.id, step.plugin):
            adapter = BatchAdapter.bind(step, pl.DataFrame(empty).schema, self.size, self.budget)
        inputs = tuple(cs.by_name(name).as_expr().alias(role) for role, name in step.inputs.items())
        issues = tuple(
            _NativeIssue(
                issue.code,
                issue.message,
                step.inputs[issue.input_role] if issue.input_role is not None else None,
                raw_from_field=True,
            )
            for issue in step.issues
        )
        return _BoundNativeBatch(adapter, inputs, issues)


@dataclass(frozen=True, slots=True)
class _BoundNativeExpression:
    step: ResolvedExpression
    masks: tuple[pl.Expr, ...]
    expressions: tuple[pl.Expr, ...]
    output: pl.Schema
    issues: tuple[_NativeIssue, ...]

    @property
    def batch_independent(self) -> bool:
        return self.step.batch_independent

    def __call__(self, batch: TextBatch) -> object:
        frame = pl.DataFrame(batch)
        if frame.is_empty():
            return pl.DataFrame(schema=self.output).__arrow_c_stream__()
        try:
            result = (
                frame.with_columns(self.masks)
                .with_columns(self.expressions)
                .select(self.output.names())
            )
        except PolarsError as exc:
            step = self.step
            raise PluginExecutionError(
                f"step {step.id!r}, plugin {step.plugin!r}: expression evaluation failed",
                context=ErrorContext(ErrorOperation.RUN, step_id=step.id, plugin_id=step.plugin),
            ) from exc
        return result.rechunk().__arrow_c_stream__()


@dataclass(frozen=True, slots=True)
class NativeExpressionStep:
    index: int
    step: ResolvedExpression
    diagnostics: DiagnosticPolicy
    prepared: CompiledExpression | None = None

    def __call__(self, empty: TextBatch) -> _BoundNativeExpression:
        step = self.step
        frame = pl.DataFrame(empty)
        schema = frame.schema
        names = reserve_names(schema, (step,))
        with step_error_location(self.index, step.id, step.plugin):
            if self.prepared is not None and schema == self.prepared.input_schema:
                value = self.prepared.value
                rules = tuple(issue.rule for issue in self.prepared.issues)
            else:
                result = step.build(schema)
                value, rules = result.value, result.issues
            value = value.alias(next(names))
            masks = tuple(rule.invalid.alias(next(names)) for rule in rules)
            raw: list[pl.Expr] = []
            issues: list[_NativeIssue] = []
            for rule, mask in zip(rules, masks, strict=True):
                include = (
                    rule.raw_value is not None and self.diagnostics.value(rule.field) is not None
                )
                if include and rule.raw_value is not None:
                    raw.append(
                        pl.when(pl.col(mask.meta.output_name()))
                        .then(rule.raw_value)
                        .cast(pl.String)
                        .alias(next(names))
                    )
                issues.append(_NativeIssue(rule.code, rule.message, rule.field, include))
            outputs = (value, *masks, *raw)
            try:
                output = (
                    frame.lazy()
                    .with_columns(masks)
                    .with_columns(value, *raw)
                    .select([expr.meta.output_name() for expr in outputs])
                    .collect_schema()
                )
            except PolarsError as exc:
                raise StepValidationError("invalid expression schema") from exc
            for rule, mask in zip(rules, masks, strict=True):
                if output[mask.meta.output_name()] != pl.Boolean:
                    raise StepValidationError(
                        f"step {step.id!r}, plugin {step.plugin!r}: issue {rule.code!r} "
                        "must have a Boolean mask"
                    )
        return _BoundNativeExpression(step, masks, (value, *raw), output, tuple(issues))


def _failure(exc: _NativePlanError, manifest: Path | None) -> DataMorphError:
    from chooong.datamorph.pipeline import PartialPublicationError, PipelineAbort

    payload, detail_message, rejected = exc.args
    if not isinstance(payload, str):
        return ExecutionError("invalid native pipeline response")
    detail = _Failure.model_validate_json(payload)
    path = _public_path(detail.path)
    published_output = _public_path(detail.published_output)
    message = detail_message if isinstance(detail_message, str) else detail.message
    if (
        rejected is True
        and isinstance(detail_message, str)
        and detail.step_id is not None
        and detail.plugin_id is not None
    ):
        failure: DataMorphError = PipelineAbort(
            detail.code, detail.step_id, detail.plugin_id, detail.field, detail_message
        )
    elif detail.code == PartialPublicationError.code and (
        published_output is not None and path is not None
    ):
        failure = PartialPublicationError(published_output, path)
        failure.__cause__ = exc.__cause__
    elif detail.code == PublicationDurabilityError.code and manifest is not None:
        failure = PublicationDurabilityError(manifest)
        failure.__cause__ = exc.__cause__
        return failure
    elif detail.code in _IO_ERRORS:
        category, number = _IO_ERRORS[detail.code]
        failure = category(number, detail.message, path)
    elif detail.code in SourceErrorCode:
        code = SourceErrorCode(detail.code)
        category_source = (
            SourceLimitError if code is SourceErrorCode.RESOURCE_LIMIT else SourceRecordError
        )
        failure = category_source(code, message, detail.record_index, detail.field)
        if code is SourceErrorCode.VALUE_INVALID:
            failure.__cause__ = ComputeError(message)
    elif detail.code == ResourceLimitError.code and detail.operation is ErrorOperation.WRITE_OUTPUT:
        failure = OutputLimitError(message, detail.record_index)
    else:
        failure = _ERROR_TYPES.get(detail.code, ExecutionError)(message)
    failure.record_index = detail.record_index
    failure.field = detail.field
    if detail.operation is not None:
        failure.context = ErrorContext(
            detail.operation, path, detail.step_id, detail.plugin_id, detail.config_path
        )
    return failure


@dataclass(frozen=True, slots=True, eq=False)
class NativeExecutionPlan:
    """Reusable file execution plan backed by the Rust executor."""

    _plan: _NativeFilePlan = field(repr=False)
    _scope: PathScope | None = field(repr=False)
    _manifest: Path | None = field(repr=False)

    @classmethod
    def _compile(
        cls,
        config: bytes,
        base: Path,
        diagnostic_key: bytes | None,
        scope: PathScope | None,
        manifest: Path | None,
        host_steps: Mapping[int, NativeBatchStep | NativeExpressionStep],
    ) -> NativeExecutionPlan:
        try:
            plan = _NativeFilePlan(config, base, diagnostic_key, dict(host_steps))
        except _NativePlanError as exc:
            failure = _failure(exc, manifest)
            raise failure from failure.__cause__
        return cls(plan, scope, manifest)

    @property
    def output_schema(self) -> pl.Schema:
        try:
            return pl.DataFrame(self._plan.output_schema()).schema
        except PolarsError as exc:
            raise SchemaError("the native output schema cannot be represented in Polars") from exc

    def explain(self) -> str:
        """Describe the bound steps and file destinations."""
        return self._plan.explain()

    def run(self) -> ExecutionReport:
        """Run with private staging and publish the completed artifacts."""
        if self._scope is not None:
            self._scope.check()
        try:
            return self._plan.run()
        except _NativePlanError as exc:
            failure = _failure(exc, self._manifest)
            raise failure from failure.__cause__

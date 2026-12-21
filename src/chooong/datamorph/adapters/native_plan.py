"""Use the Rust file executor from the Python pipeline API."""

from __future__ import annotations

import errno
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl
import polars.selectors as cs
from polars.exceptions import PolarsError
from pydantic import BaseModel

from chooong.datamorph.adapters.filesystem import PathScope
from chooong.datamorph.adapters.generation import PublicationDurabilityError
from chooong.datamorph.core.batch import BatchAdapter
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
    SourceErrorCode,
    SourceLimitError,
    SourceRecordError,
)
from chooong.datamorph.core.plugin_api import (
    PluginExecutionError,
    ResolvedPythonBatch,
    StepValidationError,
    step_error_location,
)
from chooong.datamorph.core.resources import ResourceBudget
from chooong.datamorph.rust import _NativeFilePlan, _NativePlanError

if TYPE_CHECKING:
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


_ERROR_TYPES: dict[str, type[DataMorphError]] = {
    ConfigurationError.code: ConfigurationError,
    StepValidationError.code: StepValidationError,
    PluginExecutionError.code: PluginExecutionError,
    SourceChangedError.code: SourceChangedError,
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


@dataclass(frozen=True, slots=True)
class _BoundNativeBatch:
    adapter: BatchAdapter
    inputs: tuple[pl.Expr, ...]
    issues: tuple[_NativeIssue, ...]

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
            )
            for issue in step.issues
        )
        return _BoundNativeBatch(adapter, inputs, issues)


def _failure(exc: _NativePlanError, manifest: Path | None) -> DataMorphError:
    from chooong.datamorph.pipeline import PartialPublicationError, PipelineAbort

    payload, rule_message = exc.args
    if not isinstance(payload, str):
        return ExecutionError("invalid native pipeline response")
    detail = _Failure.model_validate_json(payload)
    if (
        isinstance(rule_message, str)
        and detail.step_id is not None
        and detail.plugin_id is not None
    ):
        failure: DataMorphError = PipelineAbort(
            detail.code, detail.step_id, detail.plugin_id, detail.field, rule_message
        )
    elif detail.code == PartialPublicationError.code and (
        detail.published_output is not None and detail.path is not None
    ):
        failure = PartialPublicationError(detail.published_output, detail.path)
    elif detail.code == PublicationDurabilityError.code and manifest is not None:
        return PublicationDurabilityError(manifest)
    elif detail.code in _IO_ERRORS:
        category, number = _IO_ERRORS[detail.code]
        failure = category(number, detail.message, detail.path)
    elif detail.code in SourceErrorCode:
        code = SourceErrorCode(detail.code)
        category_source = (
            SourceLimitError if code is SourceErrorCode.RESOURCE_LIMIT else SourceRecordError
        )
        failure = category_source(code, detail.message, detail.record_index, detail.field)
    elif detail.code == ResourceLimitError.code and detail.operation is ErrorOperation.WRITE_OUTPUT:
        failure = OutputLimitError(detail.message, detail.record_index)
    else:
        failure = _ERROR_TYPES.get(detail.code, ExecutionError)(detail.message)
    failure.record_index = detail.record_index
    failure.field = detail.field
    if detail.operation is not None:
        failure.context = ErrorContext(
            detail.operation, detail.path, detail.step_id, detail.plugin_id, detail.config_path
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
        batch_steps: Mapping[int, NativeBatchStep],
    ) -> NativeExecutionPlan:
        try:
            plan = _NativeFilePlan(config, base, diagnostic_key, dict(batch_steps))
        except _NativePlanError as exc:
            raise _failure(exc, manifest) from None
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
            raise _failure(exc, self._manifest) from None

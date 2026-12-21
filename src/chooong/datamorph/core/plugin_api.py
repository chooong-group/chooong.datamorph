"""Version 1 of the public plugin contracts."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, replace
from dataclasses import field as dataclass_field
from enum import StrEnum
from functools import partial
from types import MappingProxyType
from typing import Annotated, Final, Self

import polars as pl
import polars.selectors as cs
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    FiniteFloat,
    ModelWrapValidatorHandler,
    RootModel,
    SerializerFunctionWrapHandler,
    StringConstraints,
    ValidationError,
    model_serializer,
    model_validator,
)

from chooong.datamorph.core.errors import (
    ErrorContext,
    ErrorOperation,
    PluginError,
    ResourceLimitError,
    first_validation_path,
)
from chooong.datamorph.rust import PLUGIN_API_VERSION as PLUGIN_API_VERSION
from chooong.datamorph.rust import validate_expression_roles, validate_plugin_roles

ENTRY_POINT_GROUP: Final = "chooong.datamorph.plugins"

Identifier = Annotated[str, StringConstraints(pattern=r"\S")]
type JsonValue = str | bool | int | FiniteFloat | list[JsonValue] | dict[str, JsonValue] | None


class PluginKind(StrEnum):
    EXPRESSION = "expression"
    PIPELINE = "pipeline"


class PluginBackend(StrEnum):
    POLARS = "polars"
    RUST = "rust"
    PYTHON_BATCH = "python_batch"


class StepValidationError(PluginError, ValueError):
    """The step's plugin, fields or parameters are invalid."""

    code = "STEP_VALIDATION_ERROR"

    def __init__(self, message: str, *, context: ErrorContext | None = None) -> None:
        self.context = context
        super().__init__(message)


@contextmanager
def step_error_location(index: int, step_id: str, plugin_id: str) -> Iterator[None]:
    try:
        yield
    except StepValidationError as exc:
        context = exc.context or ErrorContext(ErrorOperation.COMPILE)
        exc.context = replace(
            context,
            step_id=step_id,
            plugin_id=plugin_id,
            config_path=("steps", index, *(context.config_path or ())),
        )
        raise


class PluginRegistrationError(PluginError, ValueError):
    """An approved plugin cannot be registered."""

    code = "PLUGIN_REGISTRATION_ERROR"


class PluginExecutionError(PluginError, RuntimeError):
    """Plugin code failed or violated its result contract."""

    code = "PLUGIN_EXECUTION_ERROR"

    def __init__(self, message: str, *, context: ErrorContext | None = None) -> None:
        self.context = context
        super().__init__(message)


class PluginBindingError(ValueError):
    """A Core operation cannot bind its parameters to the input schema."""


def step_label(step_id: object, plugin: object) -> str:
    return f"step {step_id!r}, plugin {plugin!r}"


def validation_details(exc: ValidationError) -> str:
    return "; ".join(
        f"{'.'.join(map(str, error['loc'])) or '<root>'}: {error['msg']}"
        for error in exc.errors(include_url=False, include_context=False, include_input=False)
    )


class Step(BaseModel):
    """JSON-compatible step configuration, before plugin-specific validation."""

    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        frozen=True,
        revalidate_instances="always",
        hide_input_in_errors=True,
    )

    id: Identifier
    plugin: Identifier
    inputs: dict[Identifier, Identifier] = Field(default_factory=dict)
    output: Identifier | None = None
    params: dict[str, JsonValue] = Field(default_factory=dict)

    @model_serializer(mode="wrap")
    def preserve_omitted_fields(self, handler: SerializerFunctionWrapHandler) -> dict[str, object]:
        data: dict[str, object] = handler(self)
        fields_set = self.model_fields_set
        if "inputs" not in fields_set and not self.inputs:
            data.pop("inputs", None)
        if "output" not in fields_set and self.output is None:
            data.pop("output", None)
        if "params" not in fields_set and not self.params:
            data.pop("params", None)
        return data

    @model_validator(mode="wrap")
    @classmethod
    def with_context(cls, data: object, handler: ModelWrapValidatorHandler[Self]) -> Self:
        try:
            return handler(data)
        except ValidationError as exc:
            step_id: object
            plugin: object
            if isinstance(data, Step):
                step_id, plugin = data.id, data.plugin
            elif isinstance(data, Mapping):
                step_id, plugin = data.get("id"), data.get("plugin")
            else:
                step_id = plugin = None
            raise StepValidationError(
                f"{step_label(step_id, plugin)}: {validation_details(exc)}",
                context=ErrorContext(
                    ErrorOperation.CONFIGURE,
                    step_id=step_id if isinstance(step_id, str) and step_id.strip() else None,
                    plugin_id=plugin if isinstance(plugin, str) and plugin.strip() else None,
                    config_path=first_validation_path(exc),
                ),
            ) from exc


@dataclass(frozen=True, slots=True)
class InputDType:
    """An input role and its required Polars dtype."""

    role: str
    dtype: pl.DataType


@dataclass(frozen=True, slots=True)
class PluginManifest[Model: BaseModel]:
    name: str
    api_version: int
    kind: PluginKind
    backend: PluginBackend
    params_model: type[Model]
    input_roles: tuple[str, ...]
    streamable: bool
    deterministic: bool
    row_preserving: bool
    emits_issues: bool
    input_dtypes: tuple[InputDType, ...] = ()


@dataclass(frozen=True, slots=True, eq=False)
class IssueRule:
    """A mask and optional raw value evaluated against the current step input."""

    invalid: pl.Expr
    code: str
    message: str
    field: str | None = None
    raw_value: pl.Expr | None = None


@dataclass(frozen=True, slots=True, eq=False)
class ExpressionResult:
    value: pl.Expr
    issues: tuple[IssueRule, ...] = ()


@dataclass(frozen=True, slots=True, eq=False)
class PipelineResult:
    frame: pl.LazyFrame
    issues: tuple[IssueRule, ...] = ()


@dataclass(frozen=True, slots=True, eq=False)
class BatchInput:
    """Role-named columns and the positional row IDs for one callback."""

    frame: pl.DataFrame
    row_ids: pl.Series


@dataclass(frozen=True, slots=True, eq=False)
class BatchResult:
    """Values and masks in the input row order, with the corresponding row IDs."""

    row_ids: pl.Series
    value: pl.Series
    masks: tuple[pl.Series, ...] = ()


@dataclass(frozen=True, slots=True)
class BatchIssue:
    """Metadata for one returned mask, with an optional input role for diagnostics."""

    code: str
    message: str
    input_role: str | None = None


@dataclass(frozen=True, slots=True)
class ResolvedExpression:
    id: str
    plugin: str
    output: str
    manifest: PluginManifest[BaseModel]
    build_unbound: Callable[[], ExpressionResult]
    build_with_schema: Callable[[pl.Schema], ExpressionResult] | None = None
    batch_independent: bool = False

    def build(self, schema: pl.Schema | None = None) -> ExpressionResult:
        """Build the value and masks once when adding this step to a plan."""
        if schema is not None and self.build_with_schema is not None:
            return self.build_with_schema(schema)
        return self.build_unbound()


@dataclass(frozen=True, slots=True)
class ResolvedPipeline:
    id: str
    plugin: str
    manifest: PluginManifest[BaseModel]
    apply_bound: Callable[[pl.LazyFrame], PipelineResult]

    def apply(self, frame: pl.LazyFrame) -> PipelineResult:
        """Build the new lazy plan and its input-relative masks."""
        if not isinstance(frame, pl.LazyFrame):
            raise TypeError(f"{step_label(self.id, self.plugin)}: frame must be a Polars LazyFrame")
        return self.apply_bound(frame)


@dataclass(frozen=True, slots=True)
class ResolvedPythonBatch:
    id: str
    plugin: str
    output: str
    manifest: PluginManifest[BaseModel]
    inputs: Mapping[str, str]
    output_dtype: pl.DataType
    issues: tuple[BatchIssue, ...]
    apply_bound: Callable[[BatchInput], BatchResult]

    def apply(self, batch: BatchInput) -> BatchResult:
        """Call the bound plugin. The engine adapter validates its results."""
        try:
            return self.apply_bound(batch)
        except ResourceLimitError as exc:
            if exc.context is None:
                exc.context = ErrorContext(
                    ErrorOperation.RUN, step_id=self.id, plugin_id=self.plugin
                )
            raise
        except Exception as exc:
            raise PluginExecutionError(
                f"{step_label(self.id, self.plugin)}: Python batch callback failed",
                context=ErrorContext(ErrorOperation.RUN, step_id=self.id, plugin_id=self.plugin),
            ) from exc


type ResolvedStep = ResolvedExpression | ResolvedPipeline | ResolvedPythonBatch


def has_text(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def check_manifest(manifest: PluginManifest[BaseModel], kind: PluginKind) -> None:
    if not has_text(manifest.name):
        raise ValueError("manifest.name must be a non-empty ID")
    if type(manifest.api_version) is not int or manifest.api_version != PLUGIN_API_VERSION:
        raise ValueError(f"manifest.api_version must be {PLUGIN_API_VERSION}")
    if manifest.kind is not kind:
        raise ValueError(f"manifest.kind must be {kind.value!r}")
    if not isinstance(manifest.backend, PluginBackend):
        raise ValueError("manifest.backend must be a PluginBackend")
    model = manifest.params_model
    if (
        not isinstance(model, type)
        or not issubclass(model, BaseModel)
        or issubclass(model, RootModel)
    ):
        raise ValueError("manifest.params_model must be a Pydantic model with named fields")
    check_roles(manifest.input_roles, kind)
    check_input_dtypes(manifest)
    for field, value in (
        ("streamable", manifest.streamable),
        ("deterministic", manifest.deterministic),
        ("row_preserving", manifest.row_preserving),
        ("emits_issues", manifest.emits_issues),
    ):
        if not isinstance(value, bool):
            raise ValueError(f"manifest.{field} must be a boolean")


def check_roles(roles: tuple[str, ...], kind: PluginKind) -> None:
    if not isinstance(roles, tuple) or not all(has_text(role) for role in roles):
        raise ValueError("manifest.input_roles must be a tuple of non-empty role names")
    validate_plugin_roles(
        [role.encode("utf-8", "surrogatepass") for role in roles], kind is PluginKind.PIPELINE
    )


def check_input_dtypes(manifest: PluginManifest[BaseModel]) -> None:
    constraints = manifest.input_dtypes
    if not isinstance(constraints, tuple):
        raise ValueError("manifest.input_dtypes must be a tuple")
    seen: set[str] = set()
    for constraint in constraints:
        if (
            not isinstance(constraint, InputDType)
            or constraint.role not in manifest.input_roles
            or not isinstance(constraint.dtype, pl.DataType)
            or constraint.role in seen
        ):
            raise ValueError("manifest.input_dtypes requires one dtype per constrained input role")
        seen.add(constraint.role)


def check_issues(value: object, *, emits_issues: bool) -> None:
    if not isinstance(value, tuple):
        raise TypeError("result.issues must be a tuple")
    if value and not emits_issues:
        raise ValueError("result.issues contradicts manifest.emits_issues=False")
    for index, rule in enumerate(value):
        if not is_issue_rule(rule):
            raise TypeError(f"result.issues.{index} must be a valid IssueRule")


def is_issue_rule(rule: object) -> bool:
    return (
        isinstance(rule, IssueRule)
        and isinstance(rule.invalid, pl.Expr)
        and has_text(rule.code)
        and has_text(rule.message)
        and (rule.field is None or has_text(rule.field))
        and (rule.raw_value is None or isinstance(rule.raw_value, pl.Expr))
    )


def bind_params[Model: BaseModel](model: type[Model], step: Step) -> Model:
    try:
        return model.model_validate(step.params, extra="forbid")
    except ValidationError as exc:
        raise StepValidationError(
            f"{step_label(step.id, step.plugin)}: params: {validation_details(exc)}",
            context=ErrorContext(
                ErrorOperation.COMPILE,
                step_id=step.id,
                plugin_id=step.plugin,
                config_path=("params", *first_validation_path(exc)),
            ),
        ) from exc
    except Exception as exc:
        raise PluginExecutionError(
            f"{step_label(step.id, step.plugin)}: params validation failed",
            context=ErrorContext(ErrorOperation.COMPILE, step_id=step.id, plugin_id=step.plugin),
        ) from exc


def check_input_schema(
    inputs: Mapping[str, str], constraints: tuple[InputDType, ...], schema: pl.Schema
) -> None:
    for role, name in inputs.items():
        if name not in schema:
            raise PluginBindingError(f"missing input column {name!r} for role {role!r}")
    for constraint in constraints:
        name = inputs[constraint.role]
        if schema[name] != constraint.dtype:
            raise PluginBindingError(
                f"input column {name!r} requires {constraint.dtype}, got {schema[name]}"
            )


def bind_expression_fields(step: Step, roles: tuple[str, ...]) -> tuple[Mapping[str, str], str]:
    context = step_label(step.id, step.plugin)
    try:
        validate_expression_roles(
            [role.encode("utf-8", "surrogatepass") for role in roles],
            [role.encode("utf-8", "surrogatepass") for role in step.inputs],
        )
    except ValueError as exc:
        raise StepValidationError(
            f"{context}: {exc}",
            context=ErrorContext(
                ErrorOperation.COMPILE,
                step_id=step.id,
                plugin_id=step.plugin,
                config_path=("inputs",),
            ),
        ) from None
    if step.output is None:
        raise StepValidationError(
            f"{context}: output is required for expression plugins",
            context=ErrorContext(
                ErrorOperation.COMPILE,
                step_id=step.id,
                plugin_id=step.plugin,
                config_path=("output",),
            ),
        )
    return MappingProxyType({role: step.inputs[role] for role in roles}), step.output


class Plugin(ABC):
    __slots__ = ()

    @abstractmethod
    def describe(self) -> PluginManifest[BaseModel]: ...

    @abstractmethod
    def validate_contract(self) -> None: ...

    @abstractmethod
    def resolve_plugin(self, step: Step) -> ResolvedStep: ...


@dataclass(frozen=True, slots=True)
class ExpressionPluginBase[Model: BaseModel](Plugin):
    manifest: PluginManifest[Model]
    batch_independent: bool = dataclass_field(default=False, kw_only=True)

    def describe(self) -> PluginManifest[BaseModel]:
        return self.manifest

    def validate_contract(self) -> None:
        check_manifest(self.manifest, PluginKind.EXPRESSION)
        if not isinstance(self.batch_independent, bool):
            raise TypeError("batch_independent must be a boolean")

    @abstractmethod
    def expression(
        self, inputs: Mapping[str, pl.Expr], params: Model, schema: pl.Schema | None
    ) -> ExpressionResult: ...

    def resolve_plugin(self, step: Step) -> ResolvedExpression:
        context = step_label(step.id, step.plugin)
        operation = ErrorContext(ErrorOperation.COMPILE, step_id=step.id, plugin_id=step.plugin)
        input_names, output = bind_expression_fields(step, self.manifest.input_roles)
        inputs = MappingProxyType(
            {role: cs.by_name(name).as_expr() for role, name in input_names.items()}
        )
        params = bind_params(self.manifest.params_model, step)

        def build(schema: pl.Schema | None) -> ExpressionResult:
            try:
                if schema is not None:
                    check_input_schema(input_names, self.manifest.input_dtypes, schema)
                result = self.expression(inputs, params, schema)
            except PluginBindingError as exc:
                raise StepValidationError(f"{context}: {exc}") from exc
            except Exception as exc:
                raise PluginExecutionError(f"{context}: build failed", context=operation) from exc
            try:
                if not isinstance(result, ExpressionResult) or not isinstance(
                    result.value, pl.Expr
                ):
                    raise TypeError("build must return ExpressionResult with a Polars Expr value")
                check_issues(result.issues, emits_issues=self.manifest.emits_issues)
                return result
            except (TypeError, ValueError) as exc:
                raise PluginExecutionError(
                    f"{context}: build failed: {exc}", context=operation
                ) from exc

        return ResolvedExpression(
            step.id,
            step.plugin,
            output,
            self.manifest,
            partial(build, None),
            build,
            self.batch_independent,
        )


@dataclass(frozen=True, slots=True)
class ExpressionPlugin[Model: BaseModel](ExpressionPluginBase[Model]):
    build: Callable[[Mapping[str, pl.Expr], Model], ExpressionResult]

    def validate_contract(self) -> None:
        check_manifest(self.manifest, PluginKind.EXPRESSION)
        if not callable(self.build):
            raise TypeError("expression plugin requires callable build")

    def expression(
        self, inputs: Mapping[str, pl.Expr], params: Model, schema: pl.Schema | None
    ) -> ExpressionResult:
        return self.build(inputs, params)


@dataclass(frozen=True, slots=True)
class SchemaExpressionPlugin[Model: BaseModel](ExpressionPluginBase[Model]):
    build: Callable[[Mapping[str, pl.Expr], Model, pl.Schema], ExpressionResult]

    def expression(
        self, inputs: Mapping[str, pl.Expr], params: Model, schema: pl.Schema | None
    ) -> ExpressionResult:
        if schema is None:
            raise PluginBindingError("build requires the input schema")
        return self.build(inputs, params, schema)


@dataclass(frozen=True, slots=True)
class PythonBatchPlugin[Model: BaseModel](Plugin):
    """An elementwise expression implemented by a bounded Python batch callback."""

    manifest: PluginManifest[Model]
    output_dtype: pl.DataType
    apply: Callable[[BatchInput, Model], BatchResult]
    issues: tuple[BatchIssue, ...] = ()

    def describe(self) -> PluginManifest[BaseModel]:
        return self.manifest

    def validate_contract(self) -> None:
        check_manifest(self.manifest, PluginKind.EXPRESSION)
        if self.manifest.backend is not PluginBackend.PYTHON_BATCH:
            raise ValueError("PythonBatchPlugin requires backend 'python_batch'")
        if not self.manifest.input_roles:
            raise ValueError("PythonBatchPlugin requires at least one input role")
        if not isinstance(self.output_dtype, pl.DataType) or not callable(self.apply):
            raise TypeError("PythonBatchPlugin requires an output dtype and callable apply")
        if not isinstance(self.issues, tuple) or (self.issues and not self.manifest.emits_issues):
            raise ValueError("issues must be a tuple consistent with manifest.emits_issues")
        for issue in self.issues:
            if (
                not isinstance(issue, BatchIssue)
                or not has_text(issue.code)
                or not has_text(issue.message)
                or (
                    issue.input_role is not None
                    and issue.input_role not in self.manifest.input_roles
                )
            ):
                raise ValueError("each BatchIssue requires a code, message and optional input role")

    def resolve_plugin(self, step: Step) -> ResolvedPythonBatch:
        inputs, output = bind_expression_fields(step, self.manifest.input_roles)
        params = bind_params(self.manifest.params_model, step)
        return ResolvedPythonBatch(
            step.id,
            step.plugin,
            output,
            self.manifest,
            inputs,
            self.output_dtype,
            self.issues,
            lambda batch: self.apply(batch, params),
        )


@dataclass(frozen=True, slots=True)
class PipelinePluginBase[Model: BaseModel](Plugin):
    manifest: PluginManifest[Model]

    def describe(self) -> PluginManifest[BaseModel]:
        return self.manifest

    def validate_contract(self) -> None:
        check_manifest(self.manifest, PluginKind.PIPELINE)

    def bind_parameters(self, step: Step) -> Model:
        context = step_label(step.id, step.plugin)
        forbidden = step.model_fields_set & {"inputs", "output"}
        if step.inputs:
            forbidden.add("inputs")
        if forbidden:
            raise StepValidationError(
                f"{context}: pipeline plugins forbid fields {sorted(forbidden)}"
            )
        return bind_params(self.manifest.params_model, step)


@dataclass(frozen=True, slots=True)
class PipelinePlugin[Model: BaseModel](PipelinePluginBase[Model]):
    apply: Callable[[pl.LazyFrame, Model], PipelineResult]

    def validate_contract(self) -> None:
        check_manifest(self.manifest, PluginKind.PIPELINE)
        if not callable(self.apply):
            raise TypeError("pipeline plugin requires callable apply")

    def resolve_plugin(self, step: Step) -> ResolvedPipeline:
        context = step_label(step.id, step.plugin)
        operation = ErrorContext(ErrorOperation.RUN, step_id=step.id, plugin_id=step.plugin)
        params = self.bind_parameters(step)

        def apply(frame: pl.LazyFrame) -> PipelineResult:
            try:
                result = self.apply(frame, params)
            except Exception as exc:
                raise PluginExecutionError(f"{context}: apply failed", context=operation) from exc
            try:
                if not isinstance(result, PipelineResult) or not isinstance(
                    result.frame, pl.LazyFrame
                ):
                    raise TypeError("apply must return PipelineResult with a Polars LazyFrame")
                check_issues(result.issues, emits_issues=self.manifest.emits_issues)
                return result
            except (TypeError, ValueError) as exc:
                raise PluginExecutionError(
                    f"{context}: apply failed: {exc}", context=operation
                ) from exc

        return ResolvedPipeline(step.id, step.plugin, self.manifest, apply)

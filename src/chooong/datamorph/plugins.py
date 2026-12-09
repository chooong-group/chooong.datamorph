"""Version 1 of the public plugin contract and registry."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from functools import partial
from importlib.metadata import EntryPoint, entry_points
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

PLUGIN_API_VERSION: Final = 1
ENTRY_POINT_GROUP: Final = "chooong.datamorph.plugins"

_Identifier = Annotated[str, StringConstraints(pattern=r"\S")]
type _JsonValue = str | bool | int | FiniteFloat | list[_JsonValue] | dict[str, _JsonValue] | None


class PluginKind(StrEnum):
    EXPRESSION = "expression"
    PIPELINE = "pipeline"


class PluginBackend(StrEnum):
    POLARS = "polars"
    RUST = "rust"
    PYTHON_BATCH = "python_batch"


class StepValidationError(ValueError):
    """The step's plugin, fields or parameters are invalid."""


class PluginRegistrationError(ValueError):
    """An approved plugin cannot be registered."""


class PluginExecutionError(RuntimeError):
    """Plugin code failed or violated its result contract."""


class _PluginBindingError(ValueError):
    """A Core operation cannot bind its parameters to the input schema."""


def _context(step_id: object, plugin: object) -> str:
    return f"step {step_id!r}, plugin {plugin!r}"


def _validation_details(exc: ValidationError) -> str:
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

    id: _Identifier
    plugin: _Identifier
    inputs: dict[_Identifier, _Identifier] = Field(default_factory=dict)
    output: _Identifier | None = None
    params: dict[str, _JsonValue] = Field(default_factory=dict)

    @model_serializer(mode="wrap")
    def _preserve_omitted_fields(self, handler: SerializerFunctionWrapHandler) -> dict[str, object]:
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
    def _with_context(cls, data: object, handler: ModelWrapValidatorHandler[Self]) -> Self:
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
            raise ValueError(f"{_context(step_id, plugin)}: {_validation_details(exc)}") from exc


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
    _build: Callable[[], ExpressionResult]
    _build_with_schema: Callable[[pl.Schema], ExpressionResult] | None = None

    def build(self, schema: pl.Schema | None = None) -> ExpressionResult:
        """Build the value and masks once when adding this step to a plan."""
        if schema is not None and self._build_with_schema is not None:
            return self._build_with_schema(schema)
        return self._build()


@dataclass(frozen=True, slots=True)
class ResolvedPipeline:
    id: str
    plugin: str
    manifest: PluginManifest[BaseModel]
    _apply: Callable[[pl.LazyFrame], PipelineResult]

    def apply(self, frame: pl.LazyFrame) -> PipelineResult:
        """Build the new lazy plan and its input-relative masks."""
        if not isinstance(frame, pl.LazyFrame):
            raise TypeError(f"{_context(self.id, self.plugin)}: frame must be a Polars LazyFrame")
        return self._apply(frame)


@dataclass(frozen=True, slots=True)
class ResolvedPythonBatch:
    id: str
    plugin: str
    output: str
    manifest: PluginManifest[BaseModel]
    inputs: Mapping[str, str]
    output_dtype: pl.DataType
    issues: tuple[BatchIssue, ...]
    _apply: Callable[[BatchInput], BatchResult]

    def apply(self, batch: BatchInput) -> BatchResult:
        """Call the bound plugin. The engine adapter validates its results."""
        try:
            return self._apply(batch)
        except Exception as exc:
            raise PluginExecutionError(
                f"{_context(self.id, self.plugin)}: Python batch callback failed"
            ) from exc


type ResolvedStep = ResolvedExpression | ResolvedPipeline | ResolvedPythonBatch


def _has_text(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _check_manifest(manifest: PluginManifest[BaseModel], kind: PluginKind) -> None:
    if not _has_text(manifest.name):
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
    _check_roles(manifest.input_roles, kind)
    _check_input_dtypes(manifest)
    for field, value in (
        ("streamable", manifest.streamable),
        ("deterministic", manifest.deterministic),
        ("row_preserving", manifest.row_preserving),
        ("emits_issues", manifest.emits_issues),
    ):
        if not isinstance(value, bool):
            raise ValueError(f"manifest.{field} must be a boolean")


def _check_roles(roles: tuple[str, ...], kind: PluginKind) -> None:
    if not isinstance(roles, tuple) or not all(_has_text(role) for role in roles):
        raise ValueError("manifest.input_roles must be a tuple of non-empty role names")
    if len(set(roles)) != len(roles):
        raise ValueError("manifest.input_roles contains duplicate names")
    if kind is PluginKind.PIPELINE and roles:
        raise ValueError("manifest.input_roles must be empty for pipeline plugins")


def _check_input_dtypes(manifest: PluginManifest[BaseModel]) -> None:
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


def _check_issues(value: object, *, emits_issues: bool) -> None:
    if not isinstance(value, tuple):
        raise TypeError("result.issues must be a tuple")
    if value and not emits_issues:
        raise ValueError("result.issues contradicts manifest.emits_issues=False")
    for index, rule in enumerate(value):
        if not _is_issue_rule(rule):
            raise TypeError(f"result.issues.{index} must be a valid IssueRule")


def _is_issue_rule(rule: object) -> bool:
    return (
        isinstance(rule, IssueRule)
        and isinstance(rule.invalid, pl.Expr)
        and _has_text(rule.code)
        and _has_text(rule.message)
        and (rule.field is None or _has_text(rule.field))
        and (rule.raw_value is None or isinstance(rule.raw_value, pl.Expr))
    )


def _bind_params[Model: BaseModel](model: type[Model], step: Step) -> Model:
    try:
        return model.model_validate(step.params, extra="forbid")
    except ValidationError as exc:
        raise StepValidationError(
            f"{_context(step.id, step.plugin)}: params: {_validation_details(exc)}"
        ) from exc
    except Exception as exc:
        raise PluginExecutionError(
            f"{_context(step.id, step.plugin)}: params validation failed"
        ) from exc


def _check_input_schema(
    inputs: Mapping[str, str], constraints: tuple[InputDType, ...], schema: pl.Schema
) -> None:
    for role, name in inputs.items():
        if name not in schema:
            raise _PluginBindingError(f"missing input column {name!r} for role {role!r}")
    for constraint in constraints:
        name = inputs[constraint.role]
        if schema[name] != constraint.dtype:
            raise _PluginBindingError(
                f"input column {name!r} requires {constraint.dtype}, got {schema[name]}"
            )


def _bind_expression_fields(step: Step, roles: tuple[str, ...]) -> tuple[Mapping[str, str], str]:
    context = _context(step.id, step.plugin)
    missing = sorted(set(roles) - step.inputs.keys())
    extra = sorted(step.inputs.keys() - set(roles))
    if missing or extra:
        raise StepValidationError(
            f"{context}: inputs: missing roles {missing}; extra roles {extra}"
        )
    if step.output is None:
        raise StepValidationError(f"{context}: output is required for expression plugins")
    return MappingProxyType({role: step.inputs[role] for role in roles}), step.output


class _Plugin(ABC):
    __slots__ = ()

    @abstractmethod
    def _manifest(self) -> PluginManifest[BaseModel]: ...

    @abstractmethod
    def _check(self) -> None: ...

    @abstractmethod
    def _resolve(self, step: Step) -> ResolvedStep: ...


@dataclass(frozen=True, slots=True)
class _ExpressionPlugin[Model: BaseModel](_Plugin):
    manifest: PluginManifest[Model]

    def _manifest(self) -> PluginManifest[BaseModel]:
        return self.manifest

    def _check(self) -> None:
        _check_manifest(self.manifest, PluginKind.EXPRESSION)

    @abstractmethod
    def _expression(
        self, inputs: Mapping[str, pl.Expr], params: Model, schema: pl.Schema | None
    ) -> ExpressionResult: ...

    def _resolve(self, step: Step) -> ResolvedExpression:
        context = _context(step.id, step.plugin)
        input_names, output = _bind_expression_fields(step, self.manifest.input_roles)
        inputs = MappingProxyType(
            {role: cs.by_name(name).as_expr() for role, name in input_names.items()}
        )
        params = _bind_params(self.manifest.params_model, step)

        def build(schema: pl.Schema | None) -> ExpressionResult:
            try:
                if schema is not None:
                    _check_input_schema(input_names, self.manifest.input_dtypes, schema)
                result = self._expression(inputs, params, schema)
                if not isinstance(result, ExpressionResult) or not isinstance(
                    result.value, pl.Expr
                ):
                    raise TypeError("build must return ExpressionResult with a Polars Expr value")
                _check_issues(result.issues, emits_issues=self.manifest.emits_issues)
                return result
            except _PluginBindingError as exc:
                raise StepValidationError(f"{context}: {exc}") from exc
            except Exception as exc:
                raise PluginExecutionError(f"{context}: build failed: {exc}") from exc

        return ResolvedExpression(
            step.id, step.plugin, output, self.manifest, partial(build, None), build
        )


@dataclass(frozen=True, slots=True)
class ExpressionPlugin[Model: BaseModel](_ExpressionPlugin[Model]):
    build: Callable[[Mapping[str, pl.Expr], Model], ExpressionResult]

    def _check(self) -> None:
        _check_manifest(self.manifest, PluginKind.EXPRESSION)
        if not callable(self.build):
            raise TypeError("expression plugin requires callable build")

    def _expression(
        self, inputs: Mapping[str, pl.Expr], params: Model, schema: pl.Schema | None
    ) -> ExpressionResult:
        return self.build(inputs, params)


@dataclass(frozen=True, slots=True)
class _SchemaExpressionPlugin[Model: BaseModel](_ExpressionPlugin[Model]):
    build: Callable[[Mapping[str, pl.Expr], Model, pl.Schema], ExpressionResult]

    def _expression(
        self, inputs: Mapping[str, pl.Expr], params: Model, schema: pl.Schema | None
    ) -> ExpressionResult:
        if schema is None:
            raise _PluginBindingError("build requires the input schema")
        return self.build(inputs, params, schema)


@dataclass(frozen=True, slots=True)
class PythonBatchPlugin[Model: BaseModel](_Plugin):
    """An elementwise expression implemented by a bounded Python batch callback."""

    manifest: PluginManifest[Model]
    output_dtype: pl.DataType
    apply: Callable[[BatchInput, Model], BatchResult]
    issues: tuple[BatchIssue, ...] = ()

    def _manifest(self) -> PluginManifest[BaseModel]:
        return self.manifest

    def _check(self) -> None:
        _check_manifest(self.manifest, PluginKind.EXPRESSION)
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
                or not _has_text(issue.code)
                or not _has_text(issue.message)
                or (
                    issue.input_role is not None
                    and issue.input_role not in self.manifest.input_roles
                )
            ):
                raise ValueError("each BatchIssue requires a code, message and optional input role")

    def _resolve(self, step: Step) -> ResolvedPythonBatch:
        inputs, output = _bind_expression_fields(step, self.manifest.input_roles)
        params = _bind_params(self.manifest.params_model, step)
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
class _PipelinePlugin[Model: BaseModel](_Plugin):
    manifest: PluginManifest[Model]

    def _manifest(self) -> PluginManifest[BaseModel]:
        return self.manifest

    def _check(self) -> None:
        _check_manifest(self.manifest, PluginKind.PIPELINE)

    def _bind(self, step: Step) -> Model:
        context = _context(step.id, step.plugin)
        forbidden = step.model_fields_set & {"inputs", "output"}
        if step.inputs:
            forbidden.add("inputs")
        if forbidden:
            raise StepValidationError(
                f"{context}: pipeline plugins forbid fields {sorted(forbidden)}"
            )
        return _bind_params(self.manifest.params_model, step)


@dataclass(frozen=True, slots=True)
class PipelinePlugin[Model: BaseModel](_PipelinePlugin[Model]):
    apply: Callable[[pl.LazyFrame, Model], PipelineResult]

    def _check(self) -> None:
        _check_manifest(self.manifest, PluginKind.PIPELINE)
        if not callable(self.apply):
            raise TypeError("pipeline plugin requires callable apply")

    def _resolve(self, step: Step) -> ResolvedPipeline:
        context = _context(step.id, step.plugin)
        params = self._bind(step)

        def apply(frame: pl.LazyFrame) -> PipelineResult:
            try:
                result = self.apply(frame, params)
                if not isinstance(result, PipelineResult) or not isinstance(
                    result.frame, pl.LazyFrame
                ):
                    raise TypeError("apply must return PipelineResult with a Polars LazyFrame")
                _check_issues(result.issues, emits_issues=self.manifest.emits_issues)
                return result
            except Exception as exc:
                raise PluginExecutionError(f"{context}: apply failed: {exc}") from exc

        return ResolvedPipeline(step.id, step.plugin, self.manifest, apply)


def _register(candidate: object, announced: str | None = None) -> _Plugin:
    if not isinstance(candidate, (_ExpressionPlugin, _PipelinePlugin, PythonBatchPlugin)):
        raise PluginRegistrationError(
            f"plugin {announced!r}: expected an ExpressionPlugin, PipelinePlugin "
            "or PythonBatchPlugin instance"
        )
    plugin: _Plugin = candidate
    manifest = plugin._manifest()
    if not isinstance(manifest, PluginManifest):
        raise PluginRegistrationError(f"plugin {announced!r}: expected a PluginManifest")
    try:
        plugin._check()
        if announced is not None and manifest.name != announced:
            raise ValueError(f"manifest.name {manifest.name!r} does not match the entry point ID")
    except (ValueError, TypeError) as exc:
        raise PluginRegistrationError(f"plugin {announced or manifest.name!r}: {exc}") from exc
    return plugin


def _approved_entries(occupied: set[str], allowed: frozenset[str]) -> tuple[EntryPoint, ...]:
    if not allowed:
        return ()
    approved = tuple(
        entry for entry in entry_points(group=ENTRY_POINT_GROUP) if entry.name in allowed
    )
    for entry in approved:
        if entry.name in occupied:
            raise PluginRegistrationError(f"plugin {entry.name!r}: duplicate registered ID")
        occupied.add(entry.name)
    return approved


@dataclass(frozen=True, slots=True, init=False)
class PluginRegistry:
    """Immutable registry snapshot. Approved plugins execute as trusted host code."""

    _plugins: Mapping[str, _Plugin]

    def __init__(
        self,
        plugins: Iterable[_Plugin] = (),
        *,
        allowed_external_ids: Iterable[str] = (),
    ) -> None:
        if isinstance(allowed_external_ids, str):
            raise PluginRegistrationError("allowed_external_ids must be a collection of IDs")
        allowed = frozenset(allowed_external_ids)
        if not all(_has_text(name) for name in allowed):
            raise PluginRegistrationError("allowed_external_ids must contain non-empty IDs")
        registered: dict[str, _Plugin] = {}
        for candidate in tuple(plugins):
            plugin = _register(candidate)
            name = plugin._manifest().name
            if name in registered:
                raise PluginRegistrationError(f"plugin {name!r}: duplicate registered ID")
            registered[name] = plugin

        for entry in _approved_entries(set(registered), allowed):
            try:
                candidate_object: object = entry.load()
            except Exception as exc:
                raise PluginRegistrationError(
                    f"plugin {entry.name!r}: entry point load failed"
                ) from exc
            registered[entry.name] = _register(candidate_object, entry.name)

        object.__setattr__(self, "_plugins", MappingProxyType(registered))

    @classmethod
    def with_core(cls, *, allowed_external_ids: Iterable[str] = ()) -> Self:
        """Build a snapshot of bundled plugins and explicitly approved entry points."""
        from chooong.datamorph._builtins import CORE_PLUGINS
        from chooong.datamorph._rust_expression import _INCREMENT

        return cls((*CORE_PLUGINS, _INCREMENT), allowed_external_ids=allowed_external_ids)

    @property
    def plugin_ids(self) -> tuple[str, ...]:
        return tuple(sorted(self._plugins))

    def resolve(self, step: Step) -> ResolvedStep:
        """Validate plugin-specific fields and bind a step without executing data."""
        step = Step.model_validate(step)
        plugin = self._plugins.get(step.plugin)
        if plugin is None:
            raise StepValidationError(f"{_context(step.id, step.plugin)}: unknown plugin")
        return plugin._resolve(step)

"""Core projections with a fixed, row-preserving execution path."""

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Annotated

import polars as pl
import polars.selectors as cs
from pydantic import BaseModel, Field

from chooong.datamorph.core.plugin_api import (
    Identifier,
    PipelinePluginBase,
    PipelineResult,
    PluginBindingError,
    PluginKind,
    ResolvedPipeline,
    Step,
    StepValidationError,
    step_label,
)
from chooong.datamorph.plugins.common import ColumnsParams, Params, expression_manifest


@dataclass(frozen=True, slots=True)
class Column:
    source: str
    target: str

    def expression(self) -> pl.Expr:
        return cs.by_name(self.source).as_expr().alias(self.target)


def check_sources(names: Iterable[str], schema: pl.Schema) -> None:
    missing = [name for name in names if name not in schema]
    if missing:
        raise PluginBindingError(f"missing column(s) {missing}")


@dataclass(frozen=True, slots=True)
class Select:
    columns: tuple[str, ...]

    @property
    def targets(self) -> tuple[str, ...]:
        return self.columns

    def bind(self, schema: pl.Schema) -> tuple[Column, ...]:
        if len(set(self.columns)) != len(self.columns):
            raise PluginBindingError("params.columns contains duplicate names")
        check_sources(self.columns, schema)
        return tuple(Column(name, name) for name in self.columns)


@dataclass(frozen=True, slots=True)
class Rename:
    mapping: Mapping[str, str]

    @property
    def targets(self) -> tuple[str, ...]:
        return tuple(self.mapping.values())

    def bind(self, schema: pl.Schema) -> tuple[Column, ...]:
        check_sources(self.mapping, schema)
        targets = set(self.targets)
        if len(targets) != len(self.mapping):
            raise PluginBindingError("params.mapping contains duplicate targets")
        if collisions := sorted(targets.intersection(schema).difference(self.mapping)):
            raise PluginBindingError(f"rename targets collide with untouched columns {collisions}")
        return tuple(Column(name, self.mapping.get(name, name)) for name in schema)


type ColumnOperation = Select | Rename


@dataclass(frozen=True, slots=True)
class ResolvedColumns(ResolvedPipeline):
    operation: ColumnOperation

    def bind(self, schema: pl.Schema) -> tuple[Column, ...]:
        try:
            return self.operation.bind(schema)
        except PluginBindingError as exc:
            raise StepValidationError(f"{step_label(self.id, self.plugin)}: {exc}") from exc


@dataclass(frozen=True, slots=True)
class ColumnPlugin[Model: BaseModel](PipelinePluginBase[Model]):
    operation: Callable[[Model], ColumnOperation]

    def resolve_plugin(self, step: Step) -> ResolvedColumns:
        operation = self.operation(self.bind_parameters(step))

        def apply(frame: pl.LazyFrame) -> PipelineResult:
            columns = resolved.bind(frame.collect_schema())
            return PipelineResult(frame.select(column.expression() for column in columns))

        resolved = ResolvedColumns(step.id, step.plugin, self.manifest, apply, operation)
        return resolved


class RenameParams(Params):
    mapping: Annotated[dict[Identifier, Identifier], Field(min_length=1)]


def select(params: ColumnsParams) -> Select:
    return Select(tuple(params.columns))


def rename(params: RenameParams) -> Rename:
    return Rename(MappingProxyType(params.mapping))


PLUGINS = (
    ColumnPlugin(
        expression_manifest(
            "core.columns.select", ColumnsParams, kind=PluginKind.PIPELINE, input_roles=()
        ),
        select,
    ),
    ColumnPlugin(
        expression_manifest(
            "core.columns.rename", RenameParams, kind=PluginKind.PIPELINE, input_roles=()
        ),
        rename,
    ),
)

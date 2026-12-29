"""Core projections with a fixed, row-preserving execution path."""

from collections.abc import Callable, Mapping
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
from chooong.datamorph.rust import (
    COLUMN_RENAME_ID,
    COLUMN_SELECT_ID,
    bind_column_rename,
    bind_column_select,
)


@dataclass(frozen=True, slots=True)
class Column:
    source: str
    target: str

    def expression(self) -> pl.Expr:
        return cs.by_name(self.source).as_expr().alias(self.target)


@dataclass(frozen=True, slots=True)
class Select:
    columns: tuple[str, ...]

    @property
    def targets(self) -> tuple[str, ...]:
        return self.columns

    def bind(self, schema: pl.Schema) -> tuple[Column, ...]:
        try:
            columns = bind_column_select(list(schema), list(self.columns))
        except ValueError as exc:
            raise PluginBindingError(str(exc)) from None
        return tuple(Column(source, target) for source, target in columns)


@dataclass(frozen=True, slots=True)
class Rename:
    mapping: Mapping[str, str]

    @property
    def targets(self) -> tuple[str, ...]:
        return tuple(self.mapping.values())

    def bind(self, schema: pl.Schema) -> tuple[Column, ...]:
        try:
            columns = bind_column_rename(list(schema), list(self.mapping.items()))
        except ValueError as exc:
            raise PluginBindingError(str(exc)) from None
        return tuple(Column(source, target) for source, target in columns)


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
            COLUMN_SELECT_ID, ColumnsParams, kind=PluginKind.PIPELINE, input_roles=()
        ),
        select,
    ),
    ColumnPlugin(
        expression_manifest(
            COLUMN_RENAME_ID, RenameParams, kind=PluginKind.PIPELINE, input_roles=()
        ),
        rename,
    ),
)

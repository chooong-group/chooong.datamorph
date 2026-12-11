"""Core projections with a fixed, row-preserving execution path."""

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Annotated

import polars as pl
import polars.selectors as cs
from pydantic import BaseModel, Field

from chooong.datamorph.core.plugin_api import (
    PipelineResult,
    PluginKind,
    ResolvedPipeline,
    Step,
    StepValidationError,
    _context,
    _Identifier,
    _PipelinePlugin,
    _PluginBindingError,
)
from chooong.datamorph.plugins.common import _ColumnsParams, _manifest, _Params


@dataclass(frozen=True, slots=True)
class _Column:
    source: str
    target: str

    def expression(self) -> pl.Expr:
        return cs.by_name(self.source).as_expr().alias(self.target)


def _check_sources(names: Iterable[str], schema: pl.Schema) -> None:
    missing = [name for name in names if name not in schema]
    if missing:
        raise _PluginBindingError(f"missing column(s) {missing}")


@dataclass(frozen=True, slots=True)
class _Select:
    columns: tuple[str, ...]

    @property
    def targets(self) -> tuple[str, ...]:
        return self.columns

    def bind(self, schema: pl.Schema) -> tuple[_Column, ...]:
        if len(set(self.columns)) != len(self.columns):
            raise _PluginBindingError("params.columns contains duplicate names")
        _check_sources(self.columns, schema)
        return tuple(_Column(name, name) for name in self.columns)


@dataclass(frozen=True, slots=True)
class _Rename:
    mapping: Mapping[str, str]

    @property
    def targets(self) -> tuple[str, ...]:
        return tuple(self.mapping.values())

    def bind(self, schema: pl.Schema) -> tuple[_Column, ...]:
        _check_sources(self.mapping, schema)
        targets = set(self.targets)
        if len(targets) != len(self.mapping):
            raise _PluginBindingError("params.mapping contains duplicate targets")
        if collisions := sorted(targets.intersection(schema).difference(self.mapping)):
            raise _PluginBindingError(f"rename targets collide with untouched columns {collisions}")
        return tuple(_Column(name, self.mapping.get(name, name)) for name in schema)


type _ColumnOperation = _Select | _Rename


@dataclass(frozen=True, slots=True)
class _ResolvedColumns(ResolvedPipeline):
    operation: _ColumnOperation

    def bind(self, schema: pl.Schema) -> tuple[_Column, ...]:
        try:
            return self.operation.bind(schema)
        except _PluginBindingError as exc:
            raise StepValidationError(f"{_context(self.id, self.plugin)}: {exc}") from exc


@dataclass(frozen=True, slots=True)
class _ColumnPlugin[Model: BaseModel](_PipelinePlugin[Model]):
    operation: Callable[[Model], _ColumnOperation]

    def _resolve(self, step: Step) -> _ResolvedColumns:
        operation = self.operation(self._bind(step))

        def apply(frame: pl.LazyFrame) -> PipelineResult:
            columns = resolved.bind(frame.collect_schema())
            return PipelineResult(frame.select(column.expression() for column in columns))

        resolved = _ResolvedColumns(step.id, step.plugin, self.manifest, apply, operation)
        return resolved


class _RenameParams(_Params):
    mapping: Annotated[dict[_Identifier, _Identifier], Field(min_length=1)]


def _select(params: _ColumnsParams) -> _Select:
    return _Select(tuple(params.columns))


def _rename(params: _RenameParams) -> _Rename:
    return _Rename(MappingProxyType(params.mapping))


PLUGINS = (
    _ColumnPlugin(
        _manifest("core.columns.select", _ColumnsParams, kind=PluginKind.PIPELINE, input_roles=()),
        _select,
    ),
    _ColumnPlugin(
        _manifest("core.columns.rename", _RenameParams, kind=PluginKind.PIPELINE, input_roles=()),
        _rename,
    ),
)

"""Exact duplicate detection and stable removal by named scalar keys."""

from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Annotated

import polars as pl
import polars.selectors as cs
from pydantic import BaseModel, Field

from chooong.datamorph.core.plugin_api import (
    PLUGIN_API_VERSION,
    PipelineResult,
    PluginBackend,
    PluginKind,
    PluginManifest,
    ResolvedPipeline,
    Step,
    StepValidationError,
    _context,
    _Identifier,
    _PipelinePlugin,
)
from chooong.datamorph.plugins.common import _ColumnsParams


class _Keep(StrEnum):
    FIRST = "first"
    LAST = "last"


class _MarkParams(_ColumnsParams):
    output: _Identifier


class _RemoveParams(_ColumnsParams):
    keep: Annotated[_Keep, Field(strict=False)] = _Keep.FIRST


@dataclass(frozen=True, slots=True)
class _Mark:
    columns: tuple[str, ...]
    output: str

    def apply(self, frame: pl.LazyFrame) -> pl.LazyFrame:
        key = pl.struct(cs.by_name(*self.columns))
        return frame.with_columns(key.is_duplicated().alias(self.output))


@dataclass(frozen=True, slots=True)
class _Remove:
    columns: tuple[str, ...]
    keep: _Keep

    def apply(self, frame: pl.LazyFrame) -> pl.LazyFrame:
        key = pl.struct(cs.by_name(*self.columns))
        keep = key.is_first_distinct() if self.keep is _Keep.FIRST else key.is_last_distinct()
        return frame.filter(keep)


type _RecordsOperation = _Mark | _Remove


@dataclass(frozen=True, slots=True)
class _ResolvedRecords(ResolvedPipeline):
    operation: _RecordsOperation

    def schema(self, schema: pl.Schema) -> pl.Schema:
        columns = self.operation.columns
        failure = None
        if len(set(columns)) != len(columns):
            failure = "params.columns contains duplicate names"
        elif missing := [name for name in columns if name not in schema]:
            failure = f"missing duplicate key columns {missing}"
        elif nested := [name for name in columns if schema[name].is_nested()]:
            failure = f"duplicate keys require scalar columns, got {nested}"
        if failure is not None:
            raise StepValidationError(f"{_context(self.id, self.plugin)}: {failure}")
        if isinstance(self.operation, _Mark):
            return pl.Schema({**schema, self.operation.output: pl.Boolean()})
        return schema


@dataclass(frozen=True, slots=True)
class _RecordsPlugin[Model: BaseModel](_PipelinePlugin[Model]):
    operation: Callable[[Model], _RecordsOperation]

    def _resolve(self, step: Step) -> _ResolvedRecords:
        operation = self.operation(self._bind(step))

        def apply(frame: pl.LazyFrame) -> PipelineResult:
            resolved.schema(frame.collect_schema())
            return PipelineResult(operation.apply(frame))

        resolved = _ResolvedRecords(step.id, step.plugin, self.manifest, apply, operation)
        return resolved


def _mark(params: _MarkParams) -> _Mark:
    return _Mark(tuple(params.columns), params.output)


def _remove(params: _RemoveParams) -> _Remove:
    return _Remove(tuple(params.columns), params.keep)


def _manifest[Model: BaseModel](
    name: str, params: type[Model], *, row_preserving: bool
) -> PluginManifest[Model]:
    return PluginManifest(
        name=name,
        api_version=PLUGIN_API_VERSION,
        kind=PluginKind.PIPELINE,
        backend=PluginBackend.POLARS,
        params_model=params,
        input_roles=(),
        streamable=False,
        deterministic=True,
        row_preserving=row_preserving,
        emits_issues=False,
    )


PLUGINS = (
    _RecordsPlugin(_manifest("dedup.mark", _MarkParams, row_preserving=True), _mark),
    _RecordsPlugin(_manifest("records.deduplicate", _RemoveParams, row_preserving=False), _remove),
)

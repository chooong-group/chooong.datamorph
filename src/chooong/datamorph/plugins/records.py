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
    Identifier,
    PipelinePluginBase,
    PipelineResult,
    PluginBackend,
    PluginKind,
    PluginManifest,
    ResolvedPipeline,
    Step,
    StepValidationError,
    step_label,
)
from chooong.datamorph.plugins.common import ColumnsParams


class Keep(StrEnum):
    FIRST = "first"
    LAST = "last"


class MarkParams(ColumnsParams):
    output: Identifier


class RemoveParams(ColumnsParams):
    keep: Annotated[Keep, Field(strict=False)] = Keep.FIRST


@dataclass(frozen=True, slots=True)
class Mark:
    columns: tuple[str, ...]
    output: str

    def apply(self, frame: pl.LazyFrame) -> pl.LazyFrame:
        key = pl.struct(cs.by_name(*self.columns))
        return frame.with_columns(key.is_duplicated().alias(self.output))


@dataclass(frozen=True, slots=True)
class Remove:
    columns: tuple[str, ...]
    keep: Keep

    def apply(self, frame: pl.LazyFrame) -> pl.LazyFrame:
        key = pl.struct(cs.by_name(*self.columns))
        keep = key.is_first_distinct() if self.keep is Keep.FIRST else key.is_last_distinct()
        return frame.filter(keep)


type RecordsOperation = Mark | Remove


@dataclass(frozen=True, slots=True)
class ResolvedRecords(ResolvedPipeline):
    operation: RecordsOperation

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
            raise StepValidationError(f"{step_label(self.id, self.plugin)}: {failure}")
        if isinstance(self.operation, Mark):
            return pl.Schema({**schema, self.operation.output: pl.Boolean()})
        return schema


@dataclass(frozen=True, slots=True)
class RecordsPlugin[Model: BaseModel](PipelinePluginBase[Model]):
    operation: Callable[[Model], RecordsOperation]

    def resolve_plugin(self, step: Step) -> ResolvedRecords:
        operation = self.operation(self.bind_parameters(step))

        def apply(frame: pl.LazyFrame) -> PipelineResult:
            resolved.schema(frame.collect_schema())
            return PipelineResult(operation.apply(frame))

        resolved = ResolvedRecords(step.id, step.plugin, self.manifest, apply, operation)
        return resolved


def mark(params: MarkParams) -> Mark:
    return Mark(tuple(params.columns), params.output)


def remove(params: RemoveParams) -> Remove:
    return Remove(tuple(params.columns), params.keep)


def records_manifest[Model: BaseModel](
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
    RecordsPlugin(records_manifest("dedup.mark", MarkParams, row_preserving=True), mark),
    RecordsPlugin(
        records_manifest("records.deduplicate", RemoveParams, row_preserving=False), remove
    ),
)

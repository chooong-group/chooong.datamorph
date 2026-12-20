"""Write byte-sized Parquet row groups from a streaming Polars plan."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Final

import polars as pl
import polars.selectors as cs
from polars.datatypes import DataTypeClass
from polars.io.partition import SinkedPathsCallbackArgs
from polars.io.plugins import register_io_source

from chooong.datamorph.core.config import WideIntegers
from chooong.datamorph.core.errors import SchemaError
from chooong.datamorph.rust import (
    PARQUET_ROW_GROUP_BYTES,
    PARQUET_ROW_GROUP_ROWS,
    CheckpointReader,
    ParquetBatchWriter,
    ParquetRowGroupBudget,
)

ROW_GROUP_SIZE: Final = PARQUET_ROW_GROUP_ROWS
ROW_GROUP_BYTES: Final = PARQUET_ROW_GROUP_BYTES


def interoperable_dtype(dtype: pl.DataType | DataTypeClass) -> pl.DataType | DataTypeClass:
    if dtype in (pl.Int128, pl.UInt128):
        return pl.String
    if isinstance(dtype, pl.List):
        return pl.List(interoperable_dtype(dtype.inner))
    if isinstance(dtype, pl.Array):
        return pl.Array(interoperable_dtype(dtype.inner), dtype.size)
    if isinstance(dtype, pl.Struct):
        return pl.Struct({field.name: interoperable_dtype(field.dtype) for field in dtype.fields})
    return dtype


def parquet_projection(schema: pl.Schema, policy: WideIntegers) -> tuple[pl.Expr, ...]:
    projection: list[pl.Expr] = []
    for name, dtype in schema.items():
        target = interoperable_dtype(dtype)
        if dtype == target:
            continue
        if policy is WideIntegers.REJECT:
            raise SchemaError(
                f"Parquet output column {name!r} contains a 128-bit integer; "
                "narrow it with core.cast or set sink.wide_integers='string'"
            )
        projection.append(cs.by_name(name).as_expr().cast(target))
    return tuple(projection)


def sized_batches(batch: pl.DataFrame) -> Iterator[pl.DataFrame]:
    if batch.height > 1 and batch.estimated_size() > ROW_GROUP_BYTES:
        middle = batch.height // 2
        yield from sized_batches(batch.slice(0, middle))
        yield from sized_batches(batch.slice(middle))
    else:
        yield batch


class ParquetGroups:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.writer: ParquetBatchWriter | None = None
        self.pending: list[pl.DataFrame] = []
        self.budget = ParquetRowGroupBudget(ROW_GROUP_SIZE, ROW_GROUP_BYTES)

    def append(self, batch: pl.DataFrame) -> None:
        if self.writer is None:
            self.writer = ParquetBatchWriter(self.path, batch.__arrow_c_stream__())
        self.writer.write(batch.rechunk().__arrow_c_stream__())

    def flush(self) -> None:
        self.append(pl.concat(self.pending))
        self.pending.clear()

    def write(self, batch: pl.DataFrame) -> None:
        if batch.is_empty():
            return
        for chunk in batch.iter_slices(ROW_GROUP_SIZE):
            for part in sized_batches(chunk):
                flush_before, flush_after = self.budget.push(
                    part.height, int(part.estimated_size())
                )
                if flush_before:
                    self.flush()
                self.pending.append(part)
                if flush_after:
                    self.flush()

    def finish(
        self, frame: pl.LazyFrame, validate: Callable[[pl.DataFrame], pl.DataFrame] | None
    ) -> int:
        if self.pending:
            self.flush()
        if self.writer is None:
            empty = pl.DataFrame(schema=frame.collect_schema())
            self.append(validate(empty) if validate is not None else empty)
        assert self.writer is not None
        return self.writer.finish()

    def close(self) -> None:
        if self.writer is not None:
            self.writer.close()


def write_adaptive_parquet(
    frame: pl.LazyFrame,
    path: Path,
    *,
    validate: Callable[[pl.DataFrame], pl.DataFrame] | None = None,
) -> int:
    groups = ParquetGroups(path)

    def write(batch: pl.DataFrame) -> None:
        groups.write(validate(batch) if validate is not None else batch)

    try:
        frame.sink_batches(write, engine="streaming", lazy=False)
        return groups.finish(frame, validate)
    finally:
        groups.close()


def scan(path: Path) -> pl.LazyFrame:
    return pl.scan_parquet(
        path, glob=False, hive_partitioning=False, low_memory=True, parallel="none"
    )


def scan_checkpoint(path: Path) -> pl.LazyFrame:
    schema = pl.DataFrame(CheckpointReader(path).empty_batch()).schema

    def batches(
        with_columns: list[str] | None,
        predicate: pl.Expr | None,
        n_rows: int | None,
        batch_size: int | None,
    ) -> Iterator[pl.DataFrame]:
        reader = CheckpointReader(path)
        remaining = n_rows
        # An empty projection still has to retain the row count in Polars.
        columns = with_columns if with_columns else None
        while remaining is None or remaining > 0:
            arrow = reader.read(columns)
            if arrow is None:
                return
            batch = pl.DataFrame(arrow)
            if predicate is not None:
                batch = batch.filter(predicate)
            if remaining is not None:
                batch = batch.head(remaining)
                remaining -= batch.height
            if batch_size:
                yield from batch.iter_slices(batch_size)
            else:
                yield batch

    return register_io_source(batches, schema=schema, validate_schema=True)


def write_parquet(frame: pl.LazyFrame, path: Path) -> int:
    rows: int | None = None

    def finished(result: SinkedPathsCallbackArgs) -> None:
        nonlocal rows
        rows = result.paths[0].num_rows if result.paths else 0

    frame.sink_parquet(
        path, row_group_size=ROW_GROUP_SIZE, engine="streaming", sinked_paths_callback=finished
    )
    if rows is None:
        raise RuntimeError("Polars did not report the completed Parquet sink")
    return rows

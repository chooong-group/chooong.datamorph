"""Validate schemas for the Python Parquet API."""

from __future__ import annotations

from pathlib import Path

import polars as pl
from polars.datatypes import DataTypeClass

from chooong.datamorph.core.config import WideIntegers
from chooong.datamorph.core.errors import SchemaError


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


def validate_parquet_schema(schema: pl.Schema, policy: WideIntegers) -> None:
    if policy is WideIntegers.REJECT:
        for name, dtype in schema.items():
            if dtype != interoperable_dtype(dtype):
                raise SchemaError(
                    f"Parquet output column {name!r} contains a 128-bit integer; "
                    "narrow it with core.cast or set sink.wide_integers='string'"
                )


def scan(path: Path) -> pl.LazyFrame:
    return pl.scan_parquet(
        path, glob=False, hive_partitioning=False, low_memory=True, parallel="none"
    )

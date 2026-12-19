"""Polars types for text schemas and the cast plugin."""

import polars as pl
from polars.exceptions import PolarsError

from chooong.datamorph.rust import MAX_DECIMAL_PRECISION as MAX_DECIMAL_PRECISION
from chooong.datamorph.rust import parse_polars_dtype


def parse_dtype(name: str) -> pl.DataType:
    try:
        dtype = parse_polars_dtype(name)
        pl.Series(dtype=dtype)
    except (ValueError, PolarsError, RecursionError, OverflowError):
        raise ValueError(f"unsupported dtype {name!r}") from None
    return dtype

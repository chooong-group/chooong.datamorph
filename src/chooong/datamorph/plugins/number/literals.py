"""Exact numeric literals derived from the bound Polars dtype."""

import math
import struct
from decimal import Decimal

import polars as pl
from polars.datatypes import DataTypeClass

from chooong.datamorph.core.schema import (
    _MAX_DECIMAL_PRECISION,
    _decimal,
    _IntegerBounds,
)

type _DType = pl.DataType | DataTypeClass
type _Number = int | float | Decimal


def _float(value: object, dtype: _DType) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("expected a finite number")
    try:
        converted = float(value)
        if dtype == pl.Float32:
            converted = struct.unpack("=f", struct.pack("=f", converted))[0]
    except OverflowError:
        raise ValueError(f"value is outside the {dtype} range") from None
    if not math.isfinite(converted) or converted != value:
        raise ValueError(f"value is not exactly representable as {dtype}")
    return converted


def _number(value: object, dtype: _DType) -> _Number:
    if dtype.is_integer():
        return _IntegerBounds.for_type(str(dtype)).parse(value, csv=False)
    if dtype.is_float():
        return _float(value, dtype)
    if isinstance(dtype, pl.Decimal):
        if type(value) is int and abs(value) < 10**_MAX_DECIMAL_PRECISION:
            value = str(value)
        return _decimal(value, dtype, trim_trailing_zeros=True)
    raise ValueError("expected an Integer, Float or Decimal input column")

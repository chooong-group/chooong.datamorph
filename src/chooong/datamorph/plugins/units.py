"""Convert Float64 measurements between explicitly selected units."""

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Annotated, Final

import polars as pl
from pydantic import Field

from chooong.datamorph.core.plugin_api import (
    ExpressionPlugin,
    ExpressionResult,
    InputDType,
    _PluginBindingError,
)
from chooong.datamorph.plugins.common import _VALUE, _checked, _manifest, _Params


class _Dimension(StrEnum):
    LENGTH = "length"
    MASS = "mass"
    VOLUME = "volume"
    TEMPERATURE = "temperature"


class _Unit(StrEnum):
    MM = "mm"
    CM = "cm"
    M = "m"
    KM = "km"
    IN = "in"
    FT = "ft"
    YD = "yd"
    MI = "mi"
    MG = "mg"
    G = "g"
    KG = "kg"
    T = "t"
    OZ = "oz"
    LB = "lb"
    ML = "mL"
    L = "L"
    M3 = "m3"
    GAL_US = "gal_us"
    CELSIUS = "degC"
    FAHRENHEIT = "degF"
    KELVIN = "K"


class _IssueCode(StrEnum):
    NON_FINITE = "UNIT_NON_FINITE"


@dataclass(frozen=True, slots=True)
class _Conversion:
    dimension: _Dimension
    scale: float
    origin: float = 0.0


_UNITS: Final = {
    _Unit.MM: _Conversion(_Dimension.LENGTH, 0.001),
    _Unit.CM: _Conversion(_Dimension.LENGTH, 0.01),
    _Unit.M: _Conversion(_Dimension.LENGTH, 1.0),
    _Unit.KM: _Conversion(_Dimension.LENGTH, 1000.0),
    _Unit.IN: _Conversion(_Dimension.LENGTH, 0.0254),
    _Unit.FT: _Conversion(_Dimension.LENGTH, 0.3048),
    _Unit.YD: _Conversion(_Dimension.LENGTH, 0.9144),
    _Unit.MI: _Conversion(_Dimension.LENGTH, 1609.344),
    _Unit.MG: _Conversion(_Dimension.MASS, 0.000001),
    _Unit.G: _Conversion(_Dimension.MASS, 0.001),
    _Unit.KG: _Conversion(_Dimension.MASS, 1.0),
    _Unit.T: _Conversion(_Dimension.MASS, 1000.0),
    _Unit.OZ: _Conversion(_Dimension.MASS, 0.028349523125),
    _Unit.LB: _Conversion(_Dimension.MASS, 0.45359237),
    _Unit.ML: _Conversion(_Dimension.VOLUME, 0.001),
    _Unit.L: _Conversion(_Dimension.VOLUME, 1.0),
    _Unit.M3: _Conversion(_Dimension.VOLUME, 1000.0),
    _Unit.GAL_US: _Conversion(_Dimension.VOLUME, 3.785411784),
    _Unit.CELSIUS: _Conversion(_Dimension.TEMPERATURE, 1.0),
    _Unit.FAHRENHEIT: _Conversion(_Dimension.TEMPERATURE, 5 / 9, 32.0),
    _Unit.KELVIN: _Conversion(_Dimension.TEMPERATURE, 1.0, 273.15),
}


class _ConvertParams(_Params):
    from_unit: Annotated[_Unit, Field(strict=False)]
    to_unit: Annotated[_Unit, Field(strict=False)]


def _convert(inputs: Mapping[str, pl.Expr], params: _ConvertParams) -> ExpressionResult:
    start, end = _UNITS[params.from_unit], _UNITS[params.to_unit]
    if start.dimension is not end.dimension:
        raise _PluginBindingError("params.from_unit and params.to_unit require the same dimension")
    source = inputs[_VALUE]
    converted = source
    if params.from_unit is not params.to_unit:
        converted = (source - start.origin) * (start.scale / end.scale) + end.origin
    finite = (source.is_finite() & converted.is_finite()).fill_null(False)
    return _checked(
        source,
        pl.when(finite).then(converted),
        source.is_not_null() & ~finite,
        _IssueCode.NON_FINITE,
        "Input and converted measurement must be finite",
    )


PLUGINS = (
    ExpressionPlugin(
        _manifest(
            "units.convert",
            _ConvertParams,
            input_dtypes=(InputDType(_VALUE, pl.Float64()),),
            emits_issues=True,
        ),
        _convert,
    ),
)

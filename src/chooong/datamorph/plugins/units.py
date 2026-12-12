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
    PluginBindingError,
)
from chooong.datamorph.plugins.common import VALUE, Params, checked, expression_manifest


class Dimension(StrEnum):
    LENGTH = "length"
    MASS = "mass"
    VOLUME = "volume"
    TEMPERATURE = "temperature"


class Unit(StrEnum):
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


class IssueCode(StrEnum):
    NON_FINITE = "UNIT_NON_FINITE"


@dataclass(frozen=True, slots=True)
class Conversion:
    dimension: Dimension
    scale: float
    origin: float = 0.0


UNITS: Final = {
    Unit.MM: Conversion(Dimension.LENGTH, 0.001),
    Unit.CM: Conversion(Dimension.LENGTH, 0.01),
    Unit.M: Conversion(Dimension.LENGTH, 1.0),
    Unit.KM: Conversion(Dimension.LENGTH, 1000.0),
    Unit.IN: Conversion(Dimension.LENGTH, 0.0254),
    Unit.FT: Conversion(Dimension.LENGTH, 0.3048),
    Unit.YD: Conversion(Dimension.LENGTH, 0.9144),
    Unit.MI: Conversion(Dimension.LENGTH, 1609.344),
    Unit.MG: Conversion(Dimension.MASS, 0.000001),
    Unit.G: Conversion(Dimension.MASS, 0.001),
    Unit.KG: Conversion(Dimension.MASS, 1.0),
    Unit.T: Conversion(Dimension.MASS, 1000.0),
    Unit.OZ: Conversion(Dimension.MASS, 0.028349523125),
    Unit.LB: Conversion(Dimension.MASS, 0.45359237),
    Unit.ML: Conversion(Dimension.VOLUME, 0.001),
    Unit.L: Conversion(Dimension.VOLUME, 1.0),
    Unit.M3: Conversion(Dimension.VOLUME, 1000.0),
    Unit.GAL_US: Conversion(Dimension.VOLUME, 3.785411784),
    Unit.CELSIUS: Conversion(Dimension.TEMPERATURE, 1.0),
    Unit.FAHRENHEIT: Conversion(Dimension.TEMPERATURE, 5 / 9, 32.0),
    Unit.KELVIN: Conversion(Dimension.TEMPERATURE, 1.0, 273.15),
}


class ConvertParams(Params):
    from_unit: Annotated[Unit, Field(strict=False)]
    to_unit: Annotated[Unit, Field(strict=False)]


def convert(inputs: Mapping[str, pl.Expr], params: ConvertParams) -> ExpressionResult:
    start, end = UNITS[params.from_unit], UNITS[params.to_unit]
    if start.dimension is not end.dimension:
        raise PluginBindingError("params.from_unit and params.to_unit require the same dimension")
    source = inputs[VALUE]
    converted = source
    if params.from_unit is not params.to_unit:
        converted = (source - start.origin) * (start.scale / end.scale) + end.origin
    finite = (source.is_finite() & converted.is_finite()).fill_null(False)
    return checked(
        source,
        pl.when(finite).then(converted),
        source.is_not_null() & ~finite,
        IssueCode.NON_FINITE,
        "Input and converted measurement must be finite",
    )


PLUGINS = (
    ExpressionPlugin(
        expression_manifest(
            "units.convert",
            ConvertParams,
            input_dtypes=(InputDType(VALUE, pl.Float64()),),
            emits_issues=True,
        ),
        convert,
    ),
)

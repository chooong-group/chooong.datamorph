"""WGS 84 positions, spherical distances and Web Mercator reprojection."""

import math
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Annotated, Final, Self

import polars as pl
from chooong.datamorph_specialized.common import NoParams, Params, manifest
from pydantic import Field, model_validator

from chooong.datamorph.plugins import ExpressionPlugin, ExpressionResult, IssueRule

_LONGITUDE: Final = "longitude"
_LATITUDE: Final = "latitude"
_POINT_ROLES: Final = (_LONGITUDE, _LATITUDE)
_DISTANCE_ROLES: Final = ("from_lon", "from_lat", "to_lon", "to_lat")
_MAX_LONGITUDE: Final = 180.0
_MAX_LATITUDE: Final = 90.0
_MEAN_RADIUS_METRES: Final = 6_371_008.8
_RAD_PER_DEGREE: Final = math.pi / 180
_MERCATOR_RADIUS: Final = 6_378_137.0
_MERCATOR_LATITUDE_LIMIT: Final = 85.06
_MERCATOR_EASTING_LIMIT: Final = math.pi * _MERCATOR_RADIUS
_MERCATOR_NORTHING_LIMIT: Final = (
    math.asinh(math.tan(_MERCATOR_LATITUDE_LIMIT * _RAD_PER_DEGREE)) * _MERCATOR_RADIUS
)
_X: Final = "x"
_Y: Final = "y"


class _IssueCode(StrEnum):
    INVALID = "GEO_COORDINATE_INVALID"
    OUT_OF_RANGE = "GEO_COORDINATE_OUT_OF_RANGE"


@dataclass(frozen=True, slots=True, eq=False)
class _Point:
    longitude: pl.Expr
    latitude: pl.Expr

    def issues(self, present: pl.Expr) -> tuple[IssueRule, ...]:
        return (
            *_check_axis(self.longitude, present, _MAX_LONGITUDE),
            *_check_axis(self.latitude, present, _MAX_LATITUDE),
        )


def _check_axis(
    axis: pl.Expr, present: pl.Expr, limit: float, description: str = "WGS 84"
) -> tuple[IssueRule, IssueRule]:
    finite = axis.is_finite().fill_null(False)
    field = axis.meta.output_name()
    return (
        IssueRule(
            present & ~finite,
            _IssueCode.INVALID,
            f"{description} coordinate must be finite",
            field,
        ),
        IssueRule(
            (present & finite & ~axis.is_between(-limit, limit)).fill_null(False),
            _IssueCode.OUT_OF_RANGE,
            f"{description} coordinate is outside the permitted range",
            field,
        ),
    )


def _result(value: pl.Expr, present: pl.Expr, rules: tuple[IssueRule, ...]) -> ExpressionResult:
    valid = present & ~pl.any_horizontal(rule.invalid for rule in rules)
    return ExpressionResult(pl.when(valid).then(value), rules)


def _validate(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    point = _Point(inputs[_LONGITUDE], inputs[_LATITUDE])
    present = pl.all_horizontal(expr.is_not_null() for expr in inputs.values())
    value = pl.struct(
        point.longitude.alias(_LONGITUDE),
        point.latitude.alias(_LATITUDE),
    )
    return _result(value, present, point.issues(present))


def _geojson(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    point = _Point(inputs[_LONGITUDE], inputs[_LATITUDE])
    present = pl.all_horizontal(expr.is_not_null() for expr in inputs.values())
    value = pl.struct(
        pl.lit("Point").alias("type"),
        pl.concat_list(point.longitude, point.latitude).alias("coordinates"),
    ).struct.json_encode()
    return _result(value, present, point.issues(present))


def _longitude_delta(start: pl.Expr, end: pl.Expr) -> pl.Expr:
    delta = (end - start).abs()
    # Avoid adding 180 degrees to small separations before wrapping.
    return pl.when(delta > _MAX_LONGITUDE).then(360.0 - delta).otherwise(delta)


def _cos_latitude(latitude: pl.Expr) -> pl.Expr:
    # All longitudes denote the same point at a pole.
    return (
        pl.when(latitude.abs() == _MAX_LATITUDE)
        .then(0.0)
        .otherwise((latitude * _RAD_PER_DEGREE).cos())
    )


def _haversine(degrees: pl.Expr) -> pl.Expr:
    return (degrees * (_RAD_PER_DEGREE / 2)).sin().pow(2)


def _distance(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    start = _Point(inputs["from_lon"], inputs["from_lat"])
    end = _Point(inputs["to_lon"], inputs["to_lat"])
    dlon = _longitude_delta(start.longitude, end.longitude)
    cos_product = _cos_latitude(start.latitude) * _cos_latitude(end.latitude)
    a = _haversine(end.latitude - start.latitude) + cos_product * _haversine(dlon)
    # Compute the complementary haversine directly to retain precision near antipodes.
    b = _haversine(end.latitude + start.latitude) + cos_product * _haversine(_MAX_LONGITUDE - dlon)
    angle = 2 * pl.arctan2(a.sqrt(), b.sqrt())
    present = pl.all_horizontal(expr.is_not_null() for expr in inputs.values())
    return _result(
        angle * _MEAN_RADIUS_METRES, present, (*start.issues(present), *end.issues(present))
    )


class _Crs(StrEnum):
    WGS84 = "EPSG:4326"
    WEB_MERCATOR = "EPSG:3857"


class _Axes(StrEnum):
    LON_LAT = "longitude_latitude"
    LAT_LON = "latitude_longitude"
    EAST_NORTH = "easting_northing"
    NORTH_EAST = "northing_easting"


class _Unit(StrEnum):
    DEGREE = "degree"
    METRE = "metre"


class _CoordinateSystem(Params):
    crs: Annotated[_Crs, Field(strict=False)]
    axis_order: Annotated[_Axes, Field(strict=False)]
    unit: Annotated[_Unit, Field(strict=False)]

    @model_validator(mode="after")
    def check_axes_and_unit(self) -> Self:
        if self.crs is _Crs.WGS84:
            if (
                self.axis_order not in (_Axes.LON_LAT, _Axes.LAT_LON)
                or self.unit is not _Unit.DEGREE
            ):
                raise ValueError("EPSG:4326 requires geographic axes and degree units")
        elif (
            self.axis_order not in (_Axes.EAST_NORTH, _Axes.NORTH_EAST)
            or self.unit is not _Unit.METRE
        ):
            raise ValueError("EPSG:3857 requires projected axes and metre units")
        return self

    def reverse_axes(self) -> bool:
        return self.axis_order in (_Axes.LAT_LON, _Axes.NORTH_EAST)


class _TransformParams(Params):
    source: _CoordinateSystem
    target: _CoordinateSystem

    @model_validator(mode="after")
    def check_pair(self) -> Self:
        if self.source.crs is self.target.crs:
            raise ValueError("Configure a transformation between EPSG:4326 and EPSG:3857")
        return self


def _transform(inputs: Mapping[str, pl.Expr], params: _TransformParams) -> ExpressionResult:
    first, second = inputs[_X], inputs[_Y]
    east, north = (second, first) if params.source.reverse_axes() else (first, second)
    present = first.is_not_null() & second.is_not_null()
    if params.source.crs is _Crs.WGS84:
        description = "WGS 84 to Web Mercator"
        rules = (
            *_check_axis(east, present, _MAX_LONGITUDE, description),
            *_check_axis(north, present, _MERCATOR_LATITUDE_LIMIT, description),
        )
        # Keep projected boundary coordinates inside the inverse domain across libm variants.
        easting = ((east * _RAD_PER_DEGREE) * _MERCATOR_RADIUS).clip(
            -_MERCATOR_EASTING_LIMIT, _MERCATOR_EASTING_LIMIT
        )
        northing = ((north * _RAD_PER_DEGREE).tan().arcsinh() * _MERCATOR_RADIUS).clip(
            -_MERCATOR_NORTHING_LIMIT, _MERCATOR_NORTHING_LIMIT
        )
    else:
        description = "Web Mercator"
        rules = (
            *_check_axis(east, present, _MERCATOR_EASTING_LIMIT, description),
            *_check_axis(north, present, _MERCATOR_NORTHING_LIMIT, description),
        )
        easting = ((east / _MERCATOR_RADIUS) / _RAD_PER_DEGREE).clip(
            -_MAX_LONGITUDE, _MAX_LONGITUDE
        )
        northing = ((north / _MERCATOR_RADIUS).sinh().arctan() / _RAD_PER_DEGREE).clip(
            -_MERCATOR_LATITUDE_LIMIT, _MERCATOR_LATITUDE_LIMIT
        )
    x, y = (northing, easting) if params.target.reverse_axes() else (easting, northing)
    return _result(pl.struct(x.alias(_X), y.alias(_Y)), present, rules)


COORDINATES_VALIDATE = ExpressionPlugin(
    manifest("geo.coordinates.validate", NoParams, _POINT_ROLES, pl.Float64()), _validate
)
DISTANCE_HAVERSINE = ExpressionPlugin(
    manifest("geo.distance.haversine", NoParams, _DISTANCE_ROLES, pl.Float64()), _distance
)
GEOJSON_POINT = ExpressionPlugin(
    manifest("geo.geojson.point", NoParams, _POINT_ROLES, pl.Float64()), _geojson
)
COORDINATES_TRANSFORM = ExpressionPlugin(
    manifest("geo.coordinates.transform", _TransformParams, (_X, _Y), pl.Float64()), _transform
)

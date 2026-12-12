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

LONGITUDE: Final = "longitude"
LATITUDE: Final = "latitude"
POINT_ROLES: Final = (LONGITUDE, LATITUDE)
DISTANCE_ROLES: Final = ("from_lon", "from_lat", "to_lon", "to_lat")
MAX_LONGITUDE: Final = 180.0
MAX_LATITUDE: Final = 90.0
MEAN_RADIUS_METRES: Final = 6_371_008.8
RAD_PER_DEGREE: Final = math.pi / 180
MERCATOR_RADIUS: Final = 6_378_137.0
MERCATOR_LATITUDE_LIMIT: Final = 85.06
MERCATOR_EASTING_LIMIT: Final = math.pi * MERCATOR_RADIUS
MERCATOR_NORTHING_LIMIT: Final = (
    math.asinh(math.tan(MERCATOR_LATITUDE_LIMIT * RAD_PER_DEGREE)) * MERCATOR_RADIUS
)
X: Final = "x"
Y: Final = "y"


class IssueCode(StrEnum):
    INVALID = "GEO_COORDINATE_INVALID"
    OUT_OF_RANGE = "GEO_COORDINATE_OUT_OF_RANGE"


@dataclass(frozen=True, slots=True, eq=False)
class Point:
    longitude: pl.Expr
    latitude: pl.Expr

    def issues(self, present: pl.Expr) -> tuple[IssueRule, ...]:
        return (
            *check_axis(self.longitude, present, MAX_LONGITUDE),
            *check_axis(self.latitude, present, MAX_LATITUDE),
        )


def check_axis(
    axis: pl.Expr, present: pl.Expr, limit: float, description: str = "WGS 84"
) -> tuple[IssueRule, IssueRule]:
    finite = axis.is_finite().fill_null(False)
    field = axis.meta.output_name()
    return (
        IssueRule(
            present & ~finite,
            IssueCode.INVALID,
            f"{description} coordinate must be finite",
            field,
        ),
        IssueRule(
            (present & finite & ~axis.is_between(-limit, limit)).fill_null(False),
            IssueCode.OUT_OF_RANGE,
            f"{description} coordinate is outside the permitted range",
            field,
        ),
    )


def result(value: pl.Expr, present: pl.Expr, rules: tuple[IssueRule, ...]) -> ExpressionResult:
    valid = present & ~pl.any_horizontal(rule.invalid for rule in rules)
    return ExpressionResult(pl.when(valid).then(value), rules)


def validate(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    point = Point(inputs[LONGITUDE], inputs[LATITUDE])
    present = pl.all_horizontal(expr.is_not_null() for expr in inputs.values())
    value = pl.struct(
        point.longitude.alias(LONGITUDE),
        point.latitude.alias(LATITUDE),
    )
    return result(value, present, point.issues(present))


def geojson(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    point = Point(inputs[LONGITUDE], inputs[LATITUDE])
    present = pl.all_horizontal(expr.is_not_null() for expr in inputs.values())
    value = pl.struct(
        pl.lit("Point").alias("type"),
        pl.concat_list(point.longitude, point.latitude).alias("coordinates"),
    ).struct.json_encode()
    return result(value, present, point.issues(present))


def longitude_delta(start: pl.Expr, end: pl.Expr) -> pl.Expr:
    delta = (end - start).abs()
    # Avoid adding 180 degrees to small separations before wrapping.
    return pl.when(delta > MAX_LONGITUDE).then(360.0 - delta).otherwise(delta)


def cos_latitude(latitude: pl.Expr) -> pl.Expr:
    # All longitudes denote the same point at a pole.
    return (
        pl.when(latitude.abs() == MAX_LATITUDE)
        .then(0.0)
        .otherwise((latitude * RAD_PER_DEGREE).cos())
    )


def haversine(degrees: pl.Expr) -> pl.Expr:
    return (degrees * (RAD_PER_DEGREE / 2)).sin().pow(2)


def distance(inputs: Mapping[str, pl.Expr], params: NoParams) -> ExpressionResult:
    start = Point(inputs["from_lon"], inputs["from_lat"])
    end = Point(inputs["to_lon"], inputs["to_lat"])
    dlon = longitude_delta(start.longitude, end.longitude)
    cos_product = cos_latitude(start.latitude) * cos_latitude(end.latitude)
    a = haversine(end.latitude - start.latitude) + cos_product * haversine(dlon)
    # Compute the complementary haversine directly to retain precision near antipodes.
    b = haversine(end.latitude + start.latitude) + cos_product * haversine(MAX_LONGITUDE - dlon)
    angle = 2 * pl.arctan2(a.sqrt(), b.sqrt())
    present = pl.all_horizontal(expr.is_not_null() for expr in inputs.values())
    return result(
        angle * MEAN_RADIUS_METRES, present, (*start.issues(present), *end.issues(present))
    )


class Crs(StrEnum):
    WGS84 = "EPSG:4326"
    WEB_MERCATOR = "EPSG:3857"


class Axes(StrEnum):
    LON_LAT = "longitude_latitude"
    LAT_LON = "latitude_longitude"
    EAST_NORTH = "easting_northing"
    NORTH_EAST = "northing_easting"


class Unit(StrEnum):
    DEGREE = "degree"
    METRE = "metre"


class CoordinateSystem(Params):
    crs: Annotated[Crs, Field(strict=False)]
    axis_order: Annotated[Axes, Field(strict=False)]
    unit: Annotated[Unit, Field(strict=False)]

    @model_validator(mode="after")
    def check_axes_and_unit(self) -> Self:
        if self.crs is Crs.WGS84:
            if self.axis_order not in (Axes.LON_LAT, Axes.LAT_LON) or self.unit is not Unit.DEGREE:
                raise ValueError("EPSG:4326 requires geographic axes and degree units")
        elif (
            self.axis_order not in (Axes.EAST_NORTH, Axes.NORTH_EAST) or self.unit is not Unit.METRE
        ):
            raise ValueError("EPSG:3857 requires projected axes and metre units")
        return self

    def reverse_axes(self) -> bool:
        return self.axis_order in (Axes.LAT_LON, Axes.NORTH_EAST)


class TransformParams(Params):
    source: CoordinateSystem
    target: CoordinateSystem

    @model_validator(mode="after")
    def check_pair(self) -> Self:
        if self.source.crs is self.target.crs:
            raise ValueError("Configure a transformation between EPSG:4326 and EPSG:3857")
        return self


def transform(inputs: Mapping[str, pl.Expr], params: TransformParams) -> ExpressionResult:
    first, second = inputs[X], inputs[Y]
    east, north = (second, first) if params.source.reverse_axes() else (first, second)
    present = first.is_not_null() & second.is_not_null()
    if params.source.crs is Crs.WGS84:
        description = "WGS 84 to Web Mercator"
        rules = (
            *check_axis(east, present, MAX_LONGITUDE, description),
            *check_axis(north, present, MERCATOR_LATITUDE_LIMIT, description),
        )
        # Keep projected boundary coordinates inside the inverse domain across libm variants.
        easting = ((east * RAD_PER_DEGREE) * MERCATOR_RADIUS).clip(
            -MERCATOR_EASTING_LIMIT, MERCATOR_EASTING_LIMIT
        )
        northing = ((north * RAD_PER_DEGREE).tan().arcsinh() * MERCATOR_RADIUS).clip(
            -MERCATOR_NORTHING_LIMIT, MERCATOR_NORTHING_LIMIT
        )
    else:
        description = "Web Mercator"
        rules = (
            *check_axis(east, present, MERCATOR_EASTING_LIMIT, description),
            *check_axis(north, present, MERCATOR_NORTHING_LIMIT, description),
        )
        easting = ((east / MERCATOR_RADIUS) / RAD_PER_DEGREE).clip(-MAX_LONGITUDE, MAX_LONGITUDE)
        northing = ((north / MERCATOR_RADIUS).sinh().arctan() / RAD_PER_DEGREE).clip(
            -MERCATOR_LATITUDE_LIMIT, MERCATOR_LATITUDE_LIMIT
        )
    x, y = (northing, easting) if params.target.reverse_axes() else (easting, northing)
    return result(pl.struct(x.alias(X), y.alias(Y)), present, rules)


COORDINATES_VALIDATE = ExpressionPlugin(
    manifest("geo.coordinates.validate", NoParams, POINT_ROLES, pl.Float64()), validate
)
DISTANCE_HAVERSINE = ExpressionPlugin(
    manifest("geo.distance.haversine", NoParams, DISTANCE_ROLES, pl.Float64()), distance
)
GEOJSON_POINT = ExpressionPlugin(
    manifest("geo.geojson.point", NoParams, POINT_ROLES, pl.Float64()), geojson
)
COORDINATES_TRANSFORM = ExpressionPlugin(
    manifest("geo.coordinates.transform", TransformParams, (X, Y), pl.Float64()), transform
)

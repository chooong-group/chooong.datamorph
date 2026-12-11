"""WGS 84 positions and spherical great-circle distances."""

import math
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Final

import polars as pl
from chooong.datamorph_specialized.common import NoParams, manifest

from chooong.datamorph.plugins import ExpressionPlugin, ExpressionResult, IssueRule

_LONGITUDE: Final = "longitude"
_LATITUDE: Final = "latitude"
_POINT_ROLES: Final = (_LONGITUDE, _LATITUDE)
_DISTANCE_ROLES: Final = ("from_lon", "from_lat", "to_lon", "to_lat")
_MAX_LONGITUDE: Final = 180.0
_MAX_LATITUDE: Final = 90.0
_MEAN_RADIUS_METRES: Final = 6_371_008.8
_RAD_PER_DEGREE: Final = math.pi / 180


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


def _check_axis(axis: pl.Expr, present: pl.Expr, limit: float) -> tuple[IssueRule, IssueRule]:
    finite = axis.is_finite().fill_null(False)
    field = axis.meta.output_name()
    return (
        IssueRule(
            present & ~finite,
            _IssueCode.INVALID,
            "WGS 84 coordinate must be finite",
            field,
        ),
        IssueRule(
            (present & finite & ~axis.is_between(-limit, limit)).fill_null(False),
            _IssueCode.OUT_OF_RANGE,
            "WGS 84 coordinate is outside the permitted range",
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


COORDINATES_VALIDATE = ExpressionPlugin(
    manifest("geo.coordinates.validate", NoParams, _POINT_ROLES, pl.Float64()), _validate
)
DISTANCE_HAVERSINE = ExpressionPlugin(
    manifest("geo.distance.haversine", NoParams, _DISTANCE_ROLES, pl.Float64()), _distance
)
GEOJSON_POINT = ExpressionPlugin(
    manifest("geo.geojson.point", NoParams, _POINT_ROLES, pl.Float64()), _geojson
)

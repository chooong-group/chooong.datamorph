use std::f64::consts::PI;

use polars_arrow::array::MutablePrimitiveArray;
use polars_arrow::bitmap::MutableBitmap;
use serde::{Deserialize, Serialize};

use super::*;

const LONGITUDE: &str = "longitude";
const LATITUDE: &str = "latitude";
const X: &str = "x";
const Y: &str = "y";
const POINT: Roles = &[
    (LONGITUDE, Some(ArrowDataType::Float64)),
    (LATITUDE, Some(ArrowDataType::Float64)),
];
const RAD: f64 = PI / 180.0;
const MERCATOR_RADIUS: f64 = 6_378_137.0;
const MAX_EASTING: f64 = PI * MERCATOR_RADIUS;
const MAX_MERCATOR_LAT: f64 = 85.06;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NoParams {}

#[derive(Clone, Copy)]
struct Axis {
    limit: f64,
    nonfinite: &'static str,
    range: &'static str,
}

impl Axis {
    const fn wgs(limit: f64) -> Self {
        Self {
            limit,
            nonfinite: "WGS 84 coordinate must be finite",
            range: "WGS 84 coordinate is outside the permitted range",
        }
    }

    const fn forward(limit: f64) -> Self {
        Self {
            limit,
            nonfinite: "WGS 84 to Web Mercator coordinate must be finite",
            range: "WGS 84 to Web Mercator coordinate is outside the permitted range",
        }
    }

    const fn inverse(limit: f64) -> Self {
        Self {
            limit,
            nonfinite: "Web Mercator coordinate must be finite",
            range: "Web Mercator coordinate is outside the permitted range",
        }
    }
}

fn evaluate<const N: usize>(
    inputs: &[Input<'_>],
    order: [usize; N],
    axes: [Axis; N],
    mut emit: impl FnMut(Option<[f64; N]>) -> Result<(), NativePluginError>,
) -> Result<Vec<NativeIssue>, NativePluginError> {
    let columns = order.map(|index| inputs[index].array::<PrimitiveArray<f64>>());
    let columns = columns.into_iter().collect::<Result<Vec<_>, _>>()?;
    let len = columns[0].len();
    let mut masks = axes.map(|_| {
        (
            MutableBooleanArray::with_capacity(len),
            MutableBooleanArray::with_capacity(len),
        )
    });
    for row in 0..len {
        let valid = columns.iter().all(|column| !column.is_null(row));
        let values = std::array::from_fn(|index| columns[index].value(row));
        let mut accepted = valid;
        for ((value, (nonfinite, range)), axis) in values.iter().zip(&mut masks).zip(axes) {
            let invalid_number = valid && !value.is_finite();
            let out_of_range = valid && !invalid_number && value.abs() > axis.limit;
            nonfinite.push_value(invalid_number);
            range.push_value(out_of_range);
            accepted &= !(invalid_number || out_of_range);
        }
        emit(accepted.then_some(values))?;
    }
    Ok(order
        .into_iter()
        .zip(axes)
        .zip(masks)
        .flat_map(|((index, axis), (nonfinite, range))| {
            [
                inputs[index].issue(nonfinite.into(), ("GEO_COORDINATE_INVALID", axis.nonfinite)),
                inputs[index].issue(range.into(), ("GEO_COORDINATE_OUT_OF_RANGE", axis.range)),
            ]
        })
        .collect())
}

fn point(
    inputs: &[Input<'_>],
    order: [usize; 2],
    axes: [Axis; 2],
    names: [&str; 2],
    transform: impl Fn([f64; 2]) -> [f64; 2],
) -> Result<NativeResult, NativePluginError> {
    let len = inputs[0].values.len();
    let dtype = ArrowDataType::Struct(
        names
            .map(|name| Field::new(name.into(), ArrowDataType::Float64, true))
            .into(),
    );
    let mut x = MutablePrimitiveArray::<f64>::with_capacity(len);
    let mut y = MutablePrimitiveArray::<f64>::with_capacity(len);
    let mut validity = MutableBitmap::with_capacity(len);
    let issues = evaluate(inputs, order, axes, |value| {
        let mapped = value.map(&transform);
        validity.push(mapped.is_some());
        x.push(mapped.map(|[x, _]| x));
        y.push(mapped.map(|[_, y]| y));
        Ok(())
    })?;
    Ok(NativeResult {
        value: Box::new(StructArray::new(
            dtype,
            len,
            vec![
                Box::new(PrimitiveArray::from(x)),
                Box::new(PrimitiveArray::from(y)),
            ],
            Some(validity.into()),
        )),
        issues,
    })
}

#[derive(Serialize)]
struct GeoJsonPoint {
    #[serde(rename = "type")]
    kind: &'static str,
    coordinates: [f64; 2],
}

fn geojson(inputs: &[Input<'_>]) -> Result<NativeResult, NativePluginError> {
    let mut output = MutableBinaryViewArray::<str>::with_capacity(inputs[0].values.len());
    let issues = evaluate(
        inputs,
        [0, 1],
        [Axis::wgs(180.0), Axis::wgs(90.0)],
        |value| {
            let json = value
                .map(|coordinates| {
                    serde_json::to_string(&GeoJsonPoint {
                        kind: "Point",
                        coordinates,
                    })
                })
                .transpose()
                .map_err(execution)?;
            output.push(json);
            Ok(())
        },
    )?;
    Ok(NativeResult {
        value: Box::new(Utf8ViewArray::from(output)),
        issues,
    })
}

fn distance(inputs: &[Input<'_>]) -> Result<NativeResult, NativePluginError> {
    fn haversine(degrees: f64) -> f64 {
        (degrees * (RAD / 2.0)).sin().powi(2)
    }
    fn cos_lat(latitude: f64) -> f64 {
        if latitude.abs() == 90.0 {
            0.0
        } else {
            (latitude * RAD).cos()
        }
    }
    let mut output = MutablePrimitiveArray::<f64>::with_capacity(inputs[0].values.len());
    let axes = [
        Axis::wgs(180.0),
        Axis::wgs(90.0),
        Axis::wgs(180.0),
        Axis::wgs(90.0),
    ];
    let issues = evaluate(inputs, [0, 1, 2, 3], axes, |value| {
        output.push(value.map(|[start_lon, start_lat, end_lon, end_lat]| {
            let delta = (end_lon - start_lon).abs();
            let delta = if delta > 180.0 { 360.0 - delta } else { delta };
            let cosine = cos_lat(start_lat) * cos_lat(end_lat);
            let a = haversine(end_lat - start_lat) + cosine * haversine(delta);
            let b = haversine(end_lat + start_lat) + cosine * haversine(180.0 - delta);
            2.0 * a.sqrt().atan2(b.sqrt()) * 6_371_008.8
        }));
        Ok(())
    })?;
    Ok(NativeResult {
        value: Box::new(PrimitiveArray::from(output)),
        issues,
    })
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
enum Crs {
    #[serde(rename = "EPSG:4326")]
    Wgs84,
    #[serde(rename = "EPSG:3857")]
    WebMercator,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Axes {
    LongitudeLatitude,
    LatitudeLongitude,
    EastingNorthing,
    NorthingEasting,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Unit {
    Degree,
    Metre,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CoordinateSystem {
    crs: Crs,
    axis_order: Axes,
    unit: Unit,
}

impl CoordinateSystem {
    fn order(&self) -> Result<[usize; 2], NativePluginError> {
        match (self.crs, self.axis_order, &self.unit) {
            (Crs::Wgs84, Axes::LongitudeLatitude, Unit::Degree)
            | (Crs::WebMercator, Axes::EastingNorthing, Unit::Metre) => Ok([0, 1]),
            (Crs::Wgs84, Axes::LatitudeLongitude, Unit::Degree)
            | (Crs::WebMercator, Axes::NorthingEasting, Unit::Metre) => Ok([1, 0]),
            _ => Err(NativePluginError::InvalidParameters),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TransformParams {
    source: CoordinateSystem,
    target: CoordinateSystem,
}

pub(super) fn register(registry: &mut PluginRegistry<&'static str, Plugin>) {
    super::register(
        registry,
        "geo.coordinates.validate",
        POINT,
        super::IssueMode::Declared,
        |_: NoParams| {
            Ok(|inputs: &[Input<'_>]| {
                point(
                    inputs,
                    [0, 1],
                    [Axis::wgs(180.0), Axis::wgs(90.0)],
                    [LONGITUDE, LATITUDE],
                    |point| point,
                )
            })
        },
    );
    super::register(
        registry,
        "geo.geojson.point",
        POINT,
        super::IssueMode::Declared,
        |_: NoParams| Ok(geojson),
    );
    super::register(
        registry,
        "geo.distance.haversine",
        &[
            ("from_lon", Some(ArrowDataType::Float64)),
            ("from_lat", Some(ArrowDataType::Float64)),
            ("to_lon", Some(ArrowDataType::Float64)),
            ("to_lat", Some(ArrowDataType::Float64)),
        ],
        super::IssueMode::Declared,
        |_: NoParams| Ok(distance),
    );
    super::register(
        registry,
        "geo.coordinates.transform",
        &[
            (X, Some(ArrowDataType::Float64)),
            (Y, Some(ArrowDataType::Float64)),
        ],
        super::IssueMode::Declared,
        |params: TransformParams| {
            if params.source.crs == params.target.crs {
                return Err(invalid_parameter(
                    Some("target"),
                    "Configure a transformation between EPSG:4326 and EPSG:3857",
                ));
            }
            let source = params.source.order()?;
            let target = params.target.order()?;
            let max_northing = (MAX_MERCATOR_LAT * RAD).tan().asinh() * MERCATOR_RADIUS;
            let forward = params.source.crs == Crs::Wgs84;
            let axes = if forward {
                [Axis::forward(180.0), Axis::forward(MAX_MERCATOR_LAT)]
            } else {
                [Axis::inverse(MAX_EASTING), Axis::inverse(max_northing)]
            };
            Ok(move |inputs: &[Input<'_>]| {
                point(inputs, source, axes, [X, Y], |[east, north]| {
                    let mapped = if forward {
                        [
                            (east * RAD * MERCATOR_RADIUS).clamp(-MAX_EASTING, MAX_EASTING),
                            ((north * RAD).tan().asinh() * MERCATOR_RADIUS)
                                .clamp(-max_northing, max_northing),
                        ]
                    } else {
                        [
                            (east / MERCATOR_RADIUS / RAD).clamp(-180.0, 180.0),
                            ((north / MERCATOR_RADIUS).sinh().atan() / RAD)
                                .clamp(-MAX_MERCATOR_LAT, MAX_MERCATOR_LAT),
                        ]
                    };
                    target.map(|index| mapped[index])
                })
            })
        },
    );
}

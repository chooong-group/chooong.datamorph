//! Float64 conversions with the reference plugin's units and affine scales.

use serde::Deserialize;

pub(crate) const CONVERT_ID: &str = "units.convert";
pub(crate) const NON_FINITE: (&str, &str) = (
    "UNIT_NON_FINITE",
    "Input and converted measurement must be finite",
);
pub(crate) const DIMENSION_MISMATCH: &str =
    "params.from_unit and params.to_unit require the same dimension";

#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Unit {
    Mm,
    Cm,
    M,
    Km,
    In,
    Ft,
    Yd,
    Mi,
    Mg,
    G,
    Kg,
    T,
    Oz,
    Lb,
    #[serde(rename = "mL")]
    Ml,
    #[serde(rename = "L")]
    L,
    M3,
    GalUs,
    #[serde(rename = "degC")]
    Celsius,
    #[serde(rename = "degF")]
    Fahrenheit,
    #[serde(rename = "K")]
    Kelvin,
}

#[derive(PartialEq, Eq)]
enum Dimension {
    Length,
    Mass,
    Volume,
    Temperature,
}

impl Unit {
    fn definition(self) -> (Dimension, f64, f64) {
        use Dimension::{Length, Mass, Temperature, Volume};
        match self {
            Self::Mm => (Length, 0.001, 0.0),
            Self::Cm => (Length, 0.01, 0.0),
            Self::M => (Length, 1.0, 0.0),
            Self::Km => (Length, 1000.0, 0.0),
            Self::In => (Length, 0.0254, 0.0),
            Self::Ft => (Length, 0.3048, 0.0),
            Self::Yd => (Length, 0.9144, 0.0),
            Self::Mi => (Length, 1609.344, 0.0),
            Self::Mg => (Mass, 0.000_001, 0.0),
            Self::G => (Mass, 0.001, 0.0),
            Self::Kg => (Mass, 1.0, 0.0),
            Self::T => (Mass, 1000.0, 0.0),
            Self::Oz => (Mass, 0.028_349_523_125, 0.0),
            Self::Lb => (Mass, 0.453_592_37, 0.0),
            Self::Ml => (Volume, 0.001, 0.0),
            Self::L => (Volume, 1.0, 0.0),
            Self::M3 => (Volume, 1000.0, 0.0),
            Self::GalUs => (Volume, 3.785_411_784, 0.0),
            Self::Celsius => (Temperature, 1.0, 0.0),
            Self::Fahrenheit => (Temperature, 5.0 / 9.0, 32.0),
            Self::Kelvin => (Temperature, 1.0, 273.15),
        }
    }
}

pub(crate) enum Conversion {
    Identity,
    Affine { start: f64, factor: f64, end: f64 },
}

impl Conversion {
    pub(crate) fn new(from: Unit, to: Unit) -> Result<Self, &'static str> {
        if from == to {
            return Ok(Self::Identity);
        }
        let (from_dimension, scale, start) = from.definition();
        let (to_dimension, denominator, end) = to.definition();
        if from_dimension != to_dimension {
            return Err(DIMENSION_MISMATCH);
        }
        Ok(Self::Affine {
            start,
            factor: scale / denominator,
            end,
        })
    }

    pub(crate) fn apply(&self, value: f64) -> Option<f64> {
        let result = match *self {
            Self::Identity => value,
            Self::Affine { start, factor, end } => (value - start) * factor + end,
        };
        (value.is_finite() && result.is_finite()).then_some(result)
    }
}

//! Inclusive, typed numeric range validation on Arrow batches.

use std::fmt;

use polars_arrow::array::{BooleanArray, PrimitiveArray};
use polars_arrow::datatypes::ArrowDataType;
use polars_arrow::types::NativeType;

use crate::dtypes::MAX_DECIMAL_PRECISION;
use crate::numeric_text::{FixedPoint, InvalidFixedPoint};

pub const VALIDATE_RANGE_ID: &str = "core.validate.range";
pub const VALUE_OUT_OF_RANGE: &str = "VALUE_OUT_OF_RANGE";
pub const VALUE_OUT_OF_RANGE_MESSAGE: &str = "Value is outside the inclusive range";
pub const MISSING_RANGE_BOUNDS_MESSAGE: &str = "specify at least one of minimum and maximum";
pub const REVERSED_RANGE_BOUNDS_MESSAGE: &str = "minimum must be less than or equal to maximum";

#[derive(Debug, PartialEq, Eq)]
pub enum RangeError {
    MissingBounds,
    ReversedBounds,
    NonFiniteBound,
    InvalidDecimalType,
    InvalidDecimalBound,
    SchemaChanged,
}

impl fmt::Display for RangeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::MissingBounds => MISSING_RANGE_BOUNDS_MESSAGE,
            Self::ReversedBounds => REVERSED_RANGE_BOUNDS_MESSAGE,
            Self::NonFiniteBound => "expected a finite number",
            Self::InvalidDecimalType => "invalid Decimal precision or scale",
            Self::InvalidDecimalBound => return InvalidFixedPoint.fmt(formatter),
            Self::SchemaChanged => "range input dtype changed after binding",
        })
    }
}

impl std::error::Error for RangeError {}

pub trait NumericRangeValue: NativeType + PartialOrd {
    const DTYPE: ArrowDataType;

    fn is_finite_bound(self) -> bool;
}

macro_rules! integer_range_values {
    ($($type:ty => $dtype:ident),+ $(,)?) => {$(
        impl NumericRangeValue for $type {
            const DTYPE: ArrowDataType = ArrowDataType::$dtype;

            fn is_finite_bound(self) -> bool {
                true
            }
        }
    )+};
}

integer_range_values!(
    i8 => Int8, i16 => Int16, i32 => Int32, i64 => Int64, i128 => Int128,
    u8 => UInt8, u16 => UInt16, u32 => UInt32, u64 => UInt64, u128 => UInt128,
);

impl NumericRangeValue for f32 {
    const DTYPE: ArrowDataType = ArrowDataType::Float32;

    fn is_finite_bound(self) -> bool {
        self.is_finite()
    }
}

impl NumericRangeValue for f64 {
    const DTYPE: ArrowDataType = ArrowDataType::Float64;

    fn is_finite_bound(self) -> bool {
        self.is_finite()
    }
}

pub struct NumericRange<T> {
    minimum: Option<T>,
    maximum: Option<T>,
    dtype: ArrowDataType,
}

impl<T: NumericRangeValue> NumericRange<T> {
    /// Bounds must already have the exact physical type of the input.
    pub fn new(minimum: Option<T>, maximum: Option<T>) -> Result<Self, RangeError> {
        Self::bind(minimum, maximum, T::DTYPE)
    }

    fn bind(
        minimum: Option<T>,
        maximum: Option<T>,
        dtype: ArrowDataType,
    ) -> Result<Self, RangeError> {
        if minimum.is_none() && maximum.is_none() {
            return Err(RangeError::MissingBounds);
        }
        if minimum
            .into_iter()
            .chain(maximum)
            .any(|value| !value.is_finite_bound())
        {
            return Err(RangeError::NonFiniteBound);
        }
        if let (Some(minimum), Some(maximum)) = (minimum, maximum)
            && minimum > maximum
        {
            return Err(RangeError::ReversedBounds);
        }
        Ok(Self {
            minimum,
            maximum,
            dtype,
        })
    }

    /// Return a non-null mask. Null passes and NaN fails on either bound.
    pub fn out_of_range(&self, source: &PrimitiveArray<T>) -> Result<BooleanArray, RangeError> {
        if source.dtype() != &self.dtype {
            return Err(RangeError::SchemaChanged);
        }
        Ok(BooleanArray::from_trusted_len_values_iter(
            source.iter().map(|value| {
                value.is_some_and(|value| {
                    self.minimum.as_ref().is_some_and(|minimum| {
                        value.partial_cmp(minimum).is_none_or(|order| order.is_lt())
                    }) || self.maximum.as_ref().is_some_and(|maximum| {
                        value.partial_cmp(maximum).is_none_or(|order| order.is_gt())
                    })
                })
            }),
        ))
    }
}

impl NumericRange<i128> {
    /// Bind exact decimal literals as coefficients at the declared Arrow scale.
    pub fn decimal(
        minimum: Option<&str>,
        maximum: Option<&str>,
        precision: u8,
        scale: u8,
    ) -> Result<Self, RangeError> {
        if !(1..=MAX_DECIMAL_PRECISION).contains(&precision) || scale > precision {
            return Err(RangeError::InvalidDecimalType);
        }
        let parse = |text| {
            FixedPoint::parse(text, precision.into(), scale.into(), true)
                .ok()
                .and_then(|value| value.coefficient(scale.into()))
                .ok_or(RangeError::InvalidDecimalBound)
        };
        Self::bind(
            minimum.map(parse).transpose()?,
            maximum.map(parse).transpose()?,
            ArrowDataType::Decimal(precision.into(), scale.into()),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_exact_unsigned_and_decimal_bounds_without_rounding() {
        let wide = NumericRange::new(Some(u128::MAX), None).unwrap();
        let values = PrimitiveArray::from([Some(u128::MAX - 1), Some(u128::MAX), None]);
        assert_eq!(
            wide.out_of_range(&values).unwrap(),
            BooleanArray::from_slice([true, false, false])
        );

        let bound = "9999999999999999999999999999999999.1234";
        let range = NumericRange::decimal(Some(bound), Some(bound), 38, 4).unwrap();
        let coefficient = 99999999999999999999999999999999991234_i128;
        let values = PrimitiveArray::from([
            Some(coefficient - 1),
            Some(coefficient),
            Some(coefficient + 1),
            None,
        ]);
        assert_eq!(
            range
                .out_of_range(&values.clone().to(ArrowDataType::Decimal(38, 4)))
                .unwrap(),
            BooleanArray::from_slice([true, false, true, false])
        );
        assert_eq!(
            range.out_of_range(&values.to(ArrowDataType::Decimal(38, 3))),
            Err(RangeError::SchemaChanged)
        );
        assert!(matches!(
            NumericRange::decimal(Some("0.001"), None, 3, 2),
            Err(RangeError::InvalidDecimalBound)
        ));
    }

    #[test]
    fn one_sided_float_bounds_distinguish_infinity_nan_and_null() {
        let values = PrimitiveArray::from([
            Some(f32::NAN),
            Some(f32::INFINITY),
            Some(f32::NEG_INFINITY),
            Some(0.125),
            None,
        ]);
        let minimum = NumericRange::new(Some(0.125_f32), None).unwrap();
        let maximum = NumericRange::new(None, Some(0.125_f32)).unwrap();
        assert_eq!(
            minimum.out_of_range(&values).unwrap(),
            BooleanArray::from_slice([true, false, true, false, false])
        );
        assert_eq!(
            maximum.out_of_range(&values).unwrap(),
            BooleanArray::from_slice([true, true, false, false, false])
        );
        assert!(matches!(
            NumericRange::new(Some(f32::INFINITY), None),
            Err(RangeError::NonFiniteBound)
        ));
        assert!(matches!(
            NumericRange::<i8>::new(None, None),
            Err(RangeError::MissingBounds)
        ));
        assert!(matches!(
            NumericRange::new(Some(2_i8), Some(1)),
            Err(RangeError::ReversedBounds)
        ));
    }
}

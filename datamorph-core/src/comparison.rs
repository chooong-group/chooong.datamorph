//! Cross-field validation on equally typed Arrow arrays.

use std::cmp::Ordering;
use std::fmt;

use polars_arrow::array::{Array, BooleanArray, PrimitiveArray, Utf8Array, Utf8ViewArray};
use polars_arrow::datatypes::ArrowDataType;
use polars_arrow::trusted_len::TrustedLen;
use serde::Deserialize;

pub const VALIDATE_COMPARE_ID: &str = "core.validate.compare";
pub const COMPARISON_FAILED: &str = "COMPARISON_FAILED";
pub const COMPARISON_FAILED_MESSAGE: &str = "Values fail the configured comparison";
pub const COMPARISON_DTYPE_MISMATCH: &str = "value and other must have the same dtype";
pub const COMPARISON_UNSUPPORTED_DTYPE: &str =
    "comparison requires numeric, temporal, String or Boolean inputs";

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Comparison {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ComparisonError {
    DtypeMismatch,
    UnsupportedDtype,
    LengthMismatch,
    InvalidArray,
}

impl fmt::Display for ComparisonError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::DtypeMismatch => COMPARISON_DTYPE_MISMATCH,
            Self::UnsupportedDtype => COMPARISON_UNSUPPORTED_DTYPE,
            Self::LengthMismatch => "comparison arrays must have the same length",
            Self::InvalidArray => "comparison array does not match its declared dtype",
        })
    }
}

impl std::error::Error for ComparisonError {}

// Keep the schema check and the row kernel on the same set of logical types.
macro_rules! comparison_types {
    ($dtype:expr, $operation:ident, $unsupported:expr) => {{
        use ArrowDataType::*;
        match $dtype {
            Boolean => $operation!(BooleanArray),
            Int8 => $operation!(PrimitiveArray<i8>),
            Int16 => $operation!(PrimitiveArray<i16>),
            Int32 | Date32 | Time32(_) => $operation!(PrimitiveArray<i32>),
            Int64 | Date64 | Timestamp(_, _) | Time64(_) | Duration(_) => {
                $operation!(PrimitiveArray<i64>)
            }
            Int128 | Decimal(_, _) => $operation!(PrimitiveArray<i128>),
            UInt8 => $operation!(PrimitiveArray<u8>),
            UInt16 => $operation!(PrimitiveArray<u16>),
            UInt32 => $operation!(PrimitiveArray<u32>),
            UInt64 => $operation!(PrimitiveArray<u64>),
            UInt128 => $operation!(PrimitiveArray<u128>),
            Float32 => $operation!(PrimitiveArray<f32>),
            Float64 => $operation!(PrimitiveArray<f64>),
            Utf8 => $operation!(Utf8Array<i32>),
            LargeUtf8 => $operation!(Utf8Array<i64>),
            Utf8View => $operation!(Utf8ViewArray),
            _ => $unsupported,
        }
    }};
}

pub(crate) fn validate_dtypes(
    left: &ArrowDataType,
    right: &ArrowDataType,
) -> Result<(), ComparisonError> {
    if left != right {
        return Err(ComparisonError::DtypeMismatch);
    }
    macro_rules! supported {
        ($array:ty) => {
            Ok(())
        };
    }
    comparison_types!(left, supported, Err(ComparisonError::UnsupportedDtype))
}

impl Comparison {
    /// Return the non-null failure mask. A missing operand skips the check.
    pub fn failure_mask(
        self,
        left: &dyn Array,
        right: &dyn Array,
    ) -> Result<BooleanArray, ComparisonError> {
        if left.dtype() != right.dtype() {
            return Err(ComparisonError::DtypeMismatch);
        }
        if left.len() != right.len() {
            return Err(ComparisonError::LengthMismatch);
        }

        macro_rules! compare_as {
            ($array:ty) => {{
                let left = left.as_any().downcast_ref::<$array>();
                let right = right.as_any().downcast_ref::<$array>();
                match (left, right) {
                    (Some(left), Some(right)) => Ok(self.compare_pairs(left.iter(), right.iter())),
                    _ => Err(ComparisonError::InvalidArray),
                }
            }};
        }

        comparison_types!(
            left.dtype(),
            compare_as,
            Err(ComparisonError::UnsupportedDtype)
        )
    }

    fn compare_pairs<T: PartialOrd>(
        self,
        left: impl TrustedLen<Item = Option<T>>,
        right: impl TrustedLen<Item = Option<T>>,
    ) -> BooleanArray {
        BooleanArray::from_trusted_len_values_iter(left.zip(right).map(|(left, right)| {
            left.zip(right).is_some_and(|(left, right)| {
                // NaN is unordered and fails every configured comparison, including ne.
                left.partial_cmp(&right).is_none_or(|order| !match self {
                    Self::Eq => order == Ordering::Equal,
                    Self::Ne => order != Ordering::Equal,
                    Self::Lt => order.is_lt(),
                    Self::Le => order.is_le(),
                    Self::Gt => order.is_gt(),
                    Self::Ge => order.is_ge(),
                })
            })
        }))
    }
}

#[cfg(test)]
mod tests {
    use polars_arrow::array::NullArray;
    use polars_arrow::datatypes::TimeUnit;

    use super::*;

    #[test]
    fn operators_distinguish_order_equality_nan_and_missing_operands() {
        let left = PrimitiveArray::from([
            Some(f64::NEG_INFINITY),
            Some(-0.0),
            Some(f64::INFINITY),
            Some(f64::NAN),
            Some(0.0),
            None,
            Some(f64::NAN),
        ]);
        let right = PrimitiveArray::from([
            Some(0.0),
            Some(0.0),
            Some(0.0),
            Some(f64::NAN),
            Some(f64::NAN),
            Some(f64::NAN),
            None,
        ]);
        for (operator, expected) in [
            ("eq", [true, false, true]),
            ("ne", [false, true, false]),
            ("lt", [false, true, true]),
            ("le", [false, false, true]),
            ("gt", [true, true, false]),
            ("ge", [true, false, false]),
        ] {
            let operator: Comparison =
                serde_json::from_value(serde_json::Value::String(operator.into())).unwrap();
            let [less, equal, greater] = expected;
            assert_eq!(
                operator.failure_mask(&left, &right).unwrap(),
                BooleanArray::from_slice([less, equal, greater, true, true, false, false]),
            );
        }
    }

    #[test]
    fn compares_exact_values_and_checks_logical_schema_before_reading_rows() {
        let wide = PrimitiveArray::from_slice([u128::MAX, u128::MAX - 1]);
        let limit = PrimitiveArray::from_slice([u128::MAX; 2]);
        assert_eq!(
            Comparison::Lt.failure_mask(&wide, &limit).unwrap(),
            BooleanArray::from_slice([true, false]),
        );
        let amount = PrimitiveArray::from_slice([i128::pow(10, 37), i128::pow(10, 37) + 1])
            .to(ArrowDataType::Decimal(38, 4));
        let same_scale =
            PrimitiveArray::from_slice([i128::pow(10, 37); 2]).to(ArrowDataType::Decimal(38, 4));
        assert_eq!(
            Comparison::Eq.failure_mask(&amount, &same_scale).unwrap(),
            BooleanArray::from_slice([false, true]),
        );
        assert_eq!(
            Comparison::Eq.failure_mask(&amount, &same_scale.to(ArrowDataType::Decimal(38, 3))),
            Err(ComparisonError::DtypeMismatch),
        );

        let utc = ArrowDataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
        let earlier = PrimitiveArray::from_slice([-1_i64]).to(utc.clone());
        let later = PrimitiveArray::from_slice([0_i64]).to(utc);
        assert_eq!(
            Comparison::Lt.failure_mask(&earlier, &later).unwrap(),
            BooleanArray::from_slice([false]),
        );
        let other_zone =
            ArrowDataType::Timestamp(TimeUnit::Nanosecond, Some("Europe/Berlin".into()));
        assert_eq!(
            Comparison::Lt.failure_mask(&earlier, &later.to(other_zone)),
            Err(ComparisonError::DtypeMismatch),
        );
        assert_eq!(
            Comparison::Eq.failure_mask(&wide, &PrimitiveArray::from_slice([u128::MAX])),
            Err(ComparisonError::LengthMismatch),
        );
        let null = NullArray::new(ArrowDataType::Null, 0);
        assert_eq!(
            Comparison::Eq.failure_mask(&null, &null),
            Err(ComparisonError::UnsupportedDtype),
        );
    }

    #[test]
    fn orders_strings_and_booleans_without_normalizing_values() {
        let left = Utf8ViewArray::from_slice([Some(""), Some("é"), None]);
        let right = Utf8ViewArray::from_slice([Some("a"), Some("e\u{301}"), Some("")]);
        assert_eq!(
            Comparison::Lt.failure_mask(&left, &right).unwrap(),
            BooleanArray::from_slice([false, true, false]),
        );
        let left = BooleanArray::from_slice([false, true]);
        let right = BooleanArray::from_slice([true, true]);
        assert_eq!(
            Comparison::Ge.failure_mask(&left, &right).unwrap(),
            BooleanArray::from_slice([true, false]),
        );
    }
}

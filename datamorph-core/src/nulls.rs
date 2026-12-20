//! Exact null marker normalization and diagnostics for missing values.

use std::collections::HashSet;
use std::fmt;

use polars_arrow::array::builder::{ShareStrategy, make_builder};
use polars_arrow::array::{Array, BooleanArray, PrimitiveArray, Utf8ViewArray};
use polars_arrow::bitmap::Bitmap;
use polars_arrow::bitmap::utils::SlicesIterator;
use polars_arrow::datatypes::ArrowDataType;

pub const NULL_NORMALIZE_ID: &str = "core.null.normalize";
pub const FILL_NULL_ID: &str = "core.fill_null";
pub const REQUIRED_ID: &str = "core.validate.required";
pub const REQUIRED_VALUE_MISSING: &str = "REQUIRED_VALUE_MISSING";
pub const REQUIRED_VALUE_MISSING_MESSAGE: &str = "Required value is null";

#[derive(Debug, PartialEq, Eq)]
pub struct EmptyNullMarkers;

impl fmt::Display for EmptyNullMarkers {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("expected at least one null marker")
    }
}

impl std::error::Error for EmptyNullMarkers {}

pub struct NullMarkers(HashSet<String>);

impl NullMarkers {
    pub fn new(markers: impl IntoIterator<Item = String>) -> Result<Self, EmptyNullMarkers> {
        let markers: HashSet<_> = markers.into_iter().collect();
        if markers.is_empty() {
            return Err(EmptyNullMarkers);
        }
        Ok(Self(markers))
    }

    /// Share the string buffers and update validity only for exact marker matches.
    pub fn apply(&self, source: &Utf8ViewArray) -> Utf8ViewArray {
        let validity: Bitmap = source
            .iter()
            .map(|value| value.is_some_and(|text| !self.0.contains(text)))
            .collect();
        source
            .clone()
            .with_validity((validity.unset_bits() != 0).then_some(validity))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum FillNullError {
    DtypeMismatch,
    UnsupportedDtype,
    InvalidReplacement,
}

impl fmt::Display for FillNullError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::DtypeMismatch => "replacement must have the same dtype as the source",
            Self::UnsupportedDtype => "replacements for this dtype are unsupported",
            Self::InvalidReplacement => "expected one non-null, finite replacement value",
        })
    }
}

impl std::error::Error for FillNullError {}

/// Fill missing rows with an already bound literal stored as a one-element array.
/// The caller binds the literal to the exact source dtype before calling this kernel.
pub fn fill_null(
    source: &dyn Array,
    replacement: &dyn Array,
) -> Result<Box<dyn Array>, FillNullError> {
    let dtype = source.dtype();
    if dtype != replacement.dtype() {
        return Err(FillNullError::DtypeMismatch);
    }
    if !matches!(
        dtype,
        ArrowDataType::Boolean
            | ArrowDataType::Utf8View
            | ArrowDataType::Int8
            | ArrowDataType::Int16
            | ArrowDataType::Int32
            | ArrowDataType::Int64
            | ArrowDataType::Int128
            | ArrowDataType::UInt8
            | ArrowDataType::UInt16
            | ArrowDataType::UInt32
            | ArrowDataType::UInt64
            | ArrowDataType::UInt128
            | ArrowDataType::Float32
            | ArrowDataType::Float64
            | ArrowDataType::Decimal(_, _)
            | ArrowDataType::Timestamp(_, Some(_))
    ) {
        return Err(FillNullError::UnsupportedDtype);
    }
    if replacement.len() != 1 || replacement.null_count() != 0 {
        return Err(FillNullError::InvalidReplacement);
    }
    let finite = match dtype {
        ArrowDataType::Float32 => replacement
            .as_any()
            .downcast_ref::<PrimitiveArray<f32>>()
            .is_some_and(|array| array.value(0).is_finite()),
        ArrowDataType::Float64 => replacement
            .as_any()
            .downcast_ref::<PrimitiveArray<f64>>()
            .is_some_and(|array| array.value(0).is_finite()),
        _ => true,
    };
    if !finite {
        return Err(FillNullError::InvalidReplacement);
    }
    let Some(validity) = source
        .validity()
        .filter(|validity| validity.unset_bits() != 0)
    else {
        return Ok(source.to_boxed());
    };

    let mut output = make_builder(dtype);
    output.reserve(source.len());
    let mut offset = 0;
    for (start, length) in SlicesIterator::new(validity) {
        if offset < start {
            output.subslice_extend_repeated(
                replacement,
                0,
                1,
                start - offset,
                ShareStrategy::Always,
            );
        }
        output.subslice_extend(source, start, length, ShareStrategy::Always);
        offset = start + length;
    }
    if offset < source.len() {
        output.subslice_extend_repeated(
            replacement,
            0,
            1,
            source.len() - offset,
            ShareStrategy::Always,
        );
    }
    Ok(output.freeze_reset())
}

/// Mark nulls without modifying the source or treating empty values as missing.
pub fn required_mask(source: &dyn Array) -> BooleanArray {
    let missing = source
        .validity()
        .map_or_else(|| Bitmap::new_zeroed(source.len()), |validity| !validity);
    BooleanArray::new(ArrowDataType::Boolean, missing, None)
}

#[cfg(test)]
mod tests {
    use polars_arrow::datatypes::TimeUnit;

    use super::*;

    #[test]
    fn fills_only_missing_rows_and_preserves_exact_logical_values() {
        let dtype = ArrowDataType::Decimal(38, 4);
        let amount = 99999999999999999999999999999999991234_i128;
        let source = PrimitiveArray::from([None, Some(0_i128), None, None, Some(-1), None])
            .to(dtype.clone());
        let replacement = PrimitiveArray::from_slice([amount]).to(dtype.clone());
        let expected =
            PrimitiveArray::from_slice([amount, 0, amount, amount, -1, amount]).to(dtype);
        assert_eq!(
            fill_null(&source, &replacement).unwrap().as_ref(),
            &expected as &dyn Array
        );

        let dtype = ArrowDataType::Timestamp(TimeUnit::Nanosecond, Some("Europe/Berlin".into()));
        let source = PrimitiveArray::from([None, Some(-3_i64)]).to(dtype.clone());
        let replacement = PrimitiveArray::from_slice([123456789_i64]).to(dtype.clone());
        let expected = PrimitiveArray::from_slice([123456789_i64, -3]).to(dtype);
        assert_eq!(
            fill_null(&source, &replacement).unwrap().as_ref(),
            &expected as &dyn Array
        );
        let unchanged = fill_null(&expected, &replacement).unwrap();
        let unchanged = unchanged
            .as_any()
            .downcast_ref::<PrimitiveArray<i64>>()
            .unwrap();
        assert_eq!(unchanged.values().as_ptr(), expected.values().as_ptr());
    }

    #[test]
    fn repeats_one_view_swapping_nulls_and_rejects_bad_literals_on_empty_batches() {
        let long = "a long shared replacement string";
        let replacement = Utf8ViewArray::from_slice([Some(long)]);
        let source = Utf8ViewArray::from_slice([None, Some(""), None]);
        let output = fill_null(&source, &replacement).unwrap();
        let result = output.as_any().downcast_ref::<Utf8ViewArray>().unwrap();
        assert_eq!(
            result,
            &Utf8ViewArray::from_slice([Some(long), Some(""), Some(long)])
        );
        assert_eq!(
            result.data_buffers()[0].as_ptr(),
            replacement.data_buffers()[0].as_ptr()
        );

        let empty = PrimitiveArray::<f64>::from_slice([]);
        for invalid in [
            PrimitiveArray::from([None]),
            PrimitiveArray::from_slice([f64::INFINITY]),
            PrimitiveArray::from_slice([1.0, 2.0]),
        ] {
            assert_eq!(
                fill_null(&empty, &invalid),
                Err(FillNullError::InvalidReplacement)
            );
        }
        assert_eq!(
            fill_null(&empty, &replacement),
            Err(FillNullError::DtypeMismatch)
        );
        let date = PrimitiveArray::from_slice([1_i32]).to(ArrowDataType::Date32);
        assert_eq!(
            fill_null(&date, &date),
            Err(FillNullError::UnsupportedDtype)
        );
    }

    #[test]
    fn distinguishes_null_markers_from_empty_and_whitespace_sensitive_values() {
        let source = Utf8ViewArray::from_slice([
            Some("N/A"),
            Some("n/a"),
            Some("N/A "),
            Some(""),
            Some("long non-marker text stored in Arrow buffers"),
            None,
        ]);
        let markers = NullMarkers::new(["N/A".into(), "N/A".into()]).unwrap();
        let normalized = markers.apply(&source);
        assert_eq!(normalized.views().as_ptr(), source.views().as_ptr());
        assert_eq!(
            normalized.data_buffers()[0].as_ptr(),
            source.data_buffers()[0].as_ptr()
        );
        assert_eq!(
            normalized,
            Utf8ViewArray::from_slice([
                None,
                Some("n/a"),
                Some("N/A "),
                Some(""),
                Some("long non-marker text stored in Arrow buffers"),
                None,
            ]),
        );
        assert_eq!(
            required_mask(&normalized),
            BooleanArray::from_slice([true, false, false, false, false, true])
        );
        assert_eq!(
            required_mask(&PrimitiveArray::from([Some(0_i64), None])),
            BooleanArray::from_slice([false, true])
        );
        assert_eq!(
            required_mask(&PrimitiveArray::from_slice([0_i64, 1])),
            BooleanArray::from_slice([false, false])
        );
        assert!(matches!(NullMarkers::new([]), Err(EmptyNullMarkers)));
    }
}

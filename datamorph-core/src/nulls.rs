//! Exact null marker normalization and diagnostics for missing values.

use std::collections::HashSet;
use std::fmt;

use polars_arrow::array::{Array, BooleanArray, Utf8ViewArray};
use polars_arrow::bitmap::Bitmap;
use polars_arrow::datatypes::ArrowDataType;

pub const NULL_NORMALIZE_ID: &str = "core.null.normalize";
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

/// Mark nulls without modifying the source or treating empty values as missing.
pub fn required_mask(source: &dyn Array) -> BooleanArray {
    let missing = source
        .validity()
        .map_or_else(|| Bitmap::new_zeroed(source.len()), |validity| !validity);
    BooleanArray::new(ArrowDataType::Boolean, missing, None)
}

#[cfg(test)]
mod tests {
    use polars_arrow::array::PrimitiveArray;

    use super::*;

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

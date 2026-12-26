//! Row-wise conditional selection on native DataMorph Arrow batches.

use std::borrow::Cow;
use std::fmt;

use polars_arrow::array::builder::{ShareStrategy, make_builder};
use polars_arrow::array::{Array, BooleanArray};
use polars_arrow::bitmap::utils::SlicesIterator;
use polars_arrow::datatypes::{ArrowDataType, PhysicalType};

pub const CONDITIONAL_WHEN_ID: &str = "core.conditional.when";
pub const CONDITIONAL_DTYPE_MISMATCH: &str = "then and otherwise must have the same dtype";

#[derive(Debug, PartialEq, Eq)]
pub enum ConditionalError {
    DtypeMismatch,
    LengthMismatch,
    UnsupportedDtype,
}

impl fmt::Display for ConditionalError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::DtypeMismatch => CONDITIONAL_DTYPE_MISMATCH,
            Self::LengthMismatch => "condition and both branches must have the same length",
            Self::UnsupportedDtype => "conditional selection requires native Arrow storage",
        })
    }
}

impl std::error::Error for ConditionalError {}

/// Select the true branch only for a valid true bit. Preserve the selected
/// value's logical dtype and validity, including nested nulls.
pub fn when(
    condition: &BooleanArray,
    then: &dyn Array,
    otherwise: &dyn Array,
) -> Result<Box<dyn Array>, ConditionalError> {
    let dtype = then.dtype();
    if dtype != otherwise.dtype() {
        return Err(ConditionalError::DtypeMismatch);
    }
    if then.len() != condition.len() || otherwise.len() != condition.len() {
        return Err(ConditionalError::LengthMismatch);
    }
    if !has_native_builder(dtype) {
        return Err(ConditionalError::UnsupportedDtype);
    }

    let mask = condition.validity().map_or_else(
        || Cow::Borrowed(condition.values()),
        |validity| Cow::Owned(condition.values() & validity),
    );
    if mask.unset_bits() == mask.len() {
        return Ok(otherwise.to_boxed());
    }
    if mask.unset_bits() == 0 {
        return Ok(then.to_boxed());
    }

    let mut output = make_builder(dtype);
    output.reserve(mask.len());
    let mut offset = 0;
    for (start, length) in SlicesIterator::new(&mask) {
        if offset < start {
            output.subslice_extend(otherwise, offset, start - offset, ShareStrategy::Always);
        }
        output.subslice_extend(then, start, length, ShareStrategy::Always);
        offset = start + length;
    }
    if offset < mask.len() {
        output.subslice_extend(
            otherwise,
            offset,
            mask.len() - offset,
            ShareStrategy::Always,
        );
    }
    Ok(output.freeze_reset())
}

fn has_native_builder(dtype: &ArrowDataType) -> bool {
    // Arrow's builder uses view storage for strings and LargeList for variable
    // lists. Reject other layouts before its infallible dispatch, recursively.
    match dtype {
        ArrowDataType::LargeList(field) | ArrowDataType::FixedSizeList(field, _) => {
            has_native_builder(field.dtype())
        }
        ArrowDataType::Struct(fields) => {
            fields.iter().all(|field| has_native_builder(field.dtype()))
        }
        ArrowDataType::Unknown
        | ArrowDataType::Extension(_)
        | ArrowDataType::Interval(_)
        | ArrowDataType::Decimal256(_, _) => false,
        _ => matches!(
            dtype.to_physical_type(),
            PhysicalType::Null
                | PhysicalType::Boolean
                | PhysicalType::Primitive(_)
                | PhysicalType::LargeBinary
                | PhysicalType::FixedSizeBinary
                | PhysicalType::BinaryView
                | PhysicalType::Utf8View
        ),
    }
}

#[cfg(test)]
mod tests {
    use polars_arrow::array::{ListArray, PrimitiveArray, Utf8Array, Utf8ViewArray};
    use polars_arrow::bitmap::Bitmap;
    use polars_arrow::datatypes::Field;
    use polars_arrow::types::i256;

    use super::*;

    #[test]
    fn selects_whole_lists_and_preserves_outer_and_inner_validity() {
        let dtype = ArrowDataType::LargeList(Box::new(Field::new(
            "item".into(),
            ArrowDataType::Utf8View,
            true,
        )));
        let lhs = ListArray::<i64>::new(
            dtype.clone(),
            vec![0, 0, 2, 3, 3, 3, 3].try_into().unwrap(),
            Box::new(Utf8ViewArray::from_slice([
                Some("a string stored in a shared Arrow buffer"),
                None,
                Some("skip"),
            ])),
            Some(Bitmap::from([true, true, true, true, false, true])),
        );
        let rhs = ListArray::<i64>::new(
            dtype.clone(),
            vec![0, 1, 1, 2, 2, 3, 4].try_into().unwrap(),
            Box::new(Utf8ViewArray::from_slice([
                Some("first"),
                Some("fallback"),
                Some("skip"),
                Some("last"),
            ])),
            Some(Bitmap::from([true, true, true, false, true, true])),
        );
        // The third condition has a true value bit and a false validity bit.
        let condition = BooleanArray::new(
            ArrowDataType::Boolean,
            Bitmap::from([false, true, true, false, true, false]),
            Some(Bitmap::from([true, true, false, true, true, true])),
        );
        let result = when(&condition, &lhs, &rhs).unwrap();
        let expected = ListArray::<i64>::new(
            dtype,
            vec![0, 1, 3, 4, 4, 4, 5].try_into().unwrap(),
            Box::new(Utf8ViewArray::from_slice([
                Some("first"),
                Some("a string stored in a shared Arrow buffer"),
                None,
                Some("fallback"),
                Some("last"),
            ])),
            Some(Bitmap::from([true, true, true, false, false, true])),
        );
        assert_eq!(result.as_ref(), &expected as &dyn Array);
        let result = result.as_any().downcast_ref::<ListArray<i64>>().unwrap();
        let child = result
            .values()
            .as_any()
            .downcast_ref::<Utf8ViewArray>()
            .unwrap();
        let lhs_child = lhs
            .values()
            .as_any()
            .downcast_ref::<Utf8ViewArray>()
            .unwrap();
        assert_eq!(
            child.data_buffers()[0].as_ptr(),
            lhs_child.data_buffers()[0].as_ptr()
        );
    }

    #[test]
    fn shares_uniform_batches_and_rejects_incompatible_inputs() {
        let dtype = ArrowDataType::Decimal(38, 4);
        let lhs = PrimitiveArray::from_slice([i128::pow(10, 37)]).to(dtype.clone());
        let rhs = PrimitiveArray::from_slice([0_i128]).to(dtype);
        let condition = BooleanArray::from_slice([true]);
        let selected = when(&condition, &lhs, &rhs).unwrap();
        let selected = selected
            .as_any()
            .downcast_ref::<PrimitiveArray<i128>>()
            .unwrap();
        assert_eq!(selected.dtype(), lhs.dtype());
        assert_eq!(selected.values().as_ptr(), lhs.values().as_ptr());
        assert_eq!(
            when(&condition, &lhs, &rhs.to(ArrowDataType::Decimal(38, 3))),
            Err(ConditionalError::DtypeMismatch),
        );
        assert_eq!(
            when(&BooleanArray::from_slice([true, false]), &lhs, &lhs),
            Err(ConditionalError::LengthMismatch),
        );
        let offsets = Utf8Array::<i32>::from_slice(["non-view storage"]);
        assert_eq!(
            when(&condition, &offsets, &offsets),
            Err(ConditionalError::UnsupportedDtype),
        );
        let wide_decimal = PrimitiveArray::<i256>::new_empty(ArrowDataType::Decimal256(76, 0));
        assert_eq!(
            when(&BooleanArray::from_slice([]), &wide_decimal, &wide_decimal),
            Err(ConditionalError::UnsupportedDtype),
        );
    }
}

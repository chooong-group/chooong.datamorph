//! Native Arrow kernels for the checked increment plugin.

use polars_arrow::array::{BooleanArray, PrimitiveArray};

pub const INCREMENT_ID: &str = "reference.rust.increment";
pub const INCREMENT_VALUE_ROLE: &str = "value";
pub const INCREMENT_OVERFLOW_CODE: &str = "INT64_OVERFLOW";
pub const INCREMENT_OVERFLOW_MESSAGE: &str = "Increment exceeds Int64 maximum";

/// Increment non-null Int64 values, returning a null at each overflowing row.
pub fn increment(values: &PrimitiveArray<i64>) -> PrimitiveArray<i64> {
    PrimitiveArray::from_trusted_len_iter(values.iter().map(|value| value?.checked_add(1)))
}

/// Identify overflowing rows. Source nulls never represent an overflow.
pub fn increment_overflow(values: &PrimitiveArray<i64>) -> BooleanArray {
    BooleanArray::from_trusted_len_values_iter(values.iter().map(|value| value == Some(&i64::MAX)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn increment_preserves_order_and_separates_overflow_from_null_input() {
        let values = PrimitiveArray::from([
            Some(i64::MAX),
            None,
            Some(i64::MIN),
            Some(i64::MAX - 1),
            Some(-1),
        ]);
        assert_eq!(
            increment(&values),
            PrimitiveArray::from([None, None, Some(i64::MIN + 1), Some(i64::MAX), Some(0)])
        );
        assert_eq!(
            increment_overflow(&values),
            BooleanArray::from_slice([true, false, false, false, false])
        );
    }
}

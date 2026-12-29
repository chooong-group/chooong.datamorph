//! Counts computed from row-aligned diagnostic masks.

use std::fmt;

use polars_arrow::array::{Array, BooleanArray, StructArray};
use polars_arrow::bitmap::{Bitmap, and, or};

#[derive(Debug)]
pub enum MaskBatchError {
    InvalidBatch,
    Overflow,
}

impl fmt::Display for MaskBatchError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidBatch => "diagnostic masks must be aligned Arrow Boolean columns",
            Self::Overflow => "diagnostic mask counts exceed UInt64",
        })
    }
}

impl std::error::Error for MaskBatchError {}

#[derive(Clone, Copy, Default)]
struct RuleCount {
    hits: u64,
    has_null: bool,
}

/// Count distinct rejected rows and per-rule events in input order.
pub struct MaskCounts {
    rules: Vec<RuleCount>,
    rows: u64,
    rejected: u64,
    first_hit: Option<usize>,
}

impl MaskCounts {
    pub fn new(rules: usize) -> Self {
        Self {
            rules: vec![RuleCount::default(); rules],
            rows: 0,
            rejected: 0,
            first_hit: None,
        }
    }

    pub fn append(&mut self, batch: &StructArray) -> Result<(), MaskBatchError> {
        if batch.fields().len() != self.rules.len() || batch.null_count() != 0 {
            return Err(MaskBatchError::InvalidBatch);
        }
        let rows = u64::try_from(batch.len()).map_err(|_| MaskBatchError::Overflow)?;
        let total = self
            .rows
            .checked_add(rows)
            .ok_or(MaskBatchError::Overflow)?;
        let masks: Vec<_> = batch
            .values()
            .iter()
            .map(|column| column.as_any().downcast_ref::<BooleanArray>())
            .collect::<Option<_>>()
            .ok_or(MaskBatchError::InvalidBatch)?;

        let mut rejected: Option<Bitmap> = None;
        for (rule, mask) in self.rules.iter_mut().zip(&masks) {
            let values = if let Some(validity) = mask.validity() {
                rule.has_null |= validity.unset_bits() != 0;
                and(mask.values(), validity)
            } else {
                mask.values().clone()
            };
            rule.hits += values.set_bits() as u64;
            rejected = Some(match rejected {
                Some(rejected) => or(&rejected, &values),
                None => values,
            });
        }
        if let Some(rejected) = rejected {
            let hits = rejected.set_bits();
            self.rejected += hits as u64;
            if self.first_hit.is_none() && hits != 0 {
                let first = rejected.leading_zeros();
                self.first_hit = masks.iter().position(|mask| mask.get(first) == Some(true));
            }
        }
        self.rows = total;
        Ok(())
    }

    pub fn rejected(&self) -> u64 {
        self.rejected
    }

    pub fn first_hit(&self) -> Option<usize> {
        self.first_hit
    }

    pub fn hits(&self) -> impl Iterator<Item = u64> + '_ {
        self.rules.iter().map(|rule| rule.hits)
    }

    pub fn first_null_mask(&self) -> Option<usize> {
        self.rules.iter().position(|rule| rule.has_null)
    }
}

/// Keep rows with true or null issue flags for checkpoint diagnostics.
pub fn partition_checkpoint(
    batch: &StructArray,
    issue_flags: &[String],
    issue_columns: &[String],
    index: &str,
) -> Result<(StructArray, Option<StructArray>), MaskBatchError> {
    use polars_arrow::array::builder::{ShareStrategy, make_builder};
    use polars_arrow::bitmap::{or_not, utils::SlicesIterator};
    use polars_arrow::datatypes::ArrowDataType;
    use polars_compute::filter::filter_with_bitmap;

    if batch.null_count() != 0 {
        return Err(MaskBatchError::InvalidBatch);
    }
    let position = |name: &str| {
        batch
            .fields()
            .iter()
            .position(|field| field.name.as_str() == name)
            .ok_or(MaskBatchError::InvalidBatch)
    };
    let mut invalid = Bitmap::new_zeroed(batch.len());
    for name in issue_flags {
        let mask = batch.values()[position(name)?]
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or(MaskBatchError::InvalidBatch)?;
        if let Some(validity) = mask.validity() {
            invalid = or(&invalid, &or_not(mask.values(), validity));
        } else {
            invalid = or(&invalid, mask.values());
        }
    }
    let issue_positions: Vec<_> = issue_columns
        .iter()
        .map(|name| position(name))
        .collect::<Result<_, _>>()?;
    let make = |positions: &mut dyn Iterator<Item = usize>, mask: Option<&Bitmap>| {
        let pairs = positions
            .map(|i| {
                let array = batch.values()[i].as_ref();
                let values = if let Some(mask) = mask {
                    let filtered = filter_with_bitmap(array, mask);
                    if filtered.dtype() == array.dtype() {
                        filtered
                    } else {
                        // The primitive filter can strip logical types. Build
                        // those columns with the original Arrow dtype.
                        let spans = SlicesIterator::new(mask);
                        let mut builder = make_builder(array.dtype());
                        builder.reserve(spans.slots());
                        for (start, length) in spans {
                            builder.subslice_extend(array, start, length, ShareStrategy::Always);
                        }
                        builder.freeze_reset()
                    }
                } else {
                    array.to_boxed()
                };
                Ok((batch.fields()[i].clone(), values))
            })
            .collect::<Result<Vec<_>, MaskBatchError>>()?;
        let (fields, columns) = pairs.into_iter().unzip();
        let rows = mask.map_or(batch.len(), Bitmap::set_bits);
        StructArray::try_new(ArrowDataType::Struct(fields), rows, columns, None)
            .map_err(|_| MaskBatchError::InvalidBatch)
    };
    let mut metadata = vec![false; batch.fields().len()];
    for &position in &issue_positions {
        metadata[position] = true;
    }
    let mut valid_columns = (0..batch.fields().len()).filter(|&i| !metadata[i]);
    if invalid.set_bits() == 0 {
        return Ok((make(&mut valid_columns, None)?, None));
    }
    let mut rejected_columns =
        std::iter::once(position(index)?).chain(issue_positions.iter().copied());
    let rejected = make(&mut rejected_columns, Some(&invalid))?;
    let valid = make(&mut valid_columns, Some(&!&invalid))?;
    Ok((valid, Some(rejected)))
}

#[cfg(test)]
mod tests {
    use polars_arrow::datatypes::{ArrowDataType, Field};

    use super::*;

    #[test]
    fn counts_rows_once_and_retains_rule_order_across_batches() {
        let schema = ArrowDataType::Struct(
            ["x", "y"]
                .map(|name| Field::new(name.into(), ArrowDataType::Boolean, true))
                .into(),
        );
        let batch = |x: &[Option<bool>], y: &[Option<bool>]| {
            StructArray::new(
                schema.clone(),
                x.len(),
                vec![
                    Box::new(BooleanArray::from(x)),
                    Box::new(BooleanArray::from(y)),
                ],
                None,
            )
        };
        let mut totals = MaskCounts::new(2);
        totals
            .append(&batch(
                &[Some(false), Some(true)],
                &[Some(true), Some(true)],
            ))
            .unwrap();
        totals
            .append(&batch(&[None, Some(false)], &[Some(false), Some(false)]))
            .unwrap();
        assert_eq!(totals.rejected(), 2);
        assert_eq!(totals.hits().collect::<Vec<_>>(), [1, 2]);
        assert_eq!(totals.first_hit(), Some(1));
        assert_eq!(totals.first_null_mask(), Some(0));
    }

    #[test]
    fn checkpoint_preserves_dates_and_routes_null_masks_for_validation() {
        use polars_arrow::array::PrimitiveArray;

        let date = PrimitiveArray::from_slice([1_i32, 2, 3, 4]).to(ArrowDataType::Date32);
        let index = PrimitiveArray::from_slice([10_u64, 11, 12, 13]);
        let mask = BooleanArray::from([Some(false), None, Some(false), Some(true)]);
        let batch = StructArray::new(
            ArrowDataType::Struct(vec![
                Field::new("date".into(), ArrowDataType::Date32, true),
                Field::new("index".into(), ArrowDataType::UInt64, true),
                Field::new("flag".into(), ArrowDataType::Boolean, true),
            ]),
            4,
            vec![date.boxed(), index.boxed(), mask.boxed()],
            None,
        );
        let (valid, rejected) =
            partition_checkpoint(&batch, &["flag".into()], &["flag".into()], "index").unwrap();
        assert_eq!(valid.values()[0].dtype(), &ArrowDataType::Date32);
        let dates = valid.values()[0]
            .as_any()
            .downcast_ref::<PrimitiveArray<i32>>()
            .unwrap();
        assert_eq!(dates.values().as_slice(), [1, 3]);
        let rejected = rejected.unwrap();
        let indices = rejected.values()[0]
            .as_any()
            .downcast_ref::<PrimitiveArray<u64>>()
            .unwrap();
        assert_eq!(indices.values().as_slice(), [11, 13]);
        assert_eq!(rejected.values()[1].null_count(), 1);
    }
}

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
}

//! Ordered, row-wise concatenation of literal String columns.

use std::collections::HashMap;
use std::fmt;

use polars_arrow::array::{Array, MutableBinaryViewArray, StructArray, Utf8ViewArray};

pub const CONCAT_ID: &str = "core.text.concat";

#[derive(Debug, PartialEq, Eq)]
pub enum ConcatError {
    EmptyColumns,
    MissingColumn(String),
    InvalidType(String),
    SchemaChanged,
    ValueTooLarge,
}

impl fmt::Display for ConcatError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyColumns => formatter.write_str("expected at least one column"),
            Self::MissingColumn(name) => write!(formatter, "missing input column {name:?}"),
            Self::InvalidType(name) => write!(formatter, "input column {name:?} requires String"),
            Self::SchemaChanged => {
                formatter.write_str("concat input columns changed after binding")
            }
            Self::ValueTooLarge => {
                formatter.write_str("concatenated value exceeds the Arrow string limit")
            }
        }
    }
}

impl std::error::Error for ConcatError {}

pub struct ConcatColumns(Vec<(usize, String)>);

impl ConcatColumns {
    /// Schema fields carry their name and whether the field has logical type String.
    pub fn bind<'a>(
        schema: impl Iterator<Item = (&'a str, bool)>,
        columns: Vec<String>,
    ) -> Result<Self, ConcatError> {
        if columns.is_empty() {
            return Err(ConcatError::EmptyColumns);
        }
        let positions: HashMap<_, _> = schema
            .enumerate()
            .map(|(index, (name, is_string))| (name, (index, is_string)))
            .collect();
        columns
            .into_iter()
            .map(|name| match positions.get(name.as_str()) {
                Some(&(index, true)) => Ok((index, name)),
                Some(&(_, false)) => Err(ConcatError::InvalidType(name)),
                None => Err(ConcatError::MissingColumn(name)),
            })
            .collect::<Result<_, _>>()
            .map(Self)
    }

    /// Join strings from one matching Arrow batch. A null selected value makes the row null.
    pub fn apply(
        &self,
        batch: &StructArray,
        separator: &str,
    ) -> Result<Utf8ViewArray, ConcatError> {
        let mut columns = self.0.iter().map(|(index, name)| {
            batch
                .fields()
                .get(*index)
                .filter(|field| field.name.as_str() == name)
                .and_then(|_| {
                    batch.values()[*index]
                        .as_any()
                        .downcast_ref::<Utf8ViewArray>()
                })
                .ok_or(ConcatError::SchemaChanged)
        });
        let first = columns.next().expect("binding has at least one column")?;
        let tail = columns.collect::<Result<Vec<_>, _>>()?;
        if tail.is_empty() {
            return Ok(first.clone().with_validity(
                polars_arrow::compute::utils::combine_validities_and(
                    batch.validity(),
                    first.validity(),
                ),
            ));
        }

        let mut result = MutableBinaryViewArray::with_capacity(batch.len());
        let mut value = String::new();
        for row in 0..batch.len() {
            if batch.is_null(row)
                || first.is_null(row)
                || tail.iter().any(|column| column.is_null(row))
            {
                result.push_null();
                continue;
            }
            value.clear();
            value.push_str(first.value(row));
            for column in &tail {
                let part = column.value(row);
                let size = value
                    .len()
                    .saturating_add(separator.len())
                    .saturating_add(part.len());
                if size > u32::MAX as usize {
                    return Err(ConcatError::ValueTooLarge);
                }
                value.push_str(separator);
                value.push_str(part);
            }
            result.push_value(&value);
        }
        Ok(result.into())
    }
}

#[cfg(test)]
mod tests {
    use polars_arrow::datatypes::{ArrowDataType, Field};

    use super::*;

    #[test]
    fn concatenates_literal_repeated_columns_in_order_and_propagates_nulls() {
        let source = StructArray::new(
            ArrowDataType::Struct(
                ["^right$", "*"]
                    .map(|name| Field::new(name.into(), ArrowDataType::Utf8View, true))
                    .to_vec(),
            ),
            4,
            vec![
                Box::new(Utf8ViewArray::from_slice([
                    Some("B"),
                    Some(""),
                    None,
                    Some("D"),
                ])),
                Box::new(Utf8ViewArray::from_slice([
                    Some("A"),
                    Some(""),
                    Some("C"),
                    Some("E"),
                ])),
            ],
            Some([true, true, true, false].into_iter().collect()),
        );
        let schema = [("^right$", true), ("*", true), ("number", false)];
        let bind = |names: &[&str]| {
            ConcatColumns::bind(
                schema.into_iter(),
                names.iter().map(|name| (*name).into()).collect(),
            )
        };
        let bound = bind(&["*", "^right$", "*"]).unwrap();
        assert_eq!(
            bound.apply(&source, "--").unwrap(),
            Utf8ViewArray::from_slice([Some("A--B--A"), Some("----"), None, None])
        );
        assert_eq!(
            bind(&["*"]).unwrap().apply(&source, "--").unwrap(),
            Utf8ViewArray::from_slice([Some("A"), Some(""), Some("C"), None])
        );
        assert!(
            matches!(bind(&["number"]), Err(ConcatError::InvalidType(name)) if name == "number")
        );
        assert!(
            matches!(bind(&["right"]), Err(ConcatError::MissingColumn(name)) if name == "right")
        );
    }
}

//! Literal string splitting into an ordered, nullable Arrow Struct.

use std::fmt;

use polars_arrow::array::{Array, MutableBinaryViewArray, StructArray, Utf8ViewArray};
use polars_arrow::datatypes::{ArrowDataType, Field};

use crate::config::first_duplicate;

pub const SPLIT_ID: &str = "core.columns.split";
pub const MIN_FIELDS: usize = 2;
pub const MAX_FIELDS: usize = 256;

#[derive(Debug, PartialEq, Eq)]
pub enum SplitError {
    EmptySeparator,
    FieldCount,
    BlankField,
    DuplicateField,
}

impl fmt::Display for SplitError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptySeparator => formatter.write_str("separator must not be empty"),
            Self::FieldCount => write!(formatter, "expected {MIN_FIELDS} to {MAX_FIELDS} fields"),
            Self::BlankField => {
                formatter.write_str("fields must contain a non-whitespace character")
            }
            Self::DuplicateField => formatter.write_str("fields must be unique"),
        }
    }
}

impl std::error::Error for SplitError {}

pub fn validate_split_fields(fields: &[String]) -> Result<(), SplitError> {
    if !(MIN_FIELDS..=MAX_FIELDS).contains(&fields.len()) {
        return Err(SplitError::FieldCount);
    }
    if fields
        .iter()
        .any(|name| name.chars().all(char::is_whitespace))
    {
        return Err(SplitError::BlankField);
    }
    if first_duplicate(fields.iter()).is_some() {
        return Err(SplitError::DuplicateField);
    }
    Ok(())
}

pub struct ColumnSplit {
    separator: String,
    dtype: ArrowDataType,
}

impl ColumnSplit {
    pub fn new(separator: String, fields: Vec<String>) -> Result<Self, SplitError> {
        if separator.is_empty() {
            return Err(SplitError::EmptySeparator);
        }
        validate_split_fields(&fields)?;
        Ok(Self {
            separator,
            dtype: ArrowDataType::Struct(
                fields
                    .into_iter()
                    .map(|name| Field::new(name.into(), ArrowDataType::Utf8View, true))
                    .collect(),
            ),
        })
    }

    pub fn dtype(&self) -> &ArrowDataType {
        &self.dtype
    }

    /// Keep empty segments, pad missing fields with null, and keep the final remainder.
    pub fn apply(&self, source: &Utf8ViewArray) -> StructArray {
        let width = StructArray::get_fields(self.dtype()).len();
        let mut columns = (0..width)
            .map(|_| MutableBinaryViewArray::<str>::with_capacity(source.len()))
            .collect::<Vec<_>>();
        for value in source.iter() {
            let mut pieces = value
                .into_iter()
                .flat_map(|text| text.splitn(width, &self.separator));
            for column in &mut columns {
                column.push(pieces.next());
            }
        }
        let values = columns
            .into_iter()
            .map(|column| Box::new(Utf8ViewArray::from(column)) as Box<dyn Array>)
            .collect();
        StructArray::new(
            self.dtype.clone(),
            source.len(),
            values,
            source.validity().cloned(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_literally_and_distinguishes_empty_missing_and_null() {
        let fields = ["first", "*", "last"].map(str::to_owned);
        let split = ColumnSplit::new("β|".into(), fields.to_vec()).unwrap();
        let source = Utf8ViewArray::from_slice([
            Some("Aβ|β|Cβ|D"),
            Some("Aβ|"),
            Some(""),
            Some("β|B"),
            None,
        ]);
        let result = split.apply(&source);
        assert_eq!(
            result
                .fields()
                .iter()
                .map(|field| field.name.as_str())
                .collect::<Vec<_>>(),
            ["first", "*", "last"]
        );
        assert_eq!(result.validity(), source.validity());
        let expected = [
            [Some("A"), Some("A"), Some(""), Some(""), None],
            [Some(""), Some(""), None, Some("B"), None],
            [Some("Cβ|D"), None, None, None, None],
        ];
        for (column, expected) in result.values().iter().zip(expected) {
            assert_eq!(
                column.as_ref(),
                &Utf8ViewArray::from_slice(expected) as &dyn Array
            );
        }
        assert!(matches!(
            ColumnSplit::new("β|".into(), vec!["x".into(), "x".into()]),
            Err(SplitError::DuplicateField)
        ));
        assert!(matches!(
            ColumnSplit::new(String::new(), fields.to_vec()),
            Err(SplitError::EmptySeparator)
        ));
    }
}

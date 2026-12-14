//! Ordered, row-preserving column selection and simultaneous renaming.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;

use polars_arrow::array::StructArray;
use polars_arrow::datatypes::ArrowDataType;

use crate::config::first_duplicate;

pub const SELECT_ID: &str = "core.columns.select";
pub const RENAME_ID: &str = "core.columns.rename";

#[derive(Debug, PartialEq, Eq)]
pub enum ProjectionError {
    Empty,
    DuplicateNames,
    DuplicateTargets,
    MissingColumns(Vec<String>),
    UntouchedCollisions(Vec<String>),
    SchemaChanged,
    InvalidBatch,
}

impl fmt::Display for ProjectionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingColumns(names) => write!(formatter, "missing column(s) {names:?}"),
            Self::UntouchedCollisions(names) => {
                write!(
                    formatter,
                    "rename targets collide with untouched columns {names:?}"
                )
            }
            Self::Empty => formatter.write_str("expected at least one column"),
            Self::DuplicateNames => formatter.write_str("params.columns contains duplicate names"),
            Self::DuplicateTargets => {
                formatter.write_str("params.mapping contains duplicate targets")
            }
            Self::SchemaChanged => {
                formatter.write_str("projection input columns changed after binding")
            }
            Self::InvalidBatch => formatter.write_str("invalid projection batch"),
        }
    }
}

impl std::error::Error for ProjectionError {}

struct Binding {
    index: usize,
    source: String,
    target: String,
}

pub struct Projection(Vec<Binding>);

impl Projection {
    pub fn select(schema: &[&str], names: &[String]) -> Result<Self, ProjectionError> {
        if names.is_empty() {
            return Err(ProjectionError::Empty);
        }
        if first_duplicate(names.iter()).is_some() {
            return Err(ProjectionError::DuplicateNames);
        }
        let positions: HashMap<_, _> = schema.iter().copied().zip(0..).collect();
        let mut missing = Vec::new();
        let mut columns = Vec::with_capacity(names.len());
        for name in names {
            if let Some(&index) = positions.get(name.as_str()) {
                columns.push(Binding {
                    index,
                    source: name.clone(),
                    target: name.clone(),
                });
            } else {
                missing.push(name.clone());
            }
        }
        if !missing.is_empty() {
            return Err(ProjectionError::MissingColumns(missing));
        }
        Ok(Self(columns))
    }

    pub fn rename(schema: &[&str], mapping: &[(String, String)]) -> Result<Self, ProjectionError> {
        if mapping.is_empty() {
            return Err(ProjectionError::Empty);
        }
        let present: HashSet<_> = schema.iter().copied().collect();
        let missing: Vec<_> = mapping
            .iter()
            .map(|(name, _)| name)
            .filter(|name| !present.contains(name.as_str()))
            .cloned()
            .collect();
        if !missing.is_empty() {
            return Err(ProjectionError::MissingColumns(missing));
        }
        let targets: BTreeSet<_> = mapping.iter().map(|(_, target)| target.as_str()).collect();
        if targets.len() != mapping.len() {
            return Err(ProjectionError::DuplicateTargets);
        }
        let replacements: HashMap<_, _> = mapping
            .iter()
            .map(|(source, target)| (source.as_str(), target.as_str()))
            .collect();
        if replacements.len() != mapping.len() {
            return Err(ProjectionError::DuplicateNames);
        }
        let collisions: Vec<_> = targets
            .into_iter()
            .filter(|name| present.contains(name) && !replacements.contains_key(name))
            .map(str::to_owned)
            .collect();
        if !collisions.is_empty() {
            return Err(ProjectionError::UntouchedCollisions(collisions));
        }
        let columns = schema
            .iter()
            .enumerate()
            .map(|(index, &source)| Binding {
                index,
                source: source.to_owned(),
                target: replacements
                    .get(source)
                    .copied()
                    .unwrap_or(source)
                    .to_owned(),
            })
            .collect();
        Ok(Self(columns))
    }

    pub fn into_columns(self) -> impl Iterator<Item = (String, String)> {
        self.0
            .into_iter()
            .map(|binding| (binding.source, binding.target))
    }

    /// Project a matching Arrow batch by sharing its buffers.
    pub fn apply(&self, batch: &StructArray) -> Result<StructArray, ProjectionError> {
        let mut fields = Vec::with_capacity(self.0.len());
        let mut values = Vec::with_capacity(self.0.len());
        for binding in &self.0 {
            let field = batch
                .fields()
                .get(binding.index)
                .filter(|field| field.name.as_str() == binding.source)
                .ok_or(ProjectionError::SchemaChanged)?;
            let mut field = field.clone();
            field.name = binding.target.as_str().into();
            fields.push(field);
            values.push(batch.values()[binding.index].clone());
        }
        StructArray::try_new(
            ArrowDataType::Struct(fields),
            batch.len(),
            values,
            batch.validity().cloned(),
        )
        .map_err(|_| ProjectionError::InvalidBatch)
    }
}

#[cfg(test)]
mod tests {
    use polars_arrow::array::PrimitiveArray;
    use polars_arrow::datatypes::Field;

    use super::*;

    #[test]
    fn projects_arrow_buffers_and_renames_simultaneously() {
        let batch = StructArray::try_new(
            ArrowDataType::Struct(
                ["amount", "id", "note"]
                    .map(|name| Field::new(name.into(), ArrowDataType::Int64, true))
                    .to_vec(),
            ),
            2,
            vec![
                Box::new(PrimitiveArray::from([Some(8_i64), None])),
                Box::new(PrimitiveArray::from([Some(1_i64), Some(2)])),
                Box::new(PrimitiveArray::from([Some(4_i64), Some(5)])),
            ],
            None,
        )
        .unwrap();
        let selected =
            Projection::select(&["amount", "id", "note"], &["id".into(), "amount".into()])
                .unwrap()
                .apply(&batch)
                .unwrap();
        let swapped = Projection::rename(
            &["id", "amount"],
            &[
                ("id".into(), "amount".into()),
                ("amount".into(), "id".into()),
            ],
        )
        .unwrap()
        .apply(&selected)
        .unwrap();
        assert_eq!(
            swapped
                .fields()
                .iter()
                .map(|f| f.name.as_str())
                .collect::<Vec<_>>(),
            ["amount", "id"]
        );
        assert_eq!(swapped.values()[0].as_ref(), batch.values()[1].as_ref());
        assert_eq!(swapped.values()[1].as_ref(), batch.values()[0].as_ref());
    }
}

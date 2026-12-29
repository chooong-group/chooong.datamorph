//! Expand a checkpoint into bounded, ordered diagnostic batches.

use std::{fmt, path::Path};

use polars_arrow::{
    array::{
        Array, BooleanArray, MutableBinaryViewArray, PrimitiveArray, StructArray, Utf8ViewArray,
    },
    datatypes::{ArrowDataType, Field},
};

use crate::parquet::{CheckpointReadError, CheckpointReader, ROW_GROUP_ROWS};

pub(crate) fn diagnostic_fields() -> Vec<Field> {
    [
        ("record_index", ArrowDataType::UInt64),
        ("step_id", ArrowDataType::Utf8View),
        ("plugin", ArrowDataType::Utf8View),
        ("code", ArrowDataType::Utf8View),
        ("message", ArrowDataType::Utf8View),
        ("field", ArrowDataType::Utf8View),
        ("raw_value", ArrowDataType::Utf8View),
    ]
    .into_iter()
    .map(|(name, dtype)| Field::new(name.into(), dtype, true))
    .collect()
}

pub struct DiagnosticRule {
    pub flag: String,
    pub step_id: String,
    pub plugin: String,
    pub code: String,
    pub message: String,
    pub field: Option<String>,
    /// This column already contains the values admitted by the host's redaction policy.
    pub raw_value: Option<String>,
}

impl DiagnosticRule {
    fn labels(&self) -> [Option<&str>; 5] {
        [
            Some(&self.step_id),
            Some(&self.plugin),
            Some(&self.code),
            Some(&self.message),
            self.field.as_deref(),
        ]
    }
}

#[derive(Debug)]
pub enum EventReadError {
    Layout,
    Checkpoint(CheckpointReadError),
}

impl From<CheckpointReadError> for EventReadError {
    fn from(error: CheckpointReadError) -> Self {
        Self::Checkpoint(error)
    }
}

impl fmt::Display for EventReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Layout => formatter.write_str("invalid Arrow layout for checkpoint diagnostics"),
            Self::Checkpoint(error) => fmt::Display::fmt(error, formatter),
        }
    }
}

impl std::error::Error for EventReadError {}

struct Rule {
    info: DiagnosticRule,
    flag: usize,
    raw_value: Option<usize>,
}

pub struct DiagnosticEvents {
    reader: CheckpointReader,
    columns: Vec<String>,
    rules: Vec<Rule>,
    group: Option<StructArray>,
    row: usize,
    rule: usize,
}

impl DiagnosticEvents {
    pub fn open(
        path: &Path,
        record_index: String,
        rules: Vec<DiagnosticRule>,
    ) -> Result<Self, EventReadError> {
        let reader = CheckpointReader::open(path)?;
        let mut columns = vec![record_index];
        let rules: Vec<_> = rules
            .into_iter()
            .map(|info| {
                let flag = columns.len();
                columns.push(info.flag.clone());
                let raw_value = info.raw_value.as_ref().map(|name| {
                    let position = columns.len();
                    columns.push(name.clone());
                    position
                });
                Rule {
                    info,
                    flag,
                    raw_value,
                }
            })
            .collect();
        if rules.is_empty() {
            return Err(EventReadError::Layout);
        }
        Ok(Self {
            reader,
            columns,
            rules,
            group: None,
            row: 0,
            rule: 0,
        })
    }

    pub fn read_batch(&mut self, maximum: usize) -> Result<Option<StructArray>, EventReadError> {
        if maximum == 0 || maximum > ROW_GROUP_ROWS {
            return Err(EventReadError::Layout);
        }
        let mut indices = Vec::new();
        let mut strings: [_; 6] = std::array::from_fn(|_| MutableBinaryViewArray::<str>::new());
        while indices.len() < maximum {
            if self
                .group
                .as_ref()
                .is_none_or(|group| self.row == group.len())
            {
                self.group = self.reader.read_group(Some(&self.columns))?;
                self.row = 0;
            }
            let Some(group) = &self.group else {
                break;
            };
            if group.is_empty() {
                continue;
            }
            let rule = &self.rules[self.rule];
            let row = self.row;
            self.rule += 1;
            if self.rule == self.rules.len() {
                self.rule = 0;
                self.row += 1;
            }
            let mask = column::<BooleanArray>(group, rule.flag)?;
            if !mask.get(row).ok_or(EventReadError::Layout)? {
                continue;
            }
            let index = column::<PrimitiveArray<u64>>(group, 0)?;
            if !index.is_valid(row) {
                return Err(EventReadError::Layout);
            }
            indices.push(index.value(row));
            let raw = rule
                .raw_value
                .map(|position| column::<Utf8ViewArray>(group, position))
                .transpose()?
                .and_then(|values| values.get(row));
            if let Some(raw) = raw {
                strings[5].push_value(raw);
            } else {
                strings[5].push_null();
            }
            if self.rules.len() != 1 {
                for (builder, value) in strings[..5].iter_mut().zip(rule.info.labels()) {
                    if let Some(value) = value {
                        builder.push_value(value);
                    } else {
                        builder.push_null();
                    }
                }
            }
        }
        if indices.is_empty() {
            return Ok(None);
        }
        let rows = indices.len();
        if self.rules.len() == 1 {
            for (builder, value) in strings[..5].iter_mut().zip(self.rules[0].info.labels()) {
                builder.extend_constant(rows, value);
            }
        }
        let mut arrays = vec![PrimitiveArray::from_vec(indices).boxed()];
        arrays.extend(
            strings
                .into_iter()
                .map(|column| Utf8ViewArray::from(column).boxed()),
        );
        let fields = diagnostic_fields();
        StructArray::try_new(ArrowDataType::Struct(fields), rows, arrays, None)
            .map(Some)
            .map_err(|_| EventReadError::Layout)
    }
}

fn column<T: Array + 'static>(group: &StructArray, position: usize) -> Result<&T, EventReadError> {
    group
        .values()
        .get(position)
        .and_then(|column| column.as_any().downcast_ref())
        .ok_or(EventReadError::Layout)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet::ParquetBatchWriter;

    #[test]
    fn events_resume_inside_one_row_and_keep_raw_values_in_rule_order() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let fields = vec![
            Field::new("index".into(), ArrowDataType::UInt64, true),
            Field::new("first".into(), ArrowDataType::Boolean, true),
            Field::new("second".into(), ArrowDataType::Boolean, true),
            Field::new("raw".into(), ArrowDataType::Utf8View, true),
        ];
        let group = StructArray::new(
            ArrowDataType::Struct(fields.clone()),
            2,
            vec![
                PrimitiveArray::from_slice([4_u64, 11]).boxed(),
                BooleanArray::from_slice([true, false]).boxed(),
                BooleanArray::from_slice([true, true]).boxed(),
                Utf8ViewArray::from_slice([Some("***"), None]).boxed(),
            ],
            None,
        );
        let mut writer = ParquetBatchWriter::new(file.reopen().unwrap(), &fields).unwrap();
        writer.write_group(&group).unwrap();
        writer.finish().unwrap();
        let rules = [("first", "FIRST", None), ("second", "SECOND", Some("raw"))].map(
            |(flag, code, raw)| DiagnosticRule {
                flag: flag.into(),
                step_id: "check".into(),
                plugin: "example".into(),
                code: code.into(),
                message: "invalid value".into(),
                field: None,
                raw_value: raw.map(str::to_owned),
            },
        );
        let mut events = DiagnosticEvents::open(file.path(), "index".into(), rules.into()).unwrap();
        for (index, code, raw) in [
            (4, "FIRST", None),
            (4, "SECOND", Some("***")),
            (11, "SECOND", None),
        ] {
            let batch = events.read_batch(1).unwrap().unwrap();
            assert_eq!(
                column::<PrimitiveArray<u64>>(&batch, 0).unwrap().value(0),
                index
            );
            assert_eq!(
                column::<Utf8ViewArray>(&batch, 3).unwrap().get(0),
                Some(code)
            );
            assert_eq!(column::<Utf8ViewArray>(&batch, 6).unwrap().get(0), raw);
        }
        assert!(events.read_batch(1).unwrap().is_none());
    }
}

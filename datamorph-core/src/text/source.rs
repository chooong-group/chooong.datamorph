//! Typed source batches and field-level diagnostics for logical text records.

use std::{borrow::Cow, fmt, io::BufRead};

use polars_arrow::array::StructArray;

use super::nested::{FieldPolicy, compatible_number, compatible_numbers};
use super::{
    Column, ColumnType, FlatTextError, JsonCellOptions, NdjsonOptions, Value, ValueSlots, Values,
    append_row, finish_batch, validate_batch_limits, validate_record_limit,
};
use crate::{
    config::{CsvDialect, TextSchema},
    csv::{CsvEncoding, CsvError, CsvReader, CsvRecord},
    json_record::{self, JsonDecodeError, JsonErrorKind, JsonValue},
    ndjson::{NdjsonError, NdjsonLines},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceIssue {
    pub record_index: u64,
    pub column: usize,
}

impl SourceIssue {
    pub const CODE: &str = "SOURCE_VALUE_INVALID";
}

#[derive(Debug)]
pub enum TextSourceError {
    Csv {
        index: Option<u64>,
        cause: CsvError,
    },
    Ndjson {
        index: u64,
        cause: NdjsonError,
    },
    Json {
        index: u64,
        column: Option<usize>,
        cause: JsonDecodeError,
    },
    ExpectedObject(u64),
    UnknownKey(u64),
    Value(SourceIssue),
    ExpandedRecord(u64),
    Compatibility(u64),
    Batch(FlatTextError),
}

impl From<FlatTextError> for TextSourceError {
    fn from(error: FlatTextError) -> Self {
        Self::Batch(error)
    }
}

impl fmt::Display for TextSourceError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Csv { cause, .. } => fmt::Display::fmt(cause, formatter),
            Self::Ndjson { cause, .. } => fmt::Display::fmt(cause, formatter),
            Self::Json { cause, .. } => fmt::Display::fmt(cause, formatter),
            Self::ExpectedObject(_) => formatter.write_str("expected one JSON object per line"),
            Self::UnknownKey(_) => formatter.write_str("unknown key"),
            Self::Value(issue) => write!(
                formatter,
                "record {}, column {}: value does not match the declared type",
                issue.record_index + 1,
                issue.column
            ),
            Self::ExpandedRecord(index) => write!(
                formatter,
                "record {} exceeds the native Arrow batch capacity",
                index + 1
            ),
            Self::Compatibility(index) => write!(
                formatter,
                "record {} needs the compatibility decoder",
                index + 1
            ),
            Self::Batch(error) => fmt::Display::fmt(error, formatter),
        }
    }
}

impl std::error::Error for TextSourceError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueErrors {
    Abort,
    RejectRow,
}

pub struct CsvSourceOptions {
    pub dialect: CsvDialect,
    pub encoding: CsvEncoding,
    pub json: Option<JsonCellOptions>,
}

#[derive(Clone, Copy, Default)]
pub struct SourcePosition {
    pub offset: u64,
    pub index: u64,
}

enum Record {
    Csv(CsvRecord),
    Ndjson(String, usize),
}

impl Record {
    fn bytes(&self) -> usize {
        match self {
            Self::Csv(record) => record.bytes,
            Self::Ndjson(_, bytes) => *bytes,
        }
    }
}

enum Input<R> {
    Csv(CsvReader<R>, Option<JsonCellOptions>),
    Ndjson(NdjsonLines<R>, NdjsonOptions),
}

pub struct SourceBatch {
    pub rows: StructArray,
    pub issues: Vec<SourceIssue>,
}

pub struct TextSource<R> {
    input: Input<R>,
    columns: Vec<Column>,
    pending: Option<Record>,
    limit: usize,
    offset: u64,
    index: u64,
    finished: bool,
    on_value_error: ValueErrors,
}

impl<R: BufRead> TextSource<R> {
    /// The caller positions a resumed input at the supplied logical record boundary.
    pub fn csv(
        input: R,
        schema: TextSchema<ColumnType>,
        options: CsvSourceOptions,
        limit: usize,
        on_value_error: ValueErrors,
        position: SourcePosition,
    ) -> Result<Self, TextSourceError> {
        let CsvSourceOptions {
            dialect,
            encoding,
            json,
        } = options;
        validate_record_limit(limit)?;
        let columns = source_columns(schema);
        if json.is_none() && columns.iter().any(|column| column.kind.is_nested()) {
            return Err(FlatTextError::InvalidSchemaOrRecordLimit.into());
        }
        let SourcePosition { offset, index } = position;
        let names = columns.iter().map(|column| column.name.clone()).collect();
        let mut reader = CsvReader::new(input, dialect, encoding, names, limit);
        let mut finished = false;
        let mut start = offset;
        if offset == 0 {
            match reader
                .read_header_bytes()
                .map_err(|cause| TextSourceError::Csv { index: None, cause })?
            {
                Some(header) => start = header as u64,
                None => finished = true,
            }
        }
        Ok(Self {
            input: Input::Csv(reader, json),
            columns,
            pending: None,
            limit,
            offset: start,
            index,
            finished,
            on_value_error,
        })
    }

    pub fn ndjson(
        input: R,
        schema: TextSchema<ColumnType>,
        options: NdjsonOptions,
        limit: usize,
        on_value_error: ValueErrors,
        position: SourcePosition,
    ) -> Result<Self, TextSourceError> {
        validate_record_limit(limit)?;
        let SourcePosition { offset, index } = position;
        let reader = NdjsonLines::new(input, offset == 0, limit);
        Ok(Self {
            input: Input::Ndjson(reader, options),
            columns: source_columns(schema),
            pending: None,
            limit,
            offset,
            index,
            finished: false,
            on_value_error,
        })
    }

    pub fn position(&self) -> SourcePosition {
        SourcePosition {
            offset: self.offset,
            index: self.index,
        }
    }

    pub fn read_batch(
        &mut self,
        rows: usize,
        bytes: usize,
    ) -> Result<Option<SourceBatch>, TextSourceError> {
        validate_batch_limits(rows, bytes, self.limit)?;
        let result = self.read_validated(rows, bytes);
        if result.is_err() {
            self.finished = true;
        }
        result
    }

    fn read_validated(
        &mut self,
        rows: usize,
        bytes: usize,
    ) -> Result<Option<SourceBatch>, TextSourceError> {
        if self.finished {
            return Ok(None);
        }
        let mut values: Vec<_> = self
            .columns
            .iter()
            .map(|column| Values::new(&column.kind))
            .collect();
        let mut slots = ValueSlots::new(true);
        let mut issues = Vec::new();
        let (mut count, mut size) = (0, 0);
        while count < rows {
            let Some(record) = self.next_record()? else {
                self.finished = true;
                break;
            };
            let length = record.bytes();
            if count > 0 && size + length > bytes {
                self.pending = Some(record);
                break;
            }
            let parsed = self.parse_record(&record)?;
            let mut row = Vec::with_capacity(parsed.len());
            let mut row_issues = Vec::new();
            for (column, cell) in parsed.into_iter().enumerate() {
                if let Some(value) = cell {
                    row.push(value);
                } else {
                    let issue = SourceIssue {
                        record_index: self.index,
                        column,
                    };
                    if self.on_value_error == ValueErrors::Abort {
                        return Err(TextSourceError::Value(issue));
                    }
                    row_issues.push(issue);
                    row.push(Value::Null);
                }
            }
            if !slots.admit(&self.columns, &row) {
                if count == 0 {
                    return Err(TextSourceError::ExpandedRecord(self.index));
                }
                self.pending = Some(record);
                break;
            }
            append_row(&mut values, row);
            issues.extend(row_issues);
            count += 1;
            size += length;
            self.offset += length as u64;
            self.index += 1;
        }
        Ok(finish_batch(&self.columns, values, count)?.map(|rows| SourceBatch { rows, issues }))
    }

    fn next_record(&mut self) -> Result<Option<Record>, TextSourceError> {
        if let Some(record) = self.pending.take() {
            return Ok(Some(record));
        }
        match &mut self.input {
            Input::Csv(reader, _) => reader
                .read_record()
                .map(|record| record.map(Record::Csv))
                .map_err(|cause| TextSourceError::Csv {
                    index: Some(self.index),
                    cause,
                }),
            Input::Ndjson(reader, _) => reader
                .read()
                .map(|record| record.map(|line| Record::Ndjson(line.data.to_owned(), line.bytes)))
                .map_err(|cause| TextSourceError::Ndjson {
                    index: self.index,
                    cause,
                }),
        }
    }

    fn parse_record<'a>(
        &self,
        record: &'a Record,
    ) -> Result<Vec<Option<Value<'a>>>, TextSourceError> {
        match (&self.input, record) {
            (Input::Csv(_, json), Record::Csv(record)) => self
                .columns
                .iter()
                .zip(&record.values)
                .enumerate()
                .map(|(index, (column, value))| {
                    let Some(cell) = value.as_deref() else {
                        return Ok(Some(Value::Null));
                    };
                    if column.kind.is_nested() {
                        let limits = json.expect("nested CSV source requires JSON options");
                        match json_record::decode(cell, limits.max_depth, limits.max_nodes) {
                            Ok(value) if !compatible_numbers(&value) => {
                                Err(TextSourceError::Compatibility(self.index))
                            }
                            Ok(value) => Ok(FieldPolicy::default().convert(&column.kind, value)),
                            Err(cause)
                                if matches!(
                                    cause.kind,
                                    JsonErrorKind::StructureLimit | JsonErrorKind::NativeDepth
                                ) =>
                            {
                                Err(TextSourceError::Json {
                                    index: self.index,
                                    column: Some(index),
                                    cause,
                                })
                            }
                            Err(_) => Ok(None),
                        }
                    } else {
                        if matches!(column.kind, ColumnType::Float32 | ColumnType::Float64)
                            && !compatible_number(cell)
                        {
                            return Err(TextSourceError::Compatibility(self.index));
                        }
                        Ok(column.kind.parse(Cow::Borrowed(cell), true))
                    }
                })
                .collect(),
            (Input::Ndjson(_, options), Record::Ndjson(line, _)) => {
                let value =
                    json_record::decode(line, options.limits.max_depth, options.limits.max_nodes)
                        .map_err(|cause| TextSourceError::Json {
                        index: self.index,
                        column: None,
                        cause,
                    })?;
                if !compatible_numbers(&value) {
                    return Err(TextSourceError::Compatibility(self.index));
                }
                let JsonValue::Object(mut object) = value else {
                    return Err(TextSourceError::ExpectedObject(self.index));
                };
                let policy = FieldPolicy {
                    missing_error: options.missing_fields_error,
                    ignore_unknown: options.ignore_unknown_fields,
                };
                let values = self
                    .columns
                    .iter()
                    .map(|column| policy.member(&mut object, &column.name, &column.kind))
                    .collect();
                if !options.ignore_unknown_fields && !object.is_empty() {
                    return Err(TextSourceError::UnknownKey(self.index));
                }
                Ok(values)
            }
            _ => unreachable!("record comes from the reader's input format"),
        }
    }
}

fn source_columns(schema: TextSchema<ColumnType>) -> Vec<Column> {
    schema
        .into_columns()
        .into_iter()
        .map(|(name, kind)| Column::new(name, kind, false))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    #[test]
    fn native_source_keeps_invalid_values_and_structural_failures_separate() {
        let schema = TextSchema::new(vec![
            ("quantity".into(), ColumnType::UInt8),
            ("ready".into(), ColumnType::Boolean),
        ])
        .unwrap();
        let data = b"{\"quantity\":7,\"ready\":true}\n{\"ready\":2,\"quantity\":256}\n{\"quantity\":0,\"extra\":true}\n";
        let options = NdjsonOptions {
            limits: JsonCellOptions {
                max_depth: 64,
                max_nodes: 100,
            },
            missing_fields_error: true,
            ignore_unknown_fields: false,
        };
        let mut reader = TextSource::ndjson(
            Cursor::new(data),
            schema,
            options,
            128,
            ValueErrors::RejectRow,
            SourcePosition::default(),
        )
        .unwrap();
        let first = reader.read_batch(2, 128).unwrap().unwrap();
        assert_eq!(first.rows.len(), 2);
        assert_eq!(
            first.issues,
            [
                SourceIssue {
                    record_index: 1,
                    column: 0
                },
                SourceIssue {
                    record_index: 1,
                    column: 1
                },
            ]
        );
        assert_eq!(first.rows.values()[0].null_count(), 1);
        assert_eq!(first.rows.values()[1].null_count(), 1);
        assert!(matches!(
            reader.read_batch(2, 128),
            Err(TextSourceError::UnknownKey(2))
        ));
    }
}

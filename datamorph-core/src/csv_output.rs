//! Write ordered Arrow string batches using the version 1 CSV wire format.

use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt;
use std::io::{self, Write};

use memchr::memchr_iter;
use polars_arrow::array::{Array, MutableBinaryViewArray, StructArray, Utf8Array, Utf8ViewArray};

use crate::config::CsvDialect;
use crate::csv::CsvEncoding;

pub enum CsvWriteError {
    Io(io::Error),
    InvalidBom,
    InvalidBatch,
    UnsafeNullMarker,
    DuplicateLabels,
    Unencodable {
        encoding: CsvEncoding,
        value: String,
    },
    NullCollision(usize),
    RecordLimit {
        size: usize,
        limit: usize,
        record_index: Option<u64>,
    },
}

impl fmt::Debug for CsvWriteError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, formatter)
    }
}

impl fmt::Display for CsvWriteError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => fmt::Display::fmt(error, formatter),
            Self::InvalidBom => formatter.write_str("a BOM requires UTF-8 CSV output"),
            Self::InvalidBatch => formatter.write_str("CSV output requires an Arrow string batch"),
            Self::UnsafeNullMarker => {
                formatter.write_str("the CSV null marker starts with an unsafe spreadsheet prefix")
            }
            Self::DuplicateLabels => formatter
                .write_str("spreadsheet-safe CSV header contains duplicate names after escaping"),
            Self::Unencodable { encoding, .. } => {
                write!(
                    formatter,
                    "CSV text cannot be encoded as {}",
                    encoding.as_str()
                )
            }
            Self::NullCollision(column) => {
                write!(
                    formatter,
                    "CSV output column {column} collides with the null marker"
                )
            }
            Self::RecordLimit {
                size,
                limit,
                record_index,
            } => {
                write!(formatter, "CSV output ")?;
                match record_index {
                    Some(index) => write!(formatter, "record {}", index + 1)?,
                    None => formatter.write_str("header")?,
                }
                write!(
                    formatter,
                    ": serialized size {size} exceeds the limit of {limit} bytes"
                )
            }
        }
    }
}

impl std::error::Error for CsvWriteError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for CsvWriteError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

enum StringColumn<'a> {
    Views(&'a Utf8ViewArray),
    Wide(&'a Utf8Array<i64>),
    Narrow(&'a Utf8Array<i32>),
    Escaped(Utf8ViewArray),
}

impl<'a> StringColumn<'a> {
    fn from_array(array: &'a dyn Array) -> Result<Self, CsvWriteError> {
        let array = array.as_any();
        if let Some(array) = array.downcast_ref::<Utf8ViewArray>() {
            Ok(Self::Views(array))
        } else if let Some(array) = array.downcast_ref::<Utf8Array<i64>>() {
            Ok(Self::Wide(array))
        } else if let Some(array) = array.downcast_ref::<Utf8Array<i32>>() {
            Ok(Self::Narrow(array))
        } else {
            Err(CsvWriteError::InvalidBatch)
        }
    }

    fn get(&self, index: usize) -> Option<&str> {
        match self {
            Self::Views(array) => array.get(index),
            Self::Wide(array) => array.get(index),
            Self::Narrow(array) => array.get(index),
            Self::Escaped(array) => array.get(index),
        }
    }

    fn escape(self, rows: usize) -> Self {
        if !(0..rows).any(|row| self.get(row).is_some_and(needs_spreadsheet_escape)) {
            return self;
        }
        let mut values = MutableBinaryViewArray::new();
        for row in 0..rows {
            if let Some(value) = self.get(row) {
                values.push_value(escape_spreadsheet(value));
            } else {
                values.push_null();
            }
        }
        Self::Escaped(Utf8ViewArray::from(values))
    }
}

#[derive(Clone)]
pub struct CsvOutputFormat {
    pub dialect: CsvDialect,
    pub encoding: CsvEncoding,
    pub bom: bool,
    pub spreadsheet_safe: bool,
}

pub struct CsvOutputColumn {
    pub name: String,
    pub is_string: bool,
}

const SPREADSHEET_PREFIX: &str = "text: ";

pub fn needs_spreadsheet_escape(value: &str) -> bool {
    for character in value.chars() {
        if matches!(
            character,
            '-' | '=' | '+' | '@' | '＝' | '＋' | '－' | '＠' | '\u{0}'..='\u{1f}' | '\u{7f}'
        ) {
            return true;
        }
        if !character.is_whitespace() {
            break;
        }
    }
    false
}

fn escape_spreadsheet(value: &str) -> Cow<'_, str> {
    if needs_spreadsheet_escape(value) {
        Cow::Owned(format!("{SPREADSHEET_PREFIX}{value}"))
    } else {
        Cow::Borrowed(value)
    }
}

pub struct CsvWriter<W> {
    output: W,
    dialect: CsvDialect,
    encoding: CsvEncoding,
    null_bytes: Vec<u8>,
    width: usize,
    limit: usize,
    rows: u64,
    record: Vec<u8>,
    escape_columns: Vec<usize>,
}

impl<W: Write> CsvWriter<W> {
    pub fn new(
        mut output: W,
        columns: &[CsvOutputColumn],
        format: CsvOutputFormat,
        limit: usize,
    ) -> Result<Self, CsvWriteError> {
        const BOM: &[u8] = b"\xef\xbb\xbf";
        let CsvOutputFormat {
            dialect,
            encoding,
            bom,
            spreadsheet_safe,
        } = format;
        if bom && encoding != CsvEncoding::Utf8 {
            return Err(CsvWriteError::InvalidBom);
        }
        let names: Vec<_> = if spreadsheet_safe {
            if needs_spreadsheet_escape(dialect.null_marker()) {
                return Err(CsvWriteError::UnsafeNullMarker);
            }
            let names: Vec<_> = columns
                .iter()
                .map(|column| escape_spreadsheet(&column.name))
                .collect();
            let unique: HashSet<_> = names.iter().collect();
            if names.len() != unique.len() {
                return Err(CsvWriteError::DuplicateLabels);
            }
            names
        } else {
            columns
                .iter()
                .map(|column| Cow::Borrowed(column.name.as_str()))
                .collect()
        };
        let size = names
            .iter()
            .try_fold(record_overhead(names.len()), |size, name| {
                payload_bytes(encoding, name).map(|payload| size.saturating_add(payload))
            })?;
        check_size(
            size.saturating_add(if bom { BOM.len() } else { 0 }),
            limit,
            None,
        )?;
        if bom {
            output.write_all(BOM)?;
        }
        let delimiter = dialect.delimiter() as u8;
        let mut record = Vec::new();
        for (index, name) in names.iter().enumerate() {
            let field = encoding
                .encode(name)
                .map_err(|_| unencodable(encoding, name))?;
            write_field(&mut record, (index != 0).then_some(delimiter), &field);
        }
        record.extend_from_slice(b"\r\n");
        output.write_all(&record)?;
        let marker = dialect.null_marker();
        let null_bytes = encoding
            .encode(marker)
            .map_err(|_| unencodable(encoding, marker))?
            .into_owned();
        let escape_columns = if spreadsheet_safe {
            columns
                .iter()
                .enumerate()
                .filter_map(|(index, column)| column.is_string.then_some(index))
                .collect()
        } else {
            Vec::new()
        };
        Ok(Self {
            output,
            dialect,
            encoding,
            null_bytes,
            width: names.len(),
            limit,
            rows: 0,
            record,
            escape_columns,
        })
    }

    pub fn write_batch(&mut self, batch: &StructArray) -> Result<(), CsvWriteError> {
        if batch.fields().len() != self.width || batch.null_count() != 0 {
            return Err(CsvWriteError::InvalidBatch);
        }
        let mut columns = batch
            .values()
            .iter()
            .map(|array| StringColumn::from_array(array.as_ref()))
            .collect::<Result<Vec<_>, _>>()?;
        for &index in &self.escape_columns {
            let original = StringColumn::from_array(batch.values()[index].as_ref())?;
            columns[index] = original.escape(batch.len());
        }
        let marker = Some(self.dialect.null_marker());
        for (index, column) in columns.iter().enumerate() {
            if (0..batch.len()).any(|row| column.get(row) == marker) {
                return Err(CsvWriteError::NullCollision(index));
            }
        }

        // Validate encoding in column order before reporting an oversized record.
        let mut sizes = vec![record_overhead(columns.len()); batch.len()];
        for column in &columns {
            for (row, size) in sizes.iter_mut().enumerate() {
                let payload = match column.get(row) {
                    Some(value) => payload_bytes(self.encoding, value)?,
                    None => self.null_bytes.len(),
                };
                *size = size.saturating_add(payload);
            }
        }
        if let Some(row) = sizes.iter().position(|&size| size > self.limit) {
            check_size(sizes[row], self.limit, Some(self.rows + row as u64))?;
        }

        let delimiter = self.dialect.delimiter() as u8;
        for (row, size) in sizes.into_iter().enumerate() {
            self.record.clear();
            self.record.reserve(size);
            for (index, column) in columns.iter().enumerate() {
                let delimiter = (index != 0).then_some(delimiter);
                match column.get(row) {
                    Some(value) if self.encoding == CsvEncoding::Utf8 => {
                        write_field(&mut self.record, delimiter, value.as_bytes());
                    }
                    Some(value) => {
                        let field = self
                            .encoding
                            .encode(value)
                            .map_err(|_| unencodable(self.encoding, value))?;
                        write_field(&mut self.record, delimiter, &field);
                    }
                    None => write_field(&mut self.record, delimiter, &self.null_bytes),
                }
            }
            self.record.extend_from_slice(b"\r\n");
            self.output.write_all(&self.record)?;
            self.rows += 1;
        }
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<W> {
        self.output.flush()?;
        Ok(self.output)
    }
}

fn record_overhead(width: usize) -> usize {
    // Two quotes per field, separators between fields and the CRLF terminator.
    width.saturating_mul(3).saturating_add(1).max(2)
}

fn check_size(size: usize, limit: usize, record_index: Option<u64>) -> Result<(), CsvWriteError> {
    if size > limit {
        return Err(CsvWriteError::RecordLimit {
            size,
            limit,
            record_index,
        });
    }
    Ok(())
}

fn unencodable(encoding: CsvEncoding, value: &str) -> CsvWriteError {
    CsvWriteError::Unencodable {
        encoding,
        value: value.to_owned(),
    }
}

fn payload_bytes(encoding: CsvEncoding, value: &str) -> Result<usize, CsvWriteError> {
    encoding
        .quoted_payload_bytes(value)
        .map_err(|_| unencodable(encoding, value))
}

fn write_field(output: &mut Vec<u8>, delimiter: Option<u8>, field: &[u8]) {
    if let Some(delimiter) = delimiter {
        output.push(delimiter);
    }
    output.push(b'"');
    let mut start = 0;
    for quote in memchr_iter(b'"', field) {
        output.extend_from_slice(&field[start..=quote]);
        output.push(b'"');
        start = quote + 1;
    }
    output.extend_from_slice(&field[start..]);
    output.push(b'"');
}

#[cfg(test)]
mod tests {
    use polars_arrow::datatypes::{ArrowDataType, Field};

    use super::*;

    #[test]
    fn writes_encoded_rows_and_rejects_an_oversized_batch_before_writing() {
        let columns = [CsvOutputColumn {
            name: "note".to_owned(),
            is_string: true,
        }];
        let dialect = CsvDialect::new(';', "NULL".to_owned()).unwrap();
        let mut writer = CsvWriter::new(
            Vec::new(),
            &columns,
            CsvOutputFormat {
                dialect,
                encoding: CsvEncoding::Windows1252,
                bom: false,
                spreadsheet_safe: false,
            },
            8,
        )
        .unwrap();
        let batch = |values: &[Option<&str>]| {
            let column = Utf8ViewArray::from_slice(values);
            let dtype = ArrowDataType::Struct(vec![Field::new(
                "note".into(),
                ArrowDataType::Utf8View,
                true,
            )]);
            StructArray::new(dtype, values.len(), vec![Box::new(column)], None)
        };
        writer.write_batch(&batch(&[Some("€\""), None])).unwrap();
        assert!(matches!(
            writer.write_batch(&batch(&[Some(""), Some("abcde")])),
            Err(CsvWriteError::RecordLimit {
                size: 9,
                limit: 8,
                record_index: Some(3)
            })
        ));
        assert_eq!(
            writer.finish().unwrap(),
            b"\"note\"\r\n\"\x80\"\"\"\r\n\"NULL\"\r\n"
        );
    }
}

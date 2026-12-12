//! Bounded native decoding for flat UTF-8 text batches.
//!
//! The Python reader owns the full format contract. The native reader returns
//! a byte offset at the first record outside its grammar. No partially
//! decoded record enters the Arrow batch.

use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::PathBuf;
use std::str;

use polars_arrow::array::{
    Array, MutableBinaryViewArray, MutablePrimitiveArray, PrimitiveArray, StructArray,
    Utf8ViewArray,
};
use polars_arrow::datatypes::{ArrowDataType, Field};
use polars_arrow::ffi::export_iterator;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyCapsule;

#[derive(Clone, Copy)]
enum Kind {
    String,
    Int64,
    UInt64,
}

impl Kind {
    fn dtype(self) -> ArrowDataType {
        match self {
            Self::String => ArrowDataType::Utf8View,
            Self::Int64 => ArrowDataType::Int64,
            Self::UInt64 => ArrowDataType::UInt64,
        }
    }

    fn parse(self, field: &str, csv: bool) -> Option<Value<'_>> {
        if matches!(self, Self::String) {
            return Some(Value::String(field));
        }
        let digits = field
            .strip_prefix('-')
            .or_else(|| if csv { field.strip_prefix('+') } else { None })
            .unwrap_or(field);
        if digits.is_empty()
            || digits.len() > 39
            || (!csv && digits.len() > 1 && digits.starts_with('0'))
            || !digits.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        match self {
            Self::Int64 => field.parse().ok().map(Value::Int64),
            Self::UInt64 => field.parse().ok().map(Value::UInt64),
            Self::String => unreachable!(),
        }
    }
}

struct Column {
    name: String,
    key: String,
    kind: Kind,
}

enum Value<'a> {
    Null,
    String(&'a str),
    Int64(i64),
    UInt64(u64),
}

enum Values {
    String(MutableBinaryViewArray<str>),
    Int64(MutablePrimitiveArray<i64>),
    UInt64(MutablePrimitiveArray<u64>),
}

impl Values {
    fn new(kind: Kind) -> Self {
        match kind {
            Kind::String => Self::String(MutableBinaryViewArray::new()),
            Kind::Int64 => Self::Int64(MutablePrimitiveArray::new()),
            Kind::UInt64 => Self::UInt64(MutablePrimitiveArray::new()),
        }
    }

    fn push(&mut self, value: Value<'_>) {
        match (self, value) {
            (Self::String(values), Value::String(value)) => values.push_value(value),
            (Self::String(values), Value::Null) => values.push_null(),
            (Self::Int64(values), Value::Int64(value)) => values.push(Some(value)),
            (Self::Int64(values), Value::Null) => values.push(None),
            (Self::UInt64(values), Value::UInt64(value)) => values.push(Some(value)),
            (Self::UInt64(values), Value::Null) => values.push(None),
            _ => unreachable!("value and builder are selected by the same column"),
        }
    }

    fn finish(self) -> Box<dyn Array> {
        match self {
            Self::String(values) => Box::new(Utf8ViewArray::from(values)),
            Self::Int64(values) => Box::new(PrimitiveArray::from(values)),
            Self::UInt64(values) => Box::new(PrimitiveArray::from(values)),
        }
    }
}

enum Format {
    Csv { delimiter: char, null: String },
    Ndjson,
}

impl Format {
    fn parse<'a>(&self, line: &'a str, columns: &[Column], row: &mut Vec<Value<'a>>) -> Option<()> {
        match self {
            Self::Csv { delimiter, null } => {
                let line = csv_line(line)?;
                let mut fields = line.split(*delimiter);
                for column in columns {
                    let field = csv_field(fields.next()?)?;
                    row.push(if field == null {
                        Value::Null
                    } else {
                        column.kind.parse(field, true)?
                    });
                }
                fields.next().is_none().then_some(())
            }
            Self::Ndjson => {
                let mut rest = json_space(line).strip_prefix('{')?;
                for (index, column) in columns.iter().enumerate() {
                    if index > 0 {
                        rest = json_space(rest).strip_prefix(',')?;
                    }
                    rest = json_space(rest).strip_prefix(&column.key)?;
                    rest = json_space(json_space(rest).strip_prefix(':')?);
                    let (value, tail) = json_value(rest, column.kind)?;
                    row.push(value);
                    rest = tail;
                }
                let tail = json_space(rest).strip_prefix('}')?;
                json_space(tail).is_empty().then_some(())
            }
        }
    }
}

fn csv_line(line: &str) -> Option<&str> {
    let line = line.strip_suffix('\n').unwrap_or(line);
    let line = line.strip_suffix('\r').unwrap_or(line);
    (!line.contains('\r')).then_some(line)
}

fn csv_field(field: &str) -> Option<&str> {
    let field = if let Some(quoted) = field.strip_prefix('"') {
        quoted.strip_suffix('"')?
    } else {
        field
    };
    (!field.contains('"')).then_some(field)
}

fn json_space(data: &str) -> &str {
    data.trim_start_matches([' ', '\t', '\n', '\r'])
}

fn json_value(data: &str, kind: Kind) -> Option<(Value<'_>, &str)> {
    if let Some(tail) = data.strip_prefix("null") {
        return Some((Value::Null, tail));
    }
    if matches!(kind, Kind::String) {
        let body = data.strip_prefix('"')?;
        let end = body.find(['"', '\\'])?;
        let (value, tail) = body.split_at(end);
        if !value.bytes().any(|b| b < 0x20) {
            return Some((Value::String(value), tail.strip_prefix('"')?));
        }
        return None;
    }
    let end = data
        .find(|c: char| !c.is_ascii_digit() && c != '-')
        .unwrap_or(data.len());
    let (value, tail) = data.split_at(end);
    Some((kind.parse(value, false)?, tail))
}

#[pyclass(module = "chooong.datamorph.rust", frozen, from_py_object)]
#[derive(Clone)]
pub struct TextBatch(StructArray);

#[pymethods]
impl TextBatch {
    #[pyo3(signature = (_requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        _requested_schema: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let field = Field::new("".into(), self.0.dtype().clone(), false);
        let array: Box<dyn Array> = Box::new(self.0.clone());
        let stream = export_iterator(Box::new(std::iter::once(Ok(array))), field);
        PyCapsule::new_with_value(py, stream, c"arrow_array_stream")
    }
}

#[pyclass(module = "chooong.datamorph.rust")]
pub struct FlatTextReader {
    file: BufReader<File>,
    columns: Vec<Column>,
    format: Format,
    buffer: Vec<u8>,
    limit: usize,
    offset: u64,
    resume: bool,
}

#[pymethods]
impl FlatTextReader {
    #[new]
    fn new(
        path: PathBuf,
        schema: Vec<(String, String)>,
        limit: usize,
        csv: Option<(char, String)>,
    ) -> PyResult<Self> {
        let columns = schema
            .into_iter()
            .map(|(name, dtype)| {
                let kind = match dtype.as_str() {
                    "String" => Kind::String,
                    "Int64" => Kind::Int64,
                    "UInt64" => Kind::UInt64,
                    _ => return Err(PyValueError::new_err("unsupported flat text type")),
                };
                let key = format!("\"{name}\"");
                Ok(Column { name, key, kind })
            })
            .collect::<PyResult<Vec<_>>>()?;
        if columns.is_empty() || limit == 0 || limit > 8 * 1024 * 1024 {
            return Err(PyValueError::new_err(
                "invalid flat text schema or record limit",
            ));
        }
        let file = BufReader::with_capacity(64 * 1024, File::open(path)?);
        let format = match csv {
            Some((delimiter, null)) => Format::Csv { delimiter, null },
            None => Format::Ndjson,
        };
        let mut reader = Self {
            file,
            columns,
            format,
            buffer: Vec::new(),
            limit,
            offset: 0,
            resume: false,
        };
        reader.header()?;
        Ok(reader)
    }

    #[getter]
    fn resume_offset(&self) -> Option<u64> {
        self.resume.then_some(self.offset)
    }

    fn read(&mut self, py: Python<'_>, rows: usize, bytes: usize) -> PyResult<Option<TextBatch>> {
        if rows == 0 || rows > 8192 || bytes < self.limit || bytes > 16 * 1024 * 1024 {
            return Err(PyValueError::new_err("invalid flat text batch limit"));
        }
        py.detach(|| self.read_batch(rows, bytes))
    }
}

impl FlatTextReader {
    fn read_line(&mut self) -> std::io::Result<()> {
        self.file
            .by_ref()
            .take(self.limit as u64 + 1)
            .read_until(b'\n', &mut self.buffer)?;
        Ok(())
    }

    fn header(&mut self) -> std::io::Result<()> {
        let Format::Csv { .. } = self.format else {
            return Ok(());
        };
        self.read_line()?;
        let Format::Csv { delimiter, .. } = self.format else {
            unreachable!();
        };
        if self.buffer.is_empty() {
            return Ok(());
        }
        if self.buffer.len() <= self.limit
            && !self.buffer.starts_with(b"\xef\xbb\xbf")
            && let Some(line) = str::from_utf8(&self.buffer).ok().and_then(csv_line)
            && line
                .split(delimiter)
                .map(csv_field)
                .eq(self.columns.iter().map(|column| Some(column.name.as_str())))
        {
            self.offset += self.buffer.len() as u64;
        } else {
            self.resume = true;
        }
        self.buffer.clear();
        Ok(())
    }

    fn read_batch(&mut self, rows: usize, bytes: usize) -> PyResult<Option<TextBatch>> {
        if self.resume {
            return Ok(None);
        }
        let mut builders: Vec<_> = self
            .columns
            .iter()
            .map(|column| Values::new(column.kind))
            .collect();
        let mut count = 0;
        let mut size = 0;
        while count < rows {
            if self.buffer.is_empty() {
                self.read_line()?;
            }
            let length = self.buffer.len();
            if length == 0 || (count > 0 && size + length > bytes) {
                break;
            }
            if length > self.limit || !self.append(&mut builders) {
                self.resume = true;
                break;
            }
            self.offset += length as u64;
            count += 1;
            size += length;
            self.buffer.clear();
        }
        if count == 0 {
            return Ok(None);
        }
        let fields = self
            .columns
            .iter()
            .map(|col| Field::new(col.name.as_str().into(), col.kind.dtype(), true))
            .collect();
        let arrays = builders.into_iter().map(Values::finish).collect();
        StructArray::try_new(ArrowDataType::Struct(fields), count, arrays, None)
            .map(TextBatch)
            .map(Some)
            .map_err(|error| PyRuntimeError::new_err(error.to_string()))
    }

    fn append(&self, builders: &mut [Values]) -> bool {
        let Ok(line) = str::from_utf8(&self.buffer) else {
            return false;
        };
        let mut row = Vec::with_capacity(builders.len());
        if self.format.parse(line, &self.columns, &mut row).is_none() {
            return false;
        }
        for (builder, value) in builders.iter_mut().zip(row) {
            builder.push(value);
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flat_json_requires_complete_ordered_objects_and_integer_tokens() {
        let columns = [Column {
            name: "value".into(),
            key: "\"value\"".into(),
            kind: Kind::Int64,
        }];
        let mut row = Vec::new();
        assert!(
            Format::Ndjson
                .parse(" {\"value\": -9223372036854775808}\n", &columns, &mut row)
                .is_some()
        );
        assert!(matches!(row.as_slice(), [Value::Int64(i64::MIN)]));
        for invalid in [
            "{\"value\":-9223372036854775809}",
            "{\"value\":01}",
            "{\"value\":1.0}",
            "{\"value\":1,\"value\":2}",
            "{\"spare\":0,\"value\":1}",
        ] {
            row.clear();
            assert!(Format::Ndjson.parse(invalid, &columns, &mut row).is_none());
        }
    }
}

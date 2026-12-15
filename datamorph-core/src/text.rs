//! Bounded native decoding for flat UTF-8 text batches.
//!
//! Return a byte offset at the first record that needs the general-purpose
//! decoder. Emit only complete records in each Arrow batch.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::fs::File;
use std::io::{self, BufReader, Seek, SeekFrom};
use std::path::Path;
use std::str::{self, FromStr};

use memchr::memchr2;
use polars_arrow::array::{
    Array, BinaryViewArray, BooleanArray, MutableBinaryViewArray, MutableBooleanArray,
    MutablePrimitiveArray, NullArray, PrimitiveArray, StructArray, Utf8ViewArray,
};
use polars_arrow::datatypes::{ArrowDataType, Field, TimeUnit as ArrowTimeUnit};

use crate::config::{CsvDialect, TextSchema};
use crate::csv::{CsvEncoding, CsvError, CsvReader, CsvRecord};
use crate::dtypes::{Dtype, Scalar, TimeUnit};
use crate::ndjson::read_bounded_line;
use crate::numeric_text::{FixedPoint, NumberSyntax, finite_float, integer_form, narrow_float};
use crate::parquet::ROW_GROUP_ROWS;
use crate::scalar_text::{decode_binary, parse_boolean};
use crate::temporal::{OffsetPolicy, parse_date, parse_time, parse_timestamp};

pub const MAX_TEXT_RECORD_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_TEXT_BATCH_BYTES: usize = 2 * MAX_TEXT_RECORD_BYTES;
pub(crate) const TEXT_BUFFER_BYTES: usize = 64 * 1024;

#[derive(Clone)]
pub enum ColumnType {
    String,
    Int8,
    Int16,
    Int32,
    Int64,
    Int128,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    UInt128,
    Float32,
    Float64,
    Boolean,
    Date,
    Time,
    Datetime(TimeUnit, Option<String>),
    Duration(TimeUnit),
    Decimal { precision: u8, scale: u8 },
    Binary,
    Null,
}

impl ColumnType {
    pub fn from_name(name: &str) -> Option<Self> {
        match name.parse().ok()? {
            Dtype::Scalar(Scalar::String) => Some(Self::String),
            Dtype::Scalar(Scalar::Int8) => Some(Self::Int8),
            Dtype::Scalar(Scalar::Int16) => Some(Self::Int16),
            Dtype::Scalar(Scalar::Int32) => Some(Self::Int32),
            Dtype::Scalar(Scalar::Int64) => Some(Self::Int64),
            Dtype::Scalar(Scalar::UInt64) => Some(Self::UInt64),
            Dtype::Scalar(Scalar::Int128) => Some(Self::Int128),
            Dtype::Scalar(Scalar::UInt8) => Some(Self::UInt8),
            Dtype::Scalar(Scalar::UInt16) => Some(Self::UInt16),
            Dtype::Scalar(Scalar::UInt32) => Some(Self::UInt32),
            Dtype::Scalar(Scalar::UInt128) => Some(Self::UInt128),
            Dtype::Scalar(Scalar::Float32) => Some(Self::Float32),
            Dtype::Scalar(Scalar::Float64) => Some(Self::Float64),
            Dtype::Scalar(Scalar::Boolean) => Some(Self::Boolean),
            Dtype::Scalar(Scalar::Date) => Some(Self::Date),
            Dtype::Scalar(Scalar::Time) => Some(Self::Time),
            Dtype::Scalar(Scalar::Binary) => Some(Self::Binary),
            Dtype::Scalar(Scalar::Null) => Some(Self::Null),
            Dtype::Datetime { unit, zone } => Some(Self::Datetime(unit, zone)),
            Dtype::Duration(unit) => Some(Self::Duration(unit)),
            Dtype::Decimal { precision, scale } => Some(Self::Decimal { precision, scale }),
            _ => None,
        }
    }

    fn dtype(&self) -> ArrowDataType {
        match self {
            Self::String => ArrowDataType::Utf8View,
            Self::Int8 => ArrowDataType::Int8,
            Self::Int16 => ArrowDataType::Int16,
            Self::Int32 => ArrowDataType::Int32,
            Self::Int64 => ArrowDataType::Int64,
            Self::UInt64 => ArrowDataType::UInt64,
            Self::Int128 => ArrowDataType::Int128,
            Self::UInt8 => ArrowDataType::UInt8,
            Self::UInt16 => ArrowDataType::UInt16,
            Self::UInt32 => ArrowDataType::UInt32,
            Self::UInt128 => ArrowDataType::UInt128,
            Self::Float32 => ArrowDataType::Float32,
            Self::Float64 => ArrowDataType::Float64,
            Self::Boolean => ArrowDataType::Boolean,
            Self::Date => ArrowDataType::Date32,
            Self::Time => ArrowDataType::Time64(ArrowTimeUnit::Nanosecond),
            Self::Datetime(unit, zone) => {
                ArrowDataType::Timestamp(arrow_time_unit(*unit), zone.as_deref().map(Into::into))
            }
            Self::Duration(unit) => ArrowDataType::Duration(arrow_time_unit(*unit)),
            Self::Decimal { precision, scale } => {
                ArrowDataType::Decimal((*precision).into(), (*scale).into())
            }
            Self::Binary => ArrowDataType::BinaryView,
            Self::Null => ArrowDataType::Null,
        }
    }

    fn json_string_value(&self) -> bool {
        matches!(
            self,
            Self::String
                | Self::Date
                | Self::Time
                | Self::Datetime(..)
                | Self::Decimal { .. }
                | Self::Binary
        )
    }

    fn parse<'a>(&self, field: Cow<'a, str>, csv: bool) -> Option<Value<'a>> {
        let syntax = if csv {
            NumberSyntax::Csv
        } else {
            NumberSyntax::Json
        };
        match self {
            Self::Int8 => signed::<i8>(&field, syntax).map(|value| Value::Int64(value.into())),
            Self::Int16 => signed::<i16>(&field, syntax).map(|value| Value::Int64(value.into())),
            Self::Int32 => signed::<i32>(&field, syntax).map(|value| Value::Int64(value.into())),
            Self::Int64 | Self::Duration(_) => signed(&field, syntax).map(Value::Int64),
            Self::Int128 => signed(&field, syntax).map(Value::Int128),
            Self::UInt8 => unsigned::<u8>(&field, syntax).map(|value| Value::UInt64(value.into())),
            Self::UInt16 => {
                unsigned::<u16>(&field, syntax).map(|value| Value::UInt64(value.into()))
            }
            Self::UInt32 => {
                unsigned::<u32>(&field, syntax).map(|value| Value::UInt64(value.into()))
            }
            Self::UInt64 => unsigned(&field, syntax).map(Value::UInt64),
            Self::UInt128 => unsigned(&field, syntax).map(Value::UInt128),
            Self::Float32 => narrow_float(finite_float(&field, syntax)?).map(Value::Float32),
            Self::Float64 => finite_float(&field, syntax).map(Value::Float64),
            Self::Null => None,
            Self::String => Some(Value::String(field)),
            Self::Boolean => parse_boolean(&field).ok().map(Value::Boolean),
            Self::Date => {
                let days = i32::try_from(parse_date(&field).ok()?).ok()?;
                Some(Value::Date(days))
            }
            Self::Time => parse_time(&field).ok().map(Value::Int64),
            Self::Datetime(unit, zone) => {
                let policy = if zone.is_some() {
                    OffsetPolicy::Required
                } else {
                    OffsetPolicy::Forbidden
                };
                parse_timestamp(&field, *unit, policy)
                    .ok()
                    .map(Value::Int64)
            }
            Self::Decimal { precision, scale } => {
                FixedPoint::parse(&field, (*precision).into(), (*scale).into(), false)
                    .ok()?
                    .coefficient((*scale).into())
                    .map(Value::Int128)
            }
            Self::Binary => decode_binary(&field).ok().map(Value::Binary),
        }
    }
}

fn signed<T: FromStr>(text: &str, syntax: NumberSyntax) -> Option<T> {
    integer_form(text, syntax)
        .then(|| text.parse().ok())
        .flatten()
}

fn unsigned<T: FromStr + Default>(text: &str, syntax: NumberSyntax) -> Option<T> {
    if !integer_form(text, syntax) {
        return None;
    }
    if let Some(digits) = text.strip_prefix('-') {
        return digits.bytes().all(|digit| digit == b'0').then(T::default);
    }
    text.parse().ok()
}

fn arrow_time_unit(unit: TimeUnit) -> ArrowTimeUnit {
    match unit {
        TimeUnit::Milliseconds => ArrowTimeUnit::Millisecond,
        TimeUnit::Microseconds => ArrowTimeUnit::Microsecond,
        TimeUnit::Nanoseconds => ArrowTimeUnit::Nanosecond,
    }
}

struct Column {
    name: String,
    key: String,
    kind: ColumnType,
}

impl Column {
    fn new(name: String, kind: ColumnType, json: bool) -> Self {
        let key = if json {
            serde_json::to_string(&name).expect("JSON serialization of a string")
        } else {
            String::new()
        };
        Self { name, key, kind }
    }
}

enum Value<'a> {
    Missing,
    Null,
    String(Cow<'a, str>),
    Int64(i64),
    UInt64(u64),
    Int128(i128),
    UInt128(u128),
    Float32(f32),
    Float64(f64),
    Boolean(bool),
    Date(i32),
    Binary(Vec<u8>),
}

enum Values {
    String(MutableBinaryViewArray<str>),
    Int8(MutablePrimitiveArray<i8>),
    Int16(MutablePrimitiveArray<i16>),
    Int32(MutablePrimitiveArray<i32>),
    Int64(MutablePrimitiveArray<i64>, ArrowDataType),
    Int128(MutablePrimitiveArray<i128>, ArrowDataType),
    UInt8(MutablePrimitiveArray<u8>),
    UInt16(MutablePrimitiveArray<u16>),
    UInt32(MutablePrimitiveArray<u32>),
    UInt64(MutablePrimitiveArray<u64>),
    UInt128(MutablePrimitiveArray<u128>),
    Float32(MutablePrimitiveArray<f32>),
    Float64(MutablePrimitiveArray<f64>),
    Boolean(MutableBooleanArray),
    Date(MutablePrimitiveArray<i32>),
    Binary(MutableBinaryViewArray<[u8]>),
    Null(usize),
}

impl Values {
    fn new(kind: &ColumnType) -> Self {
        match kind {
            ColumnType::String => Self::String(MutableBinaryViewArray::new()),
            ColumnType::Int8 => Self::Int8(MutablePrimitiveArray::new()),
            ColumnType::Int16 => Self::Int16(MutablePrimitiveArray::new()),
            ColumnType::Int32 => Self::Int32(MutablePrimitiveArray::new()),
            ColumnType::Int64
            | ColumnType::Time
            | ColumnType::Datetime(..)
            | ColumnType::Duration(_) => Self::Int64(MutablePrimitiveArray::new(), kind.dtype()),
            ColumnType::UInt64 => Self::UInt64(MutablePrimitiveArray::new()),
            ColumnType::UInt8 => Self::UInt8(MutablePrimitiveArray::new()),
            ColumnType::UInt16 => Self::UInt16(MutablePrimitiveArray::new()),
            ColumnType::UInt32 => Self::UInt32(MutablePrimitiveArray::new()),
            ColumnType::Int128 | ColumnType::Decimal { .. } => {
                Self::Int128(MutablePrimitiveArray::new(), kind.dtype())
            }
            ColumnType::UInt128 => Self::UInt128(MutablePrimitiveArray::new()),
            ColumnType::Float32 => Self::Float32(MutablePrimitiveArray::new()),
            ColumnType::Float64 => Self::Float64(MutablePrimitiveArray::new()),
            ColumnType::Boolean => Self::Boolean(MutableBooleanArray::new()),
            ColumnType::Date => Self::Date(MutablePrimitiveArray::new()),
            ColumnType::Binary => Self::Binary(MutableBinaryViewArray::new()),
            ColumnType::Null => Self::Null(0),
        }
    }

    fn push(&mut self, value: Value<'_>) {
        match (self, value) {
            (Self::String(values), Value::String(value)) => values.push_value(value),
            (Self::String(values), Value::Null) => values.push_null(),
            (Self::Int8(values), value) => values.push(narrow_signed(value)),
            (Self::Int16(values), value) => values.push(narrow_signed(value)),
            (Self::Int32(values), value) => values.push(narrow_signed(value)),
            (Self::Int64(values, _), Value::Int64(value)) => values.push(Some(value)),
            (Self::Int64(values, _), Value::Null) => values.push(None),
            (Self::UInt64(values), Value::UInt64(value)) => values.push(Some(value)),
            (Self::UInt64(values), Value::Null) => values.push(None),
            (Self::UInt8(values), value) => values.push(narrow_unsigned(value)),
            (Self::UInt16(values), value) => values.push(narrow_unsigned(value)),
            (Self::UInt32(values), value) => values.push(narrow_unsigned(value)),
            (Self::Int128(values, _), Value::Int128(value)) => values.push(Some(value)),
            (Self::Int128(values, _), Value::Null) => values.push(None),
            (Self::UInt128(values), Value::UInt128(value)) => values.push(Some(value)),
            (Self::UInt128(values), Value::Null) => values.push(None),
            (Self::Float32(values), Value::Float32(value)) => values.push(Some(value)),
            (Self::Float32(values), Value::Null) => values.push(None),
            (Self::Float64(values), Value::Float64(value)) => values.push(Some(value)),
            (Self::Float64(values), Value::Null) => values.push(None),
            (Self::Boolean(values), Value::Boolean(value)) => values.push(Some(value)),
            (Self::Boolean(values), Value::Null) => values.push(None),
            (Self::Date(values), Value::Date(value)) => values.push(Some(value)),
            (Self::Date(values), Value::Null) => values.push(None),
            (Self::Binary(values), Value::Binary(value)) => values.push_value(&value),
            (Self::Binary(values), Value::Null) => values.push_null(),
            (Self::Null(count), Value::Null) => *count += 1,
            _ => unreachable!("value and builder are selected by the same column"),
        }
    }

    fn finish(self) -> Box<dyn Array> {
        match self {
            Self::String(values) => Box::new(Utf8ViewArray::from(values)),
            Self::Int8(values) => Box::new(PrimitiveArray::from(values)),
            Self::Int16(values) => Box::new(PrimitiveArray::from(values)),
            Self::Int32(values) => Box::new(PrimitiveArray::from(values)),
            Self::Int64(values, dtype) => Box::new(PrimitiveArray::from(values).to(dtype)),
            Self::UInt64(values) => Box::new(PrimitiveArray::from(values)),
            Self::UInt8(values) => Box::new(PrimitiveArray::from(values)),
            Self::UInt16(values) => Box::new(PrimitiveArray::from(values)),
            Self::UInt32(values) => Box::new(PrimitiveArray::from(values)),
            Self::Int128(values, dtype) => Box::new(PrimitiveArray::from(values).to(dtype)),
            Self::UInt128(values) => Box::new(PrimitiveArray::from(values)),
            Self::Float32(values) => Box::new(PrimitiveArray::from(values)),
            Self::Float64(values) => Box::new(PrimitiveArray::from(values)),
            Self::Boolean(values) => Box::new(BooleanArray::from(values)),
            Self::Date(values) => Box::new(PrimitiveArray::from(values).to(ArrowDataType::Date32)),
            Self::Binary(values) => Box::new(BinaryViewArray::from(values)),
            Self::Null(count) => Box::new(NullArray::new(ArrowDataType::Null, count)),
        }
    }
}

fn narrow_signed<T: TryFrom<i64>>(value: Value<'_>) -> Option<T> {
    match value {
        Value::Int64(value) => Some(T::try_from(value).ok().expect("validated signed width")),
        Value::Null => None,
        _ => unreachable!("value belongs to a signed column"),
    }
}

fn narrow_unsigned<T: TryFrom<u64>>(value: Value<'_>) -> Option<T> {
    match value {
        Value::UInt64(value) => Some(T::try_from(value).ok().expect("validated unsigned width")),
        Value::Null => None,
        _ => unreachable!("value belongs to an unsigned column"),
    }
}

pub enum Format {
    Csv(CsvDialect),
    Ndjson,
}

impl Format {
    fn parse<'a>(
        &self,
        line: &'a str,
        columns: &[Column],
        positions: &HashMap<String, usize>,
        row: &mut Vec<Value<'a>>,
    ) -> Option<()> {
        match self {
            Self::Csv(dialect) => {
                let line = csv_line(line)?;
                let mut fields = line.split(dialect.delimiter());
                for column in columns {
                    let field = csv_field(fields.next()?)?;
                    row.push(if field == dialect.null_marker() {
                        Value::Null
                    } else {
                        column.kind.parse(Cow::Borrowed(field), true)?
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
                    rest = json_space(rest);
                    let Some(after_key) = rest.strip_prefix(&column.key) else {
                        return reordered_json(rest, columns, positions, row);
                    };
                    let (value, tail) = json_member_value(after_key, &column.kind)?;
                    row.push(value);
                    rest = tail;
                }
                end_json_object(rest)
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

fn end_json_object(rest: &str) -> Option<()> {
    let tail = json_space(rest).strip_prefix('}')?;
    json_space(tail).is_empty().then_some(())
}

fn reordered_json<'a>(
    mut rest: &'a str,
    columns: &[Column],
    positions: &HashMap<String, usize>,
    row: &mut Vec<Value<'a>>,
) -> Option<()> {
    let offset = row.len();
    row.resize_with(columns.len(), || Value::Missing);
    for member in offset..columns.len() {
        if member > offset {
            rest = json_space(json_space(rest).strip_prefix(',')?);
        }
        let (key, tail) = json_string(rest)?;
        let &index = positions.get(key.as_ref())?;
        if !matches!(row[index], Value::Missing) {
            return None;
        }
        let (value, tail) = json_member_value(tail, &columns[index].kind)?;
        row[index] = value;
        rest = tail;
    }
    end_json_object(rest)
}

fn json_string(data: &str) -> Option<(Cow<'_, str>, &str)> {
    let body = data.strip_prefix('"')?;
    let index = memchr2(b'"', b'\\', body.as_bytes())?;
    let (value, tail) = body.split_at(index);
    if let Some(tail) = tail.strip_prefix('"') {
        return (!value.bytes().any(|byte| byte < 0x20)).then_some((Cow::Borrowed(value), tail));
    }
    // Let serde decode escapes and surrogate pairs. A surrogate without its
    // pair needs the general-purpose reader to preserve Python's field error.
    let mut stream = serde_json::Deserializer::from_str(data).into_iter::<String>();
    let value = stream.next()?.ok()?;
    Some((Cow::Owned(value), &data[stream.byte_offset()..]))
}

fn json_member_value<'a>(data: &'a str, kind: &ColumnType) -> Option<(Value<'a>, &'a str)> {
    json_value(json_space(json_space(data).strip_prefix(':')?), kind)
}

fn json_value<'a>(data: &'a str, kind: &ColumnType) -> Option<(Value<'a>, &'a str)> {
    if let Some(tail) = data.strip_prefix("null") {
        return Some((Value::Null, tail));
    }
    if kind.json_string_value() {
        let (value, tail) = json_string(data)?;
        return Some((kind.parse(value, false)?, tail));
    }
    if matches!(kind, ColumnType::Boolean) {
        let end = data
            .find(|character: char| !character.is_ascii_lowercase())
            .unwrap_or(data.len());
        let (value, tail) = data.split_at(end);
        return Some((kind.parse(Cow::Borrowed(value), false)?, tail));
    }
    let floating = matches!(kind, ColumnType::Float32 | ColumnType::Float64);
    let end = data
        .find(|c: char| {
            !(c.is_ascii_digit() || c == '-' || floating && matches!(c, '.' | '+' | 'e' | 'E'))
        })
        .unwrap_or(data.len());
    let (value, tail) = data.split_at(end);
    Some((kind.parse(Cow::Borrowed(value), false)?, tail))
}

#[derive(Debug)]
pub enum FlatTextError {
    InvalidSchemaOrRecordLimit,
    InvalidBatchLimit,
    Io(io::Error),
    InvalidArrowBatch(String),
}

impl fmt::Display for FlatTextError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidSchemaOrRecordLimit => {
                formatter.write_str("invalid flat text schema or record limit")
            }
            Self::InvalidBatchLimit => formatter.write_str("invalid flat text batch limit"),
            Self::Io(error) => fmt::Display::fmt(error, formatter),
            Self::InvalidArrowBatch(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for FlatTextError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for FlatTextError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// Bounded fast path for flat UTF-8 CSV and NDJSON.
pub struct FlatTextReader {
    file: BufReader<File>,
    columns: Vec<Column>,
    positions: HashMap<String, usize>,
    format: Format,
    buffer: Vec<u8>,
    limit: usize,
    offset: u64,
    resume: bool,
}

impl FlatTextReader {
    /// Open a trusted source path. Column names and dialect come from the compiled source schema.
    pub fn open(
        path: &Path,
        schema: TextSchema<ColumnType>,
        limit: usize,
        format: Format,
    ) -> Result<Self, FlatTextError> {
        validate_record_limit(limit)?;
        let json = matches!(format, Format::Ndjson);
        let columns: Vec<_> = schema
            .into_columns()
            .into_iter()
            .map(|(name, kind)| Column::new(name, kind, json))
            .collect();
        let positions = if json {
            columns
                .iter()
                .enumerate()
                .map(|(index, column)| (column.name.clone(), index))
                .collect()
        } else {
            HashMap::new()
        };
        let file = BufReader::with_capacity(TEXT_BUFFER_BYTES, File::open(path)?);
        let mut reader = Self {
            file,
            columns,
            positions,
            format,
            buffer: Vec::new(),
            limit,
            offset: 0,
            resume: false,
        };
        reader.header()?;
        Ok(reader)
    }

    /// Byte offset of the next record for the general-purpose decoder, if needed.
    pub fn resume_offset(&self) -> Option<u64> {
        self.resume.then_some(self.offset)
    }

    fn read_line(&mut self) -> std::io::Result<()> {
        read_bounded_line(&mut self.file, &mut self.buffer, self.limit)?;
        Ok(())
    }

    fn header(&mut self) -> std::io::Result<()> {
        let Format::Csv(dialect) = &self.format else {
            return Ok(());
        };
        let delimiter = dialect.delimiter();
        self.read_line()?;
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

    pub fn read_batch(
        &mut self,
        rows: usize,
        bytes: usize,
    ) -> Result<Option<StructArray>, FlatTextError> {
        validate_batch_limits(rows, bytes, self.limit)?;
        if self.resume {
            return Ok(None);
        }
        let mut builders: Vec<_> = self
            .columns
            .iter()
            .map(|column| Values::new(&column.kind))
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
        finish_batch(&self.columns, builders, count)
    }

    fn append(&self, builders: &mut [Values]) -> bool {
        let Ok(line) = str::from_utf8(&self.buffer) else {
            return false;
        };
        let mut row = Vec::with_capacity(builders.len());
        if self
            .format
            .parse(line, &self.columns, &self.positions, &mut row)
            .is_none()
        {
            return false;
        }
        for (builder, value) in builders.iter_mut().zip(row) {
            builder.push(value);
        }
        true
    }
}

/// Decode logical CSV records into Arrow, including legacy encodings and multiline fields.
pub struct CsvBatchReader {
    input: CsvReader<BufReader<File>>,
    columns: Vec<Column>,
    pending: Option<CsvRecord>,
    limit: usize,
    offset: u64,
    resume: bool,
}

impl CsvBatchReader {
    pub fn open(
        path: &Path,
        schema: TextSchema<ColumnType>,
        dialect: CsvDialect,
        encoding: CsvEncoding,
        limit: usize,
        offset: u64,
    ) -> Result<Self, FlatTextError> {
        validate_record_limit(limit)?;
        let mut file = File::open(path)?;
        file.seek(SeekFrom::Start(offset))?;
        let stream = BufReader::with_capacity(TEXT_BUFFER_BYTES, file);
        let columns: Vec<_> = schema
            .into_columns()
            .into_iter()
            .map(|(name, kind)| Column::new(name, kind, false))
            .collect();
        let names = columns.iter().map(|column| column.name.clone()).collect();
        let input = CsvReader::new(stream, dialect, encoding, names, limit);
        let mut reader = Self {
            columns,
            pending: None,
            offset,
            limit,
            resume: false,
            input,
        };
        if offset == 0 {
            match reader.input.read_header_bytes() {
                Ok(bytes) => reader.offset = bytes.unwrap_or_default() as u64,
                Err(CsvError::Io(error)) => return Err(error.into()),
                Err(_) => reader.resume = true,
            }
        }
        Ok(reader)
    }

    pub fn resume_offset(&self) -> Option<u64> {
        self.resume.then_some(self.offset)
    }

    pub fn read_batch(
        &mut self,
        rows: usize,
        bytes: usize,
    ) -> Result<Option<StructArray>, FlatTextError> {
        validate_batch_limits(rows, bytes, self.limit)?;
        if self.resume {
            return Ok(None);
        }
        let mut builders: Vec<_> = self
            .columns
            .iter()
            .map(|column| Values::new(&column.kind))
            .collect();
        let (mut count, mut size) = (0, 0);
        while count < rows {
            let record = if let Some(record) = self.pending.take() {
                record
            } else {
                match self.input.read_record() {
                    Ok(Some(record)) => record,
                    Ok(None) => break,
                    Err(CsvError::Io(error)) => return Err(error.into()),
                    Err(_) => {
                        self.resume = true;
                        break;
                    }
                }
            };
            if count > 0 && size + record.bytes > bytes {
                self.pending = Some(record);
                break;
            }
            let row = self
                .columns
                .iter()
                .zip(record.values)
                .map(|(column, value)| match value {
                    Some(value) => column.kind.parse(Cow::Owned(value), true),
                    None => Some(Value::Null),
                })
                .collect::<Option<Vec<_>>>();
            let Some(row) = row else {
                self.resume = true;
                break;
            };
            for (builder, value) in builders.iter_mut().zip(row) {
                builder.push(value);
            }
            self.offset += record.bytes as u64;
            count += 1;
            size += record.bytes;
        }
        finish_batch(&self.columns, builders, count)
    }
}

fn validate_record_limit(limit: usize) -> Result<(), FlatTextError> {
    if limit == 0 || limit > MAX_TEXT_RECORD_BYTES {
        return Err(FlatTextError::InvalidSchemaOrRecordLimit);
    }
    Ok(())
}

fn validate_batch_limits(rows: usize, bytes: usize, limit: usize) -> Result<(), FlatTextError> {
    if rows == 0 || rows > ROW_GROUP_ROWS || bytes < limit || bytes > MAX_TEXT_BATCH_BYTES {
        return Err(FlatTextError::InvalidBatchLimit);
    }
    Ok(())
}

fn finish_batch(
    columns: &[Column],
    builders: Vec<Values>,
    count: usize,
) -> Result<Option<StructArray>, FlatTextError> {
    if count == 0 {
        return Ok(None);
    }
    let fields = columns
        .iter()
        .map(|column| Field::new(column.name.as_str().into(), column.kind.dtype(), true))
        .collect();
    let arrays = builders.into_iter().map(Values::finish).collect();
    StructArray::try_new(ArrowDataType::Struct(fields), count, arrays, None)
        .map(Some)
        .map_err(|error| FlatTextError::InvalidArrowBatch(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flat_json_requires_complete_objects_and_integer_tokens() {
        let columns = [Column {
            name: "value".into(),
            key: "\"value\"".into(),
            kind: ColumnType::Int64,
        }];
        let positions = HashMap::from([("value".into(), 0)]);
        let mut row = Vec::new();
        assert!(
            Format::Ndjson
                .parse(
                    " {\"value\": -9223372036854775808}\n",
                    &columns,
                    &positions,
                    &mut row
                )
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
            assert!(
                Format::Ndjson
                    .parse(invalid, &columns, &positions, &mut row)
                    .is_none()
            );
        }
    }

    #[test]
    fn flat_json_reorders_decoded_keys_and_rejects_repeated_members() {
        let columns = [
            Column {
                name: "value".into(),
                key: "\"value\"".into(),
                kind: ColumnType::String,
            },
            Column {
                name: "count\"".into(),
                key: "\"count\\\"\"".into(),
                kind: ColumnType::UInt64,
            },
        ];
        let positions = HashMap::from([("value".into(), 0), ("count\"".into(), 1)]);
        let line = r#"{"count\u0022":7,"v\u0061lue":"one\n\uD83D\uDE00"}"#;
        let mut row = Vec::new();
        assert!(
            Format::Ndjson
                .parse(line, &columns, &positions, &mut row)
                .is_some()
        );
        assert!(
            matches!(row.as_slice(), [Value::String(value), Value::UInt64(7)] if value == "one\n😀")
        );

        for invalid in [
            r#"{"value":"first","valu\u0065":"duplicate"}"#,
            r#"{"count\u0022":7}"#,
            r#"{"count\u0022":7,"value":"\uD800"}"#,
        ] {
            row.clear();
            assert!(
                Format::Ndjson
                    .parse(invalid, &columns, &positions, &mut row)
                    .is_none()
            );
        }
    }
}

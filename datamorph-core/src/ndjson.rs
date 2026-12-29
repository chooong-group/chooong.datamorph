//! Bounded physical records for newline-delimited UTF-8 JSON.

use std::fmt;
use std::io::{self, BufRead, Write};

use polars_arrow::array::{Array, StructArray};
use polars_arrow::datatypes::ArrowDataType;
use polars_json::json::write::new_serializer;

const UTF8_BOM: &[u8] = b"\xef\xbb\xbf";

#[derive(Debug)]
pub enum NdjsonError {
    Io(io::Error),
    InvalidUtf8,
    RecordLimit(usize),
}

impl fmt::Display for NdjsonError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => fmt::Display::fmt(error, formatter),
            Self::InvalidUtf8 => formatter.write_str("invalid UTF-8"),
            Self::RecordLimit(limit) => {
                write!(formatter, "size exceeds the limit of {limit} bytes")
            }
        }
    }
}

impl std::error::Error for NdjsonError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct NdjsonLine<'a> {
    pub data: &'a str,
    pub bytes: usize,
}

pub struct NdjsonLines<R> {
    input: R,
    buffer: Vec<u8>,
    first: bool,
    limit: usize,
}

impl<R: BufRead> NdjsonLines<R> {
    /// Set `first` only when starting at the first record of the source.
    pub fn new(input: R, first: bool, limit: usize) -> Self {
        Self {
            input,
            buffer: Vec::new(),
            first,
            limit,
        }
    }

    pub fn read(&mut self) -> Result<Option<NdjsonLine<'_>>, NdjsonError> {
        self.buffer.clear();
        let bytes = read_bounded_line(&mut self.input, &mut self.buffer, self.limit)
            .map_err(NdjsonError::Io)?;
        let first = std::mem::take(&mut self.first);
        if bytes == 0 || (first && self.buffer == UTF8_BOM) {
            return Ok(None);
        }
        if bytes > self.limit {
            return Err(NdjsonError::RecordLimit(self.limit));
        }
        let data = if first {
            self.buffer.strip_prefix(UTF8_BOM).unwrap_or(&self.buffer)
        } else {
            &self.buffer
        };
        let data = str::from_utf8(data).map_err(|_| NdjsonError::InvalidUtf8)?;
        Ok(Some(NdjsonLine { data, bytes }))
    }
}

impl<R: BufRead + io::Seek> NdjsonLines<R> {
    pub(crate) fn seek_to(&mut self, offset: u64) -> io::Result<()> {
        self.input.seek(io::SeekFrom::Start(offset))?;
        self.buffer.clear();
        self.first = offset == 0;
        Ok(())
    }
}

pub(crate) fn read_bounded_line(
    input: &mut impl BufRead,
    buffer: &mut Vec<u8>,
    limit: usize,
) -> io::Result<usize> {
    std::io::Read::take(input, (limit as u64).saturating_add(1)).read_until(b'\n', buffer)
}

#[derive(Debug, PartialEq, Eq)]
pub struct NdjsonOutputLimit {
    pub record_index: u64,
    pub limit: usize,
}

impl fmt::Display for NdjsonOutputLimit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "NDJSON output record {}: serialized size exceeds the limit of {} bytes",
            self.record_index + 1,
            self.limit,
        )
    }
}

impl std::error::Error for NdjsonOutputLimit {}

#[derive(Debug)]
pub enum NdjsonWriteError {
    Io(io::Error),
    Limit(NdjsonOutputLimit),
    InvalidBatch,
}

impl fmt::Display for NdjsonWriteError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => fmt::Display::fmt(error, formatter),
            Self::Limit(error) => fmt::Display::fmt(error, formatter),
            Self::InvalidBatch => {
                formatter.write_str("NDJSON output requires a normalized Arrow struct batch")
            }
        }
    }
}

impl std::error::Error for NdjsonWriteError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Limit(error) => Some(error),
            Self::InvalidBatch => None,
        }
    }
}

impl From<io::Error> for NdjsonWriteError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// Write normalized JSON values using the same encoder as Polars' NDJSON sink.
pub struct NdjsonWriter<W> {
    output: W,
    limit: Option<usize>,
    record_index: u64,
}

impl<W: Write> NdjsonWriter<W> {
    pub fn new(output: W, limit: Option<usize>) -> Self {
        Self {
            output,
            limit,
            record_index: 0,
        }
    }

    pub fn write_batch(&mut self, batch: &StructArray) -> Result<(), NdjsonWriteError> {
        if batch.null_count() != 0 || !normalized_json(batch.dtype()) {
            return Err(NdjsonWriteError::InvalidBatch);
        }
        let mut records = new_serializer(batch, 0, batch.len());
        while let Some(record) = records.next() {
            if let Some(limit) = self.limit
                && record.len() >= limit
            {
                return Err(NdjsonWriteError::Limit(NdjsonOutputLimit {
                    record_index: self.record_index,
                    limit,
                }));
            }
            self.output.write_all(record)?;
            self.output.write_all(b"\n")?;
            self.record_index += 1;
        }
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<W> {
        self.output.flush()?;
        Ok(self.output)
    }
}

pub(crate) fn normalized_json(dtype: &ArrowDataType) -> bool {
    match dtype {
        ArrowDataType::Struct(fields) => fields.iter().all(|field| normalized_json(&field.dtype)),
        ArrowDataType::LargeList(field) | ArrowDataType::FixedSizeList(field, _) => {
            normalized_json(&field.dtype)
        }
        ArrowDataType::Null
        | ArrowDataType::Boolean
        | ArrowDataType::Int8
        | ArrowDataType::Int16
        | ArrowDataType::Int32
        | ArrowDataType::Int64
        | ArrowDataType::Int128
        | ArrowDataType::UInt8
        | ArrowDataType::UInt16
        | ArrowDataType::UInt32
        | ArrowDataType::UInt64
        | ArrowDataType::UInt128
        | ArrowDataType::Float16
        | ArrowDataType::Float32
        | ArrowDataType::Float64
        | ArrowDataType::Utf8View
        | ArrowDataType::LargeUtf8 => true,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use polars_arrow::array::Utf8ViewArray;
    use polars_arrow::datatypes::Field;

    use super::*;

    #[test]
    fn checks_the_original_byte_count_before_utf8_validation() {
        let source = b"\xef\xbb\xbf{}\r\n{}\xff\n";
        let mut reader = NdjsonLines::new(source.as_slice(), true, 7);
        assert_eq!(
            reader.read().unwrap(),
            Some(NdjsonLine {
                data: "{}\r\n",
                bytes: 7
            })
        );
        assert!(matches!(reader.read(), Err(NdjsonError::InvalidUtf8)));
        let mut reader = NdjsonLines::new(source.as_slice(), true, 6);
        assert!(matches!(reader.read(), Err(NdjsonError::RecordLimit(6))));
    }

    #[test]
    fn output_budget_counts_serialized_bytes_and_tracks_the_record_across_batches() {
        let dtype =
            ArrowDataType::Struct(vec![Field::new("x".into(), ArrowDataType::Utf8View, true)]);
        let batch = |value: &str| {
            let column = Utf8ViewArray::from_slice([Some(value)]);
            StructArray::new(dtype.clone(), 1, vec![Box::new(column)], None)
        };
        let mut writer = NdjsonWriter::new(Vec::new(), Some(11));
        writer.write_batch(&batch("\n")).unwrap();
        assert!(matches!(
            writer.write_batch(&batch("雪")),
            Err(NdjsonWriteError::Limit(NdjsonOutputLimit {
                record_index: 1,
                limit: 11
            }))
        ));
        assert_eq!(writer.finish().unwrap(), b"{\"x\":\"\\n\"}\n");
    }
}

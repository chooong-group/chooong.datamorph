//! Bounded physical records for newline-delimited UTF-8 JSON.

use std::fmt;
use std::io::{self, BufRead};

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

/// Check the encoder's actual bytes before writing a chunk to the staged sink.
pub struct NdjsonOutputBudget {
    limit: usize,
    bytes: usize,
    record_index: u64,
}

impl NdjsonOutputBudget {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            bytes: 0,
            record_index: 0,
        }
    }

    pub fn validate(&mut self, data: &[u8]) -> Result<(), NdjsonOutputLimit> {
        let mut bytes = self.bytes;
        let mut record_index = self.record_index;
        for line in data.split_inclusive(|byte| *byte == b'\n') {
            if line.len() > self.limit - bytes {
                return Err(NdjsonOutputLimit {
                    record_index,
                    limit: self.limit,
                });
            }
            bytes += line.len();
            if line.ends_with(b"\n") {
                record_index += 1;
                bytes = 0;
            }
        }
        self.bytes = bytes;
        self.record_index = record_index;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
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
    fn output_budget_counts_the_terminator_across_chunks() {
        let mut budget = NdjsonOutputBudget::new(4);
        budget.validate(b"{}\n[").unwrap();
        let failure = NdjsonOutputLimit {
            record_index: 1,
            limit: 4,
        };
        assert_eq!(budget.validate(b"12]\n"), Err(failure));
        budget.validate(b"1]\n").unwrap();
        budget.validate(b"null").unwrap();
    }
}

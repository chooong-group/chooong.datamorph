//! Strict, bounded CSV record decoding for the version 1 text source.

use std::borrow::Cow;
use std::fmt;
use std::io::{self, BufRead};
use std::str::FromStr;

use memchr::memchr_iter;

use crate::config::CsvDialect;

const WINDOWS_1252_HIGH: [char; 32] = [
    '€', '\0', '‚', 'ƒ', '„', '…', '†', '‡', 'ˆ', '‰', 'Š', '‹', 'Œ', '\0', 'Ž', '\0', '\0', '‘',
    '’', '“', '”', '•', '–', '—', '˜', '™', 'š', '›', 'œ', '\0', 'ž', 'Ÿ',
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CsvEncoding {
    Utf8,
    Windows1252,
    Latin1,
}

impl FromStr for CsvEncoding {
    type Err = CsvError;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "utf-8" => Ok(Self::Utf8),
            "windows-1252" => Ok(Self::Windows1252),
            "iso-8859-1" => Ok(Self::Latin1),
            _ => Err(CsvError::UnsupportedEncoding),
        }
    }
}

impl CsvEncoding {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Utf8 => "utf-8",
            Self::Windows1252 => "windows-1252",
            Self::Latin1 => "iso-8859-1",
        }
    }

    fn decode(self, bytes: Vec<u8>) -> Result<String, CsvError> {
        match self {
            Self::Utf8 => String::from_utf8(bytes).map_err(|_| CsvError::InvalidEncoding),
            Self::Latin1 => Ok(bytes.into_iter().map(char::from).collect()),
            Self::Windows1252 => bytes
                .into_iter()
                .map(|byte| match byte {
                    0x80..=0x9f => match WINDOWS_1252_HIGH[usize::from(byte - 0x80)] {
                        '\0' => Err(CsvError::InvalidEncoding),
                        value => Ok(value),
                    },
                    _ => Ok(char::from(byte)),
                })
                .collect(),
        }
    }

    fn encode_byte(self, value: char) -> Result<u8, CsvError> {
        let code = u32::from(value);
        match self {
            Self::Latin1 => u8::try_from(code).map_err(|_| CsvError::InvalidEncoding),
            Self::Windows1252 if code <= 0x7f || (0xa0..=0xff).contains(&code) => Ok(code as u8),
            Self::Windows1252 => WINDOWS_1252_HIGH
                .iter()
                .position(|candidate| *candidate == value)
                .map(|index| 0x80 + index as u8)
                .ok_or(CsvError::InvalidEncoding),
            Self::Utf8 => unreachable!("UTF-8 values are already encoded"),
        }
    }

    pub fn encode(self, value: &str) -> Result<Cow<'_, [u8]>, CsvError> {
        if self == Self::Utf8 || value.is_ascii() {
            return Ok(Cow::Borrowed(value.as_bytes()));
        }
        let bytes = value
            .chars()
            .map(|character| self.encode_byte(character))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Cow::Owned(bytes))
    }

    /// Bytes in a quoted field before adding the two enclosing quotes.
    pub fn quoted_payload_bytes(self, value: &str) -> Result<usize, CsvError> {
        let quotes = memchr_iter(b'"', value.as_bytes()).count();
        if self == Self::Utf8 || value.is_ascii() {
            return Ok(value.len() + quotes);
        }
        let mut size = quotes;
        for character in value.chars() {
            self.encode_byte(character)?;
            size += 1;
        }
        Ok(size)
    }
}

#[derive(Debug)]
pub enum CsvError {
    Io(io::Error),
    UnsupportedEncoding,
    InvalidEncoding,
    RecordLimit(usize),
    UnterminatedQuote,
    InvalidFieldBoundary,
    HeaderMismatch,
    RowWidth { expected: usize, actual: usize },
}

impl fmt::Display for CsvError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => fmt::Display::fmt(error, formatter),
            Self::UnsupportedEncoding => formatter.write_str("unsupported CSV encoding"),
            Self::InvalidEncoding => formatter.write_str("invalid CSV encoding"),
            Self::RecordLimit(limit) => {
                write!(formatter, "size exceeds the limit of {limit} bytes")
            }
            Self::UnterminatedQuote => formatter.write_str("unterminated quoted field"),
            Self::InvalidFieldBoundary => {
                formatter.write_str("unexpected quote or text next to a quoted field")
            }
            Self::HeaderMismatch => {
                formatter.write_str("header must match the declared column names and order")
            }
            Self::RowWidth { expected, actual } => {
                write!(formatter, "expected {expected} fields, found {actual}")
            }
        }
    }
}

impl std::error::Error for CsvError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for CsvError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct CsvRecord {
    pub values: Vec<Option<String>>,
    pub bytes: usize,
}

pub struct CsvReader<R> {
    input: R,
    dialect: CsvDialect,
    encoding: CsvEncoding,
    names: Vec<String>,
    limit: usize,
}

impl<R: BufRead> CsvReader<R> {
    pub(crate) fn encoding(&self) -> CsvEncoding {
        self.encoding
    }

    pub fn new(
        input: R,
        dialect: CsvDialect,
        encoding: CsvEncoding,
        names: Vec<String>,
        limit: usize,
    ) -> Self {
        Self {
            input,
            dialect,
            encoding,
            names,
            limit,
        }
    }

    /// Validate the header at the start of the source. Return false for an empty source.
    pub fn read_header(&mut self) -> Result<bool, CsvError> {
        self.read_header_bytes().map(|bytes| bytes.is_some())
    }

    /// Validate the header and return its original size for record-boundary resumption.
    pub fn read_header_bytes(&mut self) -> Result<Option<usize>, CsvError> {
        let mut bytes = 0;
        let Some(mut line) = self.read_line(&mut bytes)? else {
            return Ok(None);
        };
        if self.encoding == CsvEncoding::Utf8 && line.starts_with('\u{feff}') {
            line.drain(..'\u{feff}'.len_utf8());
            if line.is_empty() {
                return Ok(None);
            }
        }
        if self.fields(line, &mut bytes)? != self.names {
            return Err(CsvError::HeaderMismatch);
        }
        Ok(Some(bytes))
    }

    /// Read one logical record at a physical record boundary.
    pub fn read_record(&mut self) -> Result<Option<CsvRecord>, CsvError> {
        let mut bytes = 0;
        let Some(line) = self.read_line(&mut bytes)? else {
            return Ok(None);
        };
        let fields = self.fields(line, &mut bytes)?;
        if fields.len() != self.names.len() {
            return Err(CsvError::RowWidth {
                expected: self.names.len(),
                actual: fields.len(),
            });
        }
        let values = fields
            .into_iter()
            .map(|field| (field != self.dialect.null_marker()).then_some(field))
            .collect();
        Ok(Some(CsvRecord { values, bytes }))
    }

    fn read_line(&mut self, used: &mut usize) -> Result<Option<String>, CsvError> {
        let mut line = Vec::new();
        loop {
            let available = self.input.fill_buf()?;
            if available.is_empty() {
                break;
            }
            let end = available
                .iter()
                .position(|byte| matches!(byte, b'\r' | b'\n'));
            let size = end.map_or(available.len(), |index| index + 1);
            if size > self.limit - *used {
                return Err(CsvError::RecordLimit(self.limit));
            }
            line.extend_from_slice(&available[..size]);
            *used += size;
            self.input.consume(size);
            if end.is_some() {
                if line.last() == Some(&b'\r') && self.input.fill_buf()?.first() == Some(&b'\n') {
                    if *used == self.limit {
                        return Err(CsvError::RecordLimit(self.limit));
                    }
                    line.push(b'\n');
                    *used += 1;
                    self.input.consume(1);
                }
                break;
            }
        }
        if line.is_empty() {
            return Ok(None);
        }
        self.encoding.decode(line).map(Some)
    }

    fn fields(&mut self, mut line: String, used: &mut usize) -> Result<Vec<String>, CsvError> {
        let delimiter = self.dialect.delimiter();
        if !line.contains('"') {
            let line = line.strip_suffix('\n').unwrap_or(&line);
            let line = line.strip_suffix('\r').unwrap_or(line);
            return Ok(line.split(delimiter).map(str::to_owned).collect());
        }

        let mut fields = Vec::new();
        let mut offset = 0;
        loop {
            let field = if line.as_bytes().get(offset) == Some(&b'"') {
                offset += 1;
                let mut value = String::new();
                loop {
                    let rest = &line[offset..];
                    if let Some(end) = rest.find('"') {
                        value.push_str(&rest[..end]);
                        offset += end + 1;
                        if line.as_bytes().get(offset) != Some(&b'"') {
                            break;
                        }
                        value.push('"');
                        offset += 1;
                    } else {
                        value.push_str(rest);
                        line = self.read_line(used)?.ok_or(CsvError::UnterminatedQuote)?;
                        offset = 0;
                    }
                }
                value
            } else {
                let rest = &line[offset..];
                let end = rest
                    .find(['"', '\r', '\n', delimiter])
                    .unwrap_or(rest.len());
                offset += end;
                rest[..end].to_owned()
            };
            fields.push(field);
            match line[offset..].chars().next() {
                None | Some('\r' | '\n') => return Ok(fields),
                Some(next) if next == delimiter => offset += delimiter.len_utf8(),
                Some(_) => return Err(CsvError::InvalidFieldBoundary),
            }
        }
    }
}

impl<R: BufRead + io::Seek> CsvReader<R> {
    pub(crate) fn seek_to(&mut self, offset: u64) -> io::Result<()> {
        self.input.seek(io::SeekFrom::Start(offset)).map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use std::io::BufReader;

    use super::*;

    #[test]
    fn legacy_encodings_round_trip_their_defined_bytes() {
        for encoding in [CsvEncoding::Latin1, CsvEncoding::Windows1252] {
            for byte in 0..=u8::MAX {
                if let Ok(value) = encoding.decode(vec![byte]) {
                    assert_eq!(encoding.encode(&value).unwrap().as_ref(), [byte]);
                    let quoted_bytes = if byte == b'"' { 2 } else { 1 };
                    assert_eq!(encoding.quoted_payload_bytes(&value).unwrap(), quoted_bytes);
                }
            }
        }
        assert!(CsvEncoding::Windows1252.encode("\u{0081}").is_err());
        assert!(CsvEncoding::Latin1.encode("€").is_err());
    }

    #[test]
    fn counts_encoded_bytes_across_quotes_and_split_crlf() {
        let bytes = b"a,b\r\n\"x\r\n\x80\"\"y\",NULL\rc,d";
        let dialect = CsvDialect::new(',', "NULL".into()).unwrap();
        let mut reader = CsvReader::new(
            BufReader::with_capacity(2, bytes.as_slice()),
            dialect,
            CsvEncoding::Windows1252,
            vec!["a".into(), "b".into()],
            15,
        );
        assert_eq!(reader.read_header_bytes().unwrap(), Some(5));
        assert_eq!(
            reader.read_record().unwrap(),
            Some(CsvRecord {
                values: vec![Some("x\r\n€\"y".into()), None],
                bytes: 15
            })
        );
        assert_eq!(
            reader.read_record().unwrap(),
            Some(CsvRecord {
                values: vec![Some("c".into()), Some("d".into())],
                bytes: 3
            })
        );
        assert_eq!(reader.read_record().unwrap(), None);
    }
}

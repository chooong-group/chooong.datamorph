//! Configuration values shared by native readers and the Python API.

use std::fmt;

/// The delimiter and null marker for a CSV source or sink.
pub struct CsvDialect {
    delimiter: char,
    null_marker: String,
}

#[derive(Debug, PartialEq, Eq)]
pub enum CsvDialectError {
    InvalidDelimiter,
    QuotedDelimiter,
    EmptyNullMarker,
    InvalidNullMarker,
}

impl fmt::Display for CsvDialectError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidDelimiter => "the CSV delimiter must be printable ASCII or tab",
            Self::QuotedDelimiter => "the CSV delimiter cannot be a double quote",
            Self::EmptyNullMarker => "the CSV null marker cannot be empty",
            Self::InvalidNullMarker => {
                "the CSV null marker cannot contain the delimiter, quotes, CR, LF or NUL"
            }
        })
    }
}

impl std::error::Error for CsvDialectError {}

impl CsvDialect {
    pub fn new(delimiter: char, null_marker: String) -> Result<Self, CsvDialectError> {
        Self::validate(delimiter, &null_marker)?;
        Ok(Self {
            delimiter,
            null_marker,
        })
    }

    pub fn validate(delimiter: char, null_marker: &str) -> Result<(), CsvDialectError> {
        if !matches!(delimiter, ' '..='~' | '\t') {
            return Err(CsvDialectError::InvalidDelimiter);
        }
        if delimiter == '"' {
            return Err(CsvDialectError::QuotedDelimiter);
        }
        if null_marker.is_empty() {
            return Err(CsvDialectError::EmptyNullMarker);
        }
        if null_marker.contains([delimiter, '"', '\r', '\n', '\0']) {
            return Err(CsvDialectError::InvalidNullMarker);
        }
        Ok(())
    }

    pub fn delimiter(&self) -> char {
        self.delimiter
    }

    pub fn null_marker(&self) -> &str {
        &self.null_marker
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn csv_dialect_preserves_unicode_markers_and_rejects_reserved_characters() {
        let dialect = CsvDialect::new('\t', "nicht verfügbar".into()).unwrap();
        assert_eq!(dialect.delimiter(), '\t');
        assert_eq!(dialect.null_marker(), "nicht verfügbar");
        assert_eq!(
            CsvDialect::validate('"', "null"),
            Err(CsvDialectError::QuotedDelimiter)
        );
        assert_eq!(
            CsvDialect::validate('é', "null"),
            Err(CsvDialectError::InvalidDelimiter)
        );
        assert_eq!(
            CsvDialect::validate(',', ""),
            Err(CsvDialectError::EmptyNullMarker)
        );
        for marker in [
            "no,value",
            "no\"value",
            "no\rvalue",
            "no\nvalue",
            "no\0value",
        ] {
            assert_eq!(
                CsvDialect::validate(',', marker),
                Err(CsvDialectError::InvalidNullMarker)
            );
        }
    }
}

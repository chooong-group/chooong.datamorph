//! Configuration values shared by native readers and the Python API.

use std::collections::HashSet;
use std::fmt;
use std::hash::Hash;

pub const PIPELINE_SCHEMA_VERSION: u32 = 1;

/// Whitespace accepted by the version 1 Python configuration contract.
pub(crate) fn is_config_whitespace(c: char) -> bool {
    c.is_whitespace() || matches!(c, '\u{001c}'..='\u{001f}')
}

#[derive(Debug, PartialEq, Eq)]
pub struct InvalidLocalPath;

impl fmt::Display for InvalidLocalPath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("expected a local file path")
    }
}

impl std::error::Error for InvalidLocalPath {}

/// Check the syntax before resolving paths or opening any file.
pub fn validate_local_path(value: &str) -> Result<(), InvalidLocalPath> {
    if value.trim_matches(is_config_whitespace).is_empty()
        || value.contains('\0')
        || value.contains("://")
    {
        return Err(InvalidLocalPath);
    }
    Ok(())
}

pub(crate) fn first_duplicate<T: Eq + Hash>(mut names: impl Iterator<Item = T>) -> Option<usize> {
    let mut seen = HashSet::new();
    names.position(|name| !seen.insert(name))
}

/// Ordered, nonempty named columns for a text source.
#[derive(Clone)]
pub struct TextSchema<Dtype>(Vec<(String, Dtype)>);

#[derive(Debug, PartialEq, Eq)]
pub enum TextSchemaError {
    Empty,
    EmptyName,
    DuplicateName,
}

impl fmt::Display for TextSchemaError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Empty => "the text schema must contain at least one column",
            Self::EmptyName => "the text schema contains an empty column name",
            Self::DuplicateName => "the text schema contains duplicate column names",
        })
    }
}

impl std::error::Error for TextSchemaError {}

impl<Dtype> TextSchema<Dtype> {
    pub fn new(columns: Vec<(String, Dtype)>) -> Result<Self, TextSchemaError> {
        validate_text_columns(columns.iter().map(|(name, _)| name.as_str()))?;
        Ok(Self(columns))
    }

    pub fn into_columns(self) -> Vec<(String, Dtype)> {
        self.0
    }
}

pub fn validate_text_columns<'a>(
    names: impl Iterator<Item = &'a str>,
) -> Result<(), TextSchemaError> {
    let mut names = names.peekable();
    if names.peek().is_none() {
        return Err(TextSchemaError::Empty);
    }
    let mut seen = HashSet::new();
    for name in names {
        if name.is_empty() {
            return Err(TextSchemaError::EmptyName);
        }
        if !seen.insert(name) {
            return Err(TextSchemaError::DuplicateName);
        }
    }
    Ok(())
}

/// The delimiter and null marker for a CSV source or sink.
#[derive(Clone)]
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

#[derive(Debug, PartialEq, Eq, serde::Serialize)]
#[serde(untagged)]
pub enum ConfigLocation {
    Key(String),
    Index(usize),
}

pub(crate) fn config_path(
    error: &serde_path_to_error::Error<impl fmt::Display>,
) -> Vec<ConfigLocation> {
    let mut path = error
        .path()
        .iter()
        .filter_map(|segment| match segment {
            serde_path_to_error::Segment::Seq { index } => Some(ConfigLocation::Index(*index)),
            serde_path_to_error::Segment::Map { key } => Some(ConfigLocation::Key(key.clone())),
            serde_path_to_error::Segment::Enum { variant } => {
                Some(ConfigLocation::Key(variant.clone()))
            }
            serde_path_to_error::Segment::Unknown => None,
        })
        .collect::<Vec<_>>();
    // Serde reports a required field at the enclosing object because no field value was visited.
    let message = error.inner().to_string();
    if let Some((field, _)) = message
        .strip_prefix("missing field `")
        .and_then(|message| message.split_once('`'))
    {
        path.push(ConfigLocation::Key(field.to_owned()));
    }
    path
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_schema_preserves_column_order_and_rejects_duplicate_names() {
        let columns = vec![("β".into(), 1), ("A".into(), 2), ("a".into(), 3)];
        assert_eq!(
            TextSchema::new(columns.clone()).unwrap().into_columns(),
            columns
        );
        assert_eq!(
            TextSchema::new(vec![("β".into(), 1), ("β".into(), 2)]).err(),
            Some(TextSchemaError::DuplicateName)
        );
    }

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

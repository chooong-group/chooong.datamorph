//! Exact replacement and versioned reference lookup on Arrow String batches.

use std::collections::HashMap;
use std::fmt;

use polars_arrow::array::{
    BooleanArray, MutableBinaryViewArray, MutableBooleanArray, Utf8ViewArray,
};

pub const MAPPING_REPLACE_ID: &str = "core.mapping.replace";
pub const LOOKUP_ID: &str = "core.lookup";
pub const LOOKUP_KEY_UNKNOWN: &str = "LOOKUP_KEY_UNKNOWN";
pub const LOOKUP_KEY_UNKNOWN_MESSAGE: &str = "Key is absent from the configured reference data";

#[derive(Debug, PartialEq, Eq)]
pub enum MappingError {
    EmptyMapping,
    BlankVersion,
    ValueTooLarge,
}

impl fmt::Display for MappingError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::EmptyMapping => "mapping must contain at least one entry",
            Self::BlankVersion => "version must contain a non-whitespace character",
            Self::ValueTooLarge => "mapped value exceeds the Arrow string limit",
        })
    }
}

impl std::error::Error for MappingError {}

pub struct StringMapping(HashMap<String, String>);

impl StringMapping {
    pub fn new(entries: HashMap<String, String>) -> Result<Self, MappingError> {
        if entries.is_empty() {
            return Err(MappingError::EmptyMapping);
        }
        if entries
            .values()
            .any(|value| u32::try_from(value.len()).is_err())
        {
            return Err(MappingError::ValueTooLarge);
        }
        Ok(Self(entries))
    }

    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }

    /// Replace each matching value once; preserve unknown values and nulls.
    pub fn replace(&self, source: &Utf8ViewArray) -> Utf8ViewArray {
        let mut output = MutableBinaryViewArray::with_capacity(source.len());
        for value in source.iter() {
            output.push(value.map(|key| self.get(key).unwrap_or(key)));
        }
        output.into()
    }
}

pub struct VersionedLookup {
    version: String,
    mapping: StringMapping,
}

pub struct LookupBatch {
    pub values: Utf8ViewArray,
    /// Row-aligned and non-null. A source null is never an unknown key.
    pub unknown: BooleanArray,
}

pub(crate) fn lookup_by<'a>(
    source: &Utf8ViewArray,
    mut lookup: impl FnMut(&str) -> Option<&'a str>,
) -> LookupBatch {
    let mut values = MutableBinaryViewArray::with_capacity(source.len());
    let mut unknown = MutableBooleanArray::with_capacity(source.len());
    for key in source.iter() {
        let value = key.and_then(&mut lookup);
        values.push(value);
        unknown.push_value(key.is_some() && value.is_none());
    }
    LookupBatch {
        values: values.into(),
        unknown: unknown.into(),
    }
}

impl VersionedLookup {
    pub fn new(version: String, mapping: StringMapping) -> Result<Self, MappingError> {
        if version.chars().all(char::is_whitespace) {
            return Err(MappingError::BlankVersion);
        }
        Ok(Self { version, mapping })
    }

    pub fn version(&self) -> &str {
        &self.version
    }

    pub fn apply(&self, source: &Utf8ViewArray) -> LookupBatch {
        lookup_by(source, |key| self.mapping.get(key))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_mapping_preserves_empty_null_and_nonrecursive_values() {
        let mapping = StringMapping::new(HashMap::from([
            ("A".into(), "B".into()),
            ("B".into(), "".into()),
            ("".into(), "empty".into()),
            ("é".into(), "accent".into()),
        ]))
        .unwrap();
        let source = Utf8ViewArray::from_slice([
            Some("A"),
            Some("B"),
            Some(""),
            Some("é"),
            Some("e\u{301}"),
            Some("a"),
            None,
        ]);
        assert_eq!(
            mapping.replace(&source),
            Utf8ViewArray::from_slice([
                Some("B"),
                Some(""),
                Some("empty"),
                Some("accent"),
                Some("e\u{301}"),
                Some("a"),
                None,
            ]),
        );
        let lookup = VersionedLookup::new("2026-12".into(), mapping).unwrap();
        assert_eq!(lookup.version(), "2026-12");
        let result = lookup.apply(&source);
        assert_eq!(
            result.values,
            Utf8ViewArray::from_slice([
                Some("B"),
                Some(""),
                Some("empty"),
                Some("accent"),
                None,
                None,
                None,
            ]),
        );
        assert_eq!(
            result.unknown,
            BooleanArray::from_slice([false, false, false, false, true, true, false])
        );
        assert!(matches!(
            VersionedLookup::new("\u{00a0}".into(), lookup.mapping),
            Err(MappingError::BlankVersion)
        ));
        assert!(matches!(
            StringMapping::new(HashMap::new()),
            Err(MappingError::EmptyMapping)
        ));
    }
}

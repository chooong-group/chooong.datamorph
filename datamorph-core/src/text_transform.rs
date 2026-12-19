//! Row-preserving Unicode text transformations on Arrow String arrays.

use std::borrow::Cow;
use std::fmt;

use polars_arrow::array::{MutableBinaryViewArray, Utf8ViewArray};
use regex::Regex;
use unicode_normalization::UnicodeNormalization;

pub const NORMALIZE_ID: &str = "core.text.normalize";
pub const REPLACE_ID: &str = "core.text.replace";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TextTransform {
    Strip,
    Upper,
    Lower,
}

impl TextTransform {
    pub const fn plugin_id(self) -> &'static str {
        match self {
            Self::Strip => "core.text.strip",
            Self::Upper => "core.text.upper",
            Self::Lower => "core.text.lower",
        }
    }

    /// Apply the transformation to a batch, preserving nulls and row order.
    pub fn apply(self, source: &Utf8ViewArray) -> Result<Utf8ViewArray, TextValueTooLarge> {
        transform_strings(source, |value| match self {
            Self::Strip => Cow::Borrowed(value.trim()),
            Self::Upper => Cow::Owned(value.to_uppercase()),
            Self::Lower => Cow::Owned(value.to_lowercase()),
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum UnicodeForm {
    #[default]
    Nfc,
    Nfd,
    Nfkc,
    Nfkd,
}

impl UnicodeForm {
    pub fn apply(self, source: &Utf8ViewArray) -> Result<Utf8ViewArray, TextValueTooLarge> {
        transform_strings(source, |value| {
            Cow::Owned(match self {
                Self::Nfc => value.nfc().collect(),
                Self::Nfd => value.nfd().collect(),
                Self::Nfkc => value.nfkc().collect(),
                Self::Nfkd => value.nfkd().collect(),
            })
        })
    }
}

enum Matcher {
    Literal(String),
    Regex(Regex),
}

pub struct TextReplace {
    matcher: Matcher,
    replacement: String,
}

#[derive(Debug)]
pub enum ReplaceError {
    EmptyPattern,
    InvalidRegex(regex::Error),
}

impl fmt::Display for ReplaceError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyPattern => formatter.write_str("pattern must not be empty"),
            Self::InvalidRegex(_) => {
                formatter.write_str("params.pattern is not a valid Polars regex")
            }
        }
    }
}

impl std::error::Error for ReplaceError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::EmptyPattern => None,
            Self::InvalidRegex(error) => Some(error),
        }
    }
}

impl TextReplace {
    pub fn new(pattern: String, replacement: String, regex: bool) -> Result<Self, ReplaceError> {
        if pattern.is_empty() {
            return Err(ReplaceError::EmptyPattern);
        }
        let matcher = if regex {
            let compiled = Regex::new(&pattern).map_err(ReplaceError::InvalidRegex)?;
            // Polars treats patterns without ASCII punctuation as literal
            // replacements, including dollar signs in the replacement.
            if pattern.bytes().any(|byte| byte.is_ascii_punctuation()) {
                Matcher::Regex(compiled)
            } else {
                Matcher::Literal(pattern)
            }
        } else {
            Matcher::Literal(pattern)
        };
        Ok(Self {
            matcher,
            replacement,
        })
    }

    pub fn apply(&self, source: &Utf8ViewArray) -> Result<Utf8ViewArray, TextValueTooLarge> {
        transform_strings(source, |value| match &self.matcher {
            Matcher::Literal(pattern) => Cow::Owned(value.replace(pattern, &self.replacement)),
            Matcher::Regex(regex) => regex.replace_all(value, self.replacement.as_str()),
        })
    }
}

fn transform_strings(
    source: &Utf8ViewArray,
    transform: impl for<'a> Fn(&'a str) -> Cow<'a, str>,
) -> Result<Utf8ViewArray, TextValueTooLarge> {
    let mut output = MutableBinaryViewArray::with_capacity(source.len());
    for value in source.iter() {
        let Some(value) = value else {
            output.push_null();
            continue;
        };
        let value = transform(value);
        u32::try_from(value.len()).map_err(|_| TextValueTooLarge)?;
        output.push_value(value.as_ref());
    }
    Ok(output.into())
}

#[derive(Debug, PartialEq, Eq)]
pub struct TextValueTooLarge;

impl fmt::Display for TextValueTooLarge {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("transformed value exceeds the Arrow string limit")
    }
}

impl std::error::Error for TextValueTooLarge {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_canonical_and_compatibility_forms_without_changing_nulls() {
        let source = Utf8ViewArray::from_slice([Some("Ｅ\u{0301}éⅣ"), Some(""), None]);
        for (form, expected) in [
            (UnicodeForm::Nfc, "Ｅ\u{0301}éⅣ"),
            (UnicodeForm::Nfd, "Ｅ\u{0301}e\u{0301}Ⅳ"),
            (UnicodeForm::Nfkc, "ÉéIV"),
            (UnicodeForm::Nfkd, "E\u{0301}e\u{0301}IV"),
        ] {
            assert_eq!(
                form.apply(&source).unwrap(),
                Utf8ViewArray::from_slice([Some(expected), Some(""), None])
            );
        }
    }

    #[test]
    fn replaces_literal_matches_and_expands_captures_only_on_the_regex_path() {
        let source = Utf8ViewArray::from_slice([Some("a.a"), Some("β"), Some(""), None]);
        for (pattern, replacement, regex, expected) in [
            (".", "$0", false, [Some("a$0a"), Some("β"), Some(""), None]),
            ("a", "$0", true, [Some("$0.$0"), Some("β"), Some(""), None]),
            (
                "(?P<value>a)",
                "${value}$$",
                true,
                [Some("a$.a$"), Some("β"), Some(""), None],
            ),
            (
                r"\z",
                "end",
                true,
                [Some("a.aend"), Some("βend"), Some("end"), None],
            ),
        ] {
            let operation = TextReplace::new(pattern.into(), replacement.into(), regex).unwrap();
            assert_eq!(
                operation.apply(&source).unwrap(),
                Utf8ViewArray::from_slice(expected)
            );
        }
        assert!(matches!(
            TextReplace::new("[".into(), "".into(), true),
            Err(ReplaceError::InvalidRegex(_))
        ));
        assert!(matches!(
            TextReplace::new("".into(), "".into(), false),
            Err(ReplaceError::EmptyPattern)
        ));
    }

    #[test]
    fn preserves_unicode_context_empty_strings_and_nulls() {
        let source = Utf8ViewArray::from_slice([
            Some(" \u{00a0}Straße ΟΣ iıİ e\u{0301}\t"),
            Some("ΟΣΑ"),
            Some("\u{202f}\t"),
            Some(""),
            None,
        ]);
        for (transform, expected) in [
            (
                TextTransform::Strip,
                [
                    Some("Straße ΟΣ iıİ e\u{0301}"),
                    Some("ΟΣΑ"),
                    Some(""),
                    Some(""),
                    None,
                ],
            ),
            (
                TextTransform::Upper,
                [
                    Some(" \u{00a0}STRASSE ΟΣ IIİ E\u{0301}\t"),
                    Some("ΟΣΑ"),
                    Some("\u{202f}\t"),
                    Some(""),
                    None,
                ],
            ),
            (
                TextTransform::Lower,
                [
                    Some(" \u{00a0}straße ος iıi\u{0307} e\u{0301}\t"),
                    Some("οσα"),
                    Some("\u{202f}\t"),
                    Some(""),
                    None,
                ],
            ),
        ] {
            assert_eq!(
                transform.apply(&source).unwrap(),
                Utf8ViewArray::from_slice(expected)
            );
        }
    }
}

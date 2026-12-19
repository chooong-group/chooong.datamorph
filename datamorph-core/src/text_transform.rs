//! Row-preserving Unicode text transformations on Arrow String arrays.

use std::borrow::Cow;
use std::fmt;

use polars_arrow::array::{MutableBinaryViewArray, Utf8ViewArray};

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
        let mut output = MutableBinaryViewArray::with_capacity(source.len());
        for value in source.iter() {
            let Some(value) = value else {
                output.push_null();
                continue;
            };
            let value = match self {
                Self::Strip => Cow::Borrowed(value.trim()),
                Self::Upper => Cow::Owned(value.to_uppercase()),
                Self::Lower => Cow::Owned(value.to_lowercase()),
            };
            u32::try_from(value.len()).map_err(|_| TextValueTooLarge)?;
            output.push_value(value.as_ref());
        }
        Ok(output.into())
    }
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

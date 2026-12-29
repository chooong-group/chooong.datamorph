//! Currency alias binding and normalization on Arrow string batches.

use std::collections::{BTreeMap, HashMap};
use std::fmt;

use polars_arrow::array::Utf8ViewArray;

use crate::mapping::{LookupBatch, lookup_by};

pub const CURRENCY_NORMALIZE_ID: &str = "core.currency.normalize";
pub const CURRENCY_UNKNOWN: &str = "CURRENCY_UNKNOWN";
pub const CURRENCY_UNKNOWN_MESSAGE: &str =
    "Currency is absent from the configured aliases and codes";

#[derive(Debug, PartialEq, Eq)]
pub enum CurrencyAliasError {
    EmptyMapping,
    InvalidCode,
    EmptyOrConflictingAlias,
}

impl fmt::Display for CurrencyAliasError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::EmptyMapping => "params.aliases must contain at least one entry",
            Self::InvalidCode => "currency must have three uppercase ASCII letters",
            Self::EmptyOrConflictingAlias => {
                "params.aliases contains an empty or conflicting alias"
            }
        })
    }
}

impl std::error::Error for CurrencyAliasError {}

pub(crate) fn is_currency_code(code: &str) -> bool {
    code.len() == 3 && code.bytes().all(|byte| byte.is_ascii_uppercase())
}

pub(crate) fn bind_normalized_aliases(
    aliases: Vec<(String, String)>,
) -> Result<BTreeMap<String, String>, CurrencyAliasError> {
    if aliases.is_empty() {
        return Err(CurrencyAliasError::EmptyMapping);
    }
    let mut codes = BTreeMap::new();
    for (_, code) in &aliases {
        if !is_currency_code(code) {
            return Err(CurrencyAliasError::InvalidCode);
        }
        codes.entry(code.clone()).or_insert_with(|| code.clone());
    }
    for (alias, code) in aliases {
        if alias.is_empty() || codes.get(&alias).is_some_and(|existing| existing != &code) {
            return Err(CurrencyAliasError::EmptyOrConflictingAlias);
        }
        codes.insert(alias, code);
    }
    Ok(codes)
}

pub struct CurrencyAliases(HashMap<String, String>);

impl CurrencyAliases {
    pub fn new(
        aliases: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Self, CurrencyAliasError> {
        let aliases = aliases
            .into_iter()
            .map(|(alias, code)| {
                // Alias configuration historically uses Python's str.strip.
                let key = alias
                    .trim_matches(|character: char| {
                        character.is_whitespace() || matches!(character, '\u{1c}'..='\u{1f}')
                    })
                    .to_uppercase();
                (key, code)
            })
            .collect();
        Ok(Self(
            bind_normalized_aliases(aliases)?.into_iter().collect(),
        ))
    }

    pub fn apply(&self, source: &Utf8ViewArray) -> LookupBatch {
        let mut key = String::new();
        lookup_by(source, |value| {
            key.clear();
            key.extend(value.trim().chars().flat_map(char::to_uppercase));
            self.0.get(&key).map(String::as_str)
        })
    }
}

#[cfg(test)]
mod tests {
    use polars_arrow::array::BooleanArray;

    use super::*;

    #[test]
    fn normalizes_codes_and_unicode_aliases_and_distinguishes_null_from_unknown() {
        let aliases = CurrencyAliases::new([
            ("\u{202f}€".into(), "EUR".into()),
            ("\u{1c}straße\u{1f}".into(), "EUR".into()),
            ("STRASSE".into(), "EUR".into()),
            (" US Dollar ".into(), "USD".into()),
        ])
        .unwrap();
        let input = Utf8ViewArray::from_slice([
            Some(" eur "),
            Some("straße"),
            Some("\u{00a0}€"),
            Some("us dollar"),
            Some("\u{1c}straße"),
            Some("GBP"),
            Some(""),
            None,
        ]);
        let result = aliases.apply(&input);
        assert_eq!(
            result.values,
            Utf8ViewArray::from_slice([
                Some("EUR"),
                Some("EUR"),
                Some("EUR"),
                Some("USD"),
                None,
                None,
                None,
                None
            ]),
        );
        assert_eq!(
            result.unknown,
            BooleanArray::from_slice([false, false, false, false, true, true, true, false])
        );
    }

    #[test]
    fn rejects_empty_aliases_and_collisions_after_normalization() {
        for aliases in [
            [("EUR", "USD"), ("€", "EUR")],
            [("straße", "EUR"), (" STRASSE ", "USD")],
            [(" ", "EUR"), ("€", "EUR")],
        ] {
            assert!(matches!(
                CurrencyAliases::new(aliases.map(|(alias, code)| (alias.into(), code.into()))),
                Err(CurrencyAliasError::EmptyOrConflictingAlias)
            ));
        }
        assert!(matches!(
            CurrencyAliases::new([("euro".into(), "eur".into())]),
            Err(CurrencyAliasError::InvalidCode)
        ));
    }
}

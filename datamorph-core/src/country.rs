//! Assigned ISO 3166-1 entries from wooorm/iso-3166 3.0.0 (MIT).

use std::{collections::HashMap, sync::LazyLock};

use serde::Deserialize;
use unicode_normalization::UnicodeNormalization;

pub(crate) const ISO3166_TSV: &str = include_str!("../data/iso3166.tsv");
pub(crate) const NORMALIZE_ID: &str = "country.normalize";
pub(crate) const UNKNOWN: (&str, &str) = (
    "COUNTRY_UNKNOWN",
    "Expected an assigned country code, country name or configured alias",
);

struct Country<'a> {
    alpha2: &'a str,
    alpha3: &'a str,
    numeric: &'a str,
    name: &'a str,
}

static COUNTRIES: LazyLock<HashMap<&'static str, Country<'static>>> = LazyLock::new(|| {
    ISO3166_TSV
        .lines()
        .map(|line| {
            let mut fields = line.split('\t');
            let [Some(alpha2), Some(alpha3), Some(numeric), Some(name), None] =
                std::array::from_fn(|_| fields.next())
            else {
                panic!("bundled ISO 3166 record must have four fields");
            };
            (
                alpha2,
                Country {
                    alpha2,
                    alpha3,
                    numeric,
                    name,
                },
            )
        })
        .collect()
});

pub(crate) fn is_assigned(alpha2: &str) -> bool {
    COUNTRIES.contains_key(alpha2)
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum CodeFormat {
    #[default]
    Alpha2,
    Alpha3,
    Numeric,
}

impl CodeFormat {
    fn code(self, country: &Country<'static>) -> &'static str {
        match self {
            Self::Alpha2 => country.alpha2,
            Self::Alpha3 => country.alpha3,
            Self::Numeric => country.numeric,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Alias {
    name: String,
    alpha2: String,
}

pub(crate) struct CountryLookup(HashMap<String, &'static str>);

impl CountryLookup {
    pub(crate) fn new(format: CodeFormat, aliases: Vec<Alias>) -> Result<Self, &'static str> {
        if aliases.len() > 1000 {
            return Err("at most 1000 aliases are accepted");
        }
        let mut lookup: HashMap<_, _> = COUNTRIES
            .values()
            .flat_map(|country| {
                [
                    country.alpha2,
                    country.alpha3,
                    country.numeric,
                    country.name,
                ]
                .map(|name| {
                    (
                        name.nfc().collect::<String>().to_lowercase(),
                        format.code(country),
                    )
                })
            })
            .collect();
        let error = "params.aliases requires unique nonempty names and assigned alpha-2 targets";
        for alias in aliases {
            if alias.name.chars().take(129).count() > 128 {
                return Err(error);
            }
            let key = alias.name.nfc().collect::<String>();
            let key = key
                .trim_matches(crate::config::is_config_whitespace)
                .to_lowercase();
            let country = COUNTRIES.get(alias.alpha2.as_str()).ok_or(error)?;
            if key.is_empty() || lookup.insert(key, format.code(country)).is_some() {
                return Err(error);
            }
        }
        Ok(Self(lookup))
    }

    pub(crate) fn lookup(&self, value: &str) -> Option<&'static str> {
        let normalized: String = value.nfc().collect();
        self.0
            .get(normalized.trim().to_lowercase().as_str())
            .copied()
    }
}

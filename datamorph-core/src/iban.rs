//! Canonicalization of offline IBAN text inputs.

use std::{borrow::Cow, collections::HashMap, sync::LazyLock};

use regex::Regex;
use serde::Deserialize;

pub const NORMALIZE_ID: &str = "banking.iban.normalize";
pub const VALIDATE_ID: &str = "banking.iban.validate";
pub const INVALID_AFTER_NORMALIZATION: (&str, &str) = (
    "IBAN_FORMAT_INVALID",
    "IBAN must contain ASCII letters and digits after removing spaces",
);
pub(crate) const INVALID_FORMAT: (&str, &str) = (
    "IBAN_FORMAT_INVALID",
    "IBAN has an invalid canonical or national format",
);
pub(crate) const UNKNOWN_COUNTRY: (&str, &str) = (
    "IBAN_COUNTRY_UNSUPPORTED",
    "IBAN country is absent from the configured registry",
);
pub(crate) const INVALID_CHECKSUM: (&str, &str) =
    ("IBAN_CHECKSUM_INVALID", "IBAN check digits do not match");

static CANONICAL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\A[A-Z]{2}[0-9]{2}[A-Z0-9]{1,30}\z").expect("valid IBAN shape"));
static NATIONAL_FORMAT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\A(?:[1-9][0-9]?![anc])+\z").expect("valid BBAN syntax"));
static PART: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"([1-9][0-9]?)!([anc])").expect("valid BBAN part syntax"));

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CountryFormat {
    country: String,
    bban: String,
}

pub(crate) enum Issue {
    Format,
    Country,
    Checksum,
}

pub(crate) struct Validator(HashMap<String, Regex>);

impl Validator {
    pub(crate) fn new(version: &str, formats: Vec<CountryFormat>) -> Result<Self, &'static str> {
        if version.trim().is_empty() || version.chars().take(129).count() > 128 {
            return Err("expected a non-blank IBAN registry version of at most 128 characters");
        }
        if !(1..=676).contains(&formats.len()) {
            return Err("expected between 1 and 676 national IBAN formats");
        }
        let mut countries = HashMap::with_capacity(formats.len());
        for format in formats {
            if format.country.len() != 2
                || !format.country.bytes().all(|byte| byte.is_ascii_uppercase())
                || format.bban.len() > 90
                || !NATIONAL_FORMAT.is_match(&format.bban)
            {
                return Err("invalid national IBAN format");
            }
            let mut size = 0;
            let mut pattern = String::from(r"\A");
            for entry in PART.captures_iter(&format.bban) {
                let count = &entry[1];
                size += count
                    .parse::<usize>()
                    .expect("a BBAN count is one or two digits");
                if size > 30 {
                    return Err("the BBAN format must describe at most 30 characters");
                }
                pattern.push_str(match &entry[2] {
                    "a" => "[A-Z]",
                    "n" => "[0-9]",
                    _ => "[A-Z0-9]",
                });
                pattern.push('{');
                pattern.push_str(count);
                pattern.push('}');
            }
            pattern.push_str(r"\z");
            let pattern = Regex::new(&pattern).map_err(|_| "invalid national IBAN format")?;
            if countries.insert(format.country, pattern).is_some() {
                return Err("the IBAN registry contains duplicate countries");
            }
        }
        Ok(Self(countries))
    }

    pub(crate) fn issue(&self, input: &str) -> Option<Issue> {
        if !CANONICAL.is_match(input) {
            return Some(Issue::Format);
        }
        let Some(national) = self.0.get(&input[..2]) else {
            return Some(Issue::Country);
        };
        if !national.is_match(&input[4..]) {
            return Some(Issue::Format);
        }
        let check_digits = &input.as_bytes()[2..4];
        let check = (check_digits[0] - b'0') * 10 + (check_digits[1] - b'0');
        let (prefix, bban) = input.as_bytes().split_at(4);
        let remainder = bban.iter().chain(prefix).fold(0_u16, |remainder, &byte| {
            if byte.is_ascii_digit() {
                (remainder * 10 + u16::from(byte - b'0')) % 97
            } else {
                (remainder * 100 + u16::from(byte - b'A' + 10)) % 97
            }
        });
        (!(2..=98).contains(&check) || remainder != 1).then_some(Issue::Checksum)
    }
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Spacing {
    Ascii,
    #[default]
    Common,
}

impl Spacing {
    fn separator(self, value: char) -> bool {
        value == ' ' || (matches!(self, Self::Common) && matches!(value, '\u{a0}' | '\u{202f}'))
    }

    pub(crate) fn normalize(self, input: &str) -> Option<Cow<'_, str>> {
        let mut changed = false;
        let mut has_digit_or_letter = false;
        for value in input.chars() {
            if self.separator(value) {
                changed = true;
            } else if value.is_ascii_alphanumeric() {
                has_digit_or_letter = true;
                changed |= value.is_ascii_lowercase();
            } else {
                return None;
            }
        }
        if !has_digit_or_letter {
            return None;
        }
        if changed {
            Some(Cow::Owned(
                input
                    .chars()
                    .filter(|&value| !self.separator(value))
                    .map(|value| value.to_ascii_uppercase())
                    .collect(),
            ))
        } else {
            Some(Cow::Borrowed(input))
        }
    }
}

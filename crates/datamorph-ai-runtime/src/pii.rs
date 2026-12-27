use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::LazyLock;

use datamorph_ai_contract::ErrorCode;
use regex::Regex;
use serde_json::value::{RawValue, to_raw_value};

const REDACTED: &str = "[redacted]";

// Deliberately conservative heuristics. Field disclosure remains the authorization boundary.
static PATTERNS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?i)[a-z0-9.!#$%&'*+/=?^_`{|}~-]+@[a-z0-9-]+(?:\.[a-z0-9-]+)+",
        r"|\+[1-9](?:[ .()-]*[0-9]){6,14}\b",
        r"|\bbearer[ \t]+[a-z0-9._~+/=-]{8,}",
    ))
    .expect("static PII patterns")
});

/// Mask recognized email addresses, international phone numbers and bearer values.
/// Host-classified fields should be omitted or redacted in full.
pub fn mask_pii(text: &str) -> Cow<'_, str> {
    PATTERNS.replace_all(text, REDACTED)
}

pub(crate) fn redact_field() -> &'static str {
    REDACTED
}

pub(crate) fn mask_json(value: &RawValue, depth: usize) -> Result<Box<RawValue>, ErrorCode> {
    let bad = |_| ErrorCode::SecurityViolation;
    if depth > 64 {
        return Err(ErrorCode::SecurityViolation);
    }
    match value.get().as_bytes().first() {
        Some(b'"') => {
            let text: String = serde_json::from_str(value.get()).map_err(bad)?;
            to_raw_value(&mask_pii(&text)).map_err(bad)
        }
        Some(b'{') => {
            let object: BTreeMap<String, &RawValue> =
                serde_json::from_str(value.get()).map_err(bad)?;
            let object = object.into_iter().map(|(key, value)| {
                let key = mask_pii(&key).into_owned();
                Ok((key, mask_json(value, depth + 1)?))
            });
            let mut fields = BTreeMap::new();
            for entry in object {
                let (key, value) = entry?;
                if fields.insert(key, value).is_some() {
                    return Err(ErrorCode::SecurityViolation);
                }
            }
            to_raw_value(&fields).map_err(bad)
        }
        Some(b'[') => {
            let array: Vec<&RawValue> = serde_json::from_str(value.get()).map_err(bad)?;
            let array = array
                .into_iter()
                .map(|value| mask_json(value, depth + 1))
                .collect::<Result<Vec<_>, _>>()?;
            to_raw_value(&array).map_err(bad)
        }
        _ => Ok(value.to_owned()),
    }
}

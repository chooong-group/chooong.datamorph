use serde::Deserialize;

use super::*;

enum Issue {
    Format,
    Country,
    Checksum,
}

fn validate(text: &str) -> Option<Issue> {
    let bytes = text.as_bytes();
    if !(4..=15).contains(&bytes.len())
        || !bytes[..2].iter().all(u8::is_ascii_uppercase)
        || !bytes[2..]
            .iter()
            .all(|byte| byte.is_ascii_digit() || byte.is_ascii_uppercase())
        || text == "PL0000000000"
    {
        return Some(Issue::Format);
    }
    let (country, identifier) = text.split_at(2);
    if !super::vies::COUNTRIES.contains(&country) {
        return Some(Issue::Country);
    }
    // The pinned reference's Irish check letters are W and A–V.
    if country == "IE"
        && identifier
            .as_bytes()
            .iter()
            .skip(7)
            .any(|byte| matches!(byte, b'X'..=b'Z'))
    {
        return Some(Issue::Format);
    }
    match eu_vat::Vat::parse(text) {
        Ok(vat) if vat.country().code() == country && vat.number() == identifier => None,
        Err(eu_vat::Error::BadChecksum) => Some(Issue::Checksum),
        _ => Some(Issue::Format),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NoParams {}

pub(super) fn register(registry: &mut PluginRegistry<&'static str, Plugin>) {
    let bind = |_: NoParams| {
        Ok(|inputs: &[Input<'_>]| {
            let source = &inputs[0];
            let values = source.array::<Utf8ViewArray>()?;
            let len = values.len();
            let mut format = MutableBooleanArray::with_capacity(len);
            let mut country = MutableBooleanArray::with_capacity(len);
            let mut checksum = MutableBooleanArray::with_capacity(len);
            for value in values.iter() {
                let issue = value.and_then(validate);
                format.push_value(matches!(issue, Some(Issue::Format)));
                country.push_value(matches!(issue, Some(Issue::Country)));
                checksum.push_value(matches!(issue, Some(Issue::Checksum)));
            }
            let issues = [
                (
                    format,
                    "VAT_FORMAT_INVALID",
                    "Expected a canonical VAT ID for its country",
                ),
                (
                    country,
                    "VAT_COUNTRY_UNSUPPORTED",
                    "VAT country is outside the supported EU and XI prefixes",
                ),
                (
                    checksum,
                    "VAT_CHECKSUM_INVALID",
                    "VAT check digit does not match",
                ),
            ]
            .map(|(mask, code, message)| NativeIssue {
                mask: mask.into(),
                code: Cow::Borrowed(code),
                message: Cow::Borrowed(message),
                field: None,
                raw_value_field: None,
                raw_values: None,
            })
            .into();
            Ok(NativeResult {
                value: source.values.to_boxed(),
                issues,
            })
        })
    };
    super::register(
        registry,
        "tax.vat.validate",
        VALUE_STRING,
        IssueMode::Declared,
        bind,
    );
}

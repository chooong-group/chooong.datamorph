//! Offline contact normalization using the bundled plugin's syntax contracts.

use std::borrow::Cow;
use std::sync::LazyLock;

use regex::Regex;

pub const PHONE_ID: &str = "contact.phone.normalize";
pub const EMAIL_ID: &str = "contact.email.normalize";
pub const PHONE_INVALID: (&str, &str) =
    ("PHONE_FORMAT_INVALID", "Expected an international number");
pub const EMAIL_INVALID: (&str, &str) = ("EMAIL_FORMAT_INVALID", "Expected a plain ASCII mailbox");

static PHONE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\A(?:\+|00)[1-9][0-9]*(?:[ .\-\x{00A0}\x{202F}]*(?:[0-9]+|\([0-9]+\)))*\z")
        .expect("bundled phone syntax is valid")
});
static EMAIL: LazyLock<Regex> = LazyLock::new(|| {
    let atom = r"[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+";
    let label = r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?";
    Regex::new(&format!(r"\A{atom}(?:\.{atom})*@{label}(?:\.{label})+\z"))
        .expect("bundled email syntax is valid")
});

pub(crate) fn phone(input: &str) -> Option<Cow<'_, str>> {
    let input = input.trim_matches([' ', '\u{a0}', '\u{202f}']);
    let subscriber = input
        .strip_prefix('+')
        .or_else(|| input.strip_prefix("00"))?;
    let mut digits = subscriber.bytes().filter(u8::is_ascii_digit);
    // Reject oversized output before construction and require at least two digits.
    if !(2..=15).contains(&digits.by_ref().take(16).count())
        || !PHONE.is_match(input)
        || input.contains("(0)")
    {
        return None;
    }
    let normalized = std::iter::once('+')
        .chain(
            subscriber
                .bytes()
                .filter(u8::is_ascii_digit)
                .map(char::from),
        )
        .collect();
    Some(Cow::Owned(normalized))
}

pub(crate) fn email(input: &str) -> Option<Cow<'_, str>> {
    let input = input.trim_matches(' ');
    if input.len() > 254 || !EMAIL.is_match(input) {
        return None;
    }
    let (local, domain) = input.split_once('@')?;
    if local.len() > 64 {
        return None;
    }
    if domain.bytes().any(|byte| byte.is_ascii_uppercase()) {
        Some(Cow::Owned(format!(
            "{local}@{}",
            domain.to_ascii_lowercase()
        )))
    } else {
        Some(Cow::Borrowed(input))
    }
}

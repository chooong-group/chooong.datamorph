//! GTIN validation and normalization.

pub const VALIDATE_ID: &str = "commerce.gtin.validate";
pub const NORMALIZE_ID: &str = "commerce.gtin.normalize";
pub const FORMAT_INVALID: (&str, &str) = (
    "GTIN_FORMAT_INVALID",
    "Expected 8, 12, 13 or 14 ASCII digits",
);
pub const CHECKSUM_INVALID: (&str, &str) =
    ("GTIN_CHECKSUM_INVALID", "GTIN check digit does not match");

pub(crate) fn canonical_shape(value: &str) -> bool {
    matches!(value.len(), 8 | 12..=14) && value.bytes().all(|byte| byte.is_ascii_digit())
}

pub(crate) fn checksum_matches(shaped: &str) -> bool {
    shaped
        .bytes()
        .rev()
        .enumerate()
        .map(|(index, digit)| u16::from(digit - b'0') * if index % 2 == 0 { 1 } else { 3 })
        .sum::<u16>()
        % 10
        == 0
}

//! Additional lossless scalar conversions used by text sources.

use std::fmt;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;

#[derive(Debug, PartialEq, Eq)]
pub enum InvalidScalarText {
    Boolean,
    Binary,
}

impl fmt::Display for InvalidScalarText {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Boolean => "expected true or false",
            Self::Binary => "expected canonical base64",
        })
    }
}

impl std::error::Error for InvalidScalarText {}

pub fn parse_boolean(value: &str) -> Result<bool, InvalidScalarText> {
    match value {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(InvalidScalarText::Boolean),
    }
}

pub fn decode_binary(value: &str) -> Result<Vec<u8>, InvalidScalarText> {
    STANDARD
        .decode(value)
        .map_err(|_| InvalidScalarText::Binary)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_base64_requires_padding_and_zero_trailing_bits() {
        assert_eq!(decode_binary(""), Ok(Vec::new()));
        assert_eq!(decode_binary("YQ=="), Ok(vec![b'a']));
        for invalid in ["YR==", "YQ", "YQ===", "YQ==\n", "_w=="] {
            assert_eq!(decode_binary(invalid), Err(InvalidScalarText::Binary));
        }
    }
}

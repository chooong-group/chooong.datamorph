//! Exact regional decimal parsing for Arrow string batches.

use std::fmt;

use polars_arrow::array::{
    BooleanArray, MutableBooleanArray, MutablePrimitiveArray, PrimitiveArray, Utf8ViewArray,
};
use polars_arrow::datatypes::ArrowDataType;
use serde::Deserialize;

use crate::dtypes::MAX_DECIMAL_PRECISION;
use crate::numeric_text::FixedPoint;

pub const PARSE_DECIMAL_ID: &str = "core.number.parse_decimal";
pub const NUMBER_INVALID: &str = "NUMBER_INVALID";
pub const NUMBER_INVALID_MESSAGE: &str =
    "Expected a regional decimal within the declared precision and scale";
pub const SAME_SEPARATORS: &str = "decimal and grouping separators must differ";
pub const SCALE_EXCEEDS_PRECISION: &str = "scale must not exceed precision";

#[derive(Clone, Copy, Deserialize)]
pub enum DecimalMark {
    #[serde(rename = ".")]
    Dot,
    #[serde(rename = ",")]
    Comma,
}

impl DecimalMark {
    pub(crate) fn as_char(self) -> char {
        match self {
            Self::Dot => '.',
            Self::Comma => ',',
        }
    }
}

#[derive(Clone, Copy, Deserialize)]
pub enum GroupingMark {
    #[serde(rename = ".")]
    Dot,
    #[serde(rename = ",")]
    Comma,
    #[serde(rename = " ")]
    Space,
    #[serde(rename = "\u{a0}")]
    NoBreakSpace,
    #[serde(rename = "\u{202f}")]
    NarrowNoBreakSpace,
    #[serde(rename = "'")]
    Apostrophe,
}

impl GroupingMark {
    pub(crate) fn as_char(self) -> char {
        match self {
            Self::Dot => '.',
            Self::Comma => ',',
            Self::Space => ' ',
            Self::NoBreakSpace => '\u{a0}',
            Self::NarrowNoBreakSpace => '\u{202f}',
            Self::Apostrophe => '\'',
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum RegionalDecimalError {
    SameSeparators,
    InvalidPrecision,
    ScaleExceedsPrecision,
}

impl fmt::Display for RegionalDecimalError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::SameSeparators => SAME_SEPARATORS,
            Self::InvalidPrecision => "precision must be in the supported Decimal range",
            Self::ScaleExceedsPrecision => SCALE_EXCEEDS_PRECISION,
        })
    }
}

impl std::error::Error for RegionalDecimalError {}

pub struct RegionalDecimal {
    decimal: char,
    grouping: Option<char>,
    precision: u8,
    scale: u8,
}

pub struct ParsedDecimals {
    pub values: PrimitiveArray<i128>,
    pub invalid: BooleanArray,
}

impl RegionalDecimal {
    pub fn new(
        decimal: DecimalMark,
        grouping: Option<GroupingMark>,
        precision: u8,
        scale: u8,
    ) -> Result<Self, RegionalDecimalError> {
        let decimal = decimal.as_char();
        let grouping = grouping.map(GroupingMark::as_char);
        if grouping == Some(decimal) {
            return Err(RegionalDecimalError::SameSeparators);
        }
        if !(1..=MAX_DECIMAL_PRECISION).contains(&precision) {
            return Err(RegionalDecimalError::InvalidPrecision);
        }
        if scale > precision {
            return Err(RegionalDecimalError::ScaleExceedsPrecision);
        }
        Ok(Self {
            decimal,
            grouping,
            precision,
            scale,
        })
    }

    fn parse(&self, text: &str, canonical: &mut String) -> Option<i128> {
        let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
        let (whole, fraction) = unsigned
            .split_once(self.decimal)
            .map_or((unsigned, None), |(whole, fraction)| {
                (whole, Some(fraction))
            });

        canonical.clear();
        if text.starts_with('-') {
            canonical.push('-');
        }
        let mut groups = whole
            .split(|character| Some(character) == self.grouping)
            .peekable();
        let first = groups.next()?;
        if first.is_empty() || !first.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        if groups.peek().is_some() && first.len() > 3 {
            return None;
        }
        let whole_limit = usize::from(self.precision - self.scale);
        let sign_len = canonical.len();
        let first = first.trim_start_matches('0');
        if first.len() > whole_limit {
            return None;
        }
        canonical.push_str(first);
        for group in groups {
            if group.len() != 3 || !group.bytes().all(|byte| byte.is_ascii_digit()) {
                return None;
            }
            let whole_len = canonical.len() - sign_len;
            let group = if whole_len == 0 {
                group.trim_start_matches('0')
            } else {
                group
            };
            if whole_len + group.len() > whole_limit {
                return None;
            }
            canonical.push_str(group);
        }
        if canonical.len() == sign_len {
            canonical.push('0');
        }
        if let Some(fraction) = fraction {
            if fraction.is_empty() {
                return None;
            }
            let fraction = fraction.trim_end_matches('0');
            if fraction.len() > usize::from(self.scale) {
                return None;
            }
            if !fraction.is_empty() {
                canonical.push('.');
                canonical.push_str(fraction);
            }
        }
        FixedPoint::parse(canonical, self.precision.into(), self.scale.into(), true)
            .ok()?
            .coefficient(self.scale.into())
    }

    /// Invalid text yields a null coefficient and an issue. Input nulls yield no issue.
    pub fn apply(&self, source: &Utf8ViewArray) -> ParsedDecimals {
        self.apply_with(source, |text| Some(text.trim()))
    }

    pub(crate) fn apply_with<'a>(
        &self,
        source: &'a Utf8ViewArray,
        amount: impl Fn(&'a str) -> Option<&'a str>,
    ) -> ParsedDecimals {
        let mut canonical = String::new();
        let mut values = MutablePrimitiveArray::<i128>::with_capacity_from(
            source.len(),
            ArrowDataType::Decimal(self.precision.into(), self.scale.into()),
        );
        let mut invalid = MutableBooleanArray::with_capacity(source.len());
        for text in source.iter() {
            let value = text
                .and_then(&amount)
                .and_then(|text| self.parse(text, &mut canonical));
            values.push(value);
            invalid.push_value(text.is_some() && value.is_none());
        }
        ParsedDecimals {
            values: values.into(),
            invalid: invalid.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_decimal_coefficients_and_distinguishes_null_from_invalid() {
        let parser = RegionalDecimal::new(
            DecimalMark::Comma,
            Some(GroupingMark::NarrowNoBreakSpace),
            38,
            2,
        )
        .unwrap();
        let input = Utf8ViewArray::from_slice([
            Some(" +000\u{202f}001,2300 "),
            Some("-999999999999999999999999999999999999,99"),
            Some("-0,00"),
            Some("1\u{202f}23,00"),
            Some("10,001"),
            Some("١,٢"),
            Some("1,2.0"),
            Some("1,"),
            Some("1.2"),
            None,
        ]);
        let parsed = parser.apply(&input);
        let expected = PrimitiveArray::from([
            Some(123_i128),
            Some(-(10_i128.pow(38) - 1)),
            Some(0),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        ])
        .to(ArrowDataType::Decimal(38, 2));
        assert_eq!(parsed.values, expected);
        assert_eq!(
            parsed.invalid,
            BooleanArray::from_slice([
                false, false, false, true, true, true, true, true, true, false
            ])
        );
    }

    #[test]
    fn checks_configuration_and_values_at_full_scale() {
        assert!(matches!(
            RegionalDecimal::new(DecimalMark::Dot, Some(GroupingMark::Dot), 2, 1),
            Err(RegionalDecimalError::SameSeparators)
        ));
        assert!(matches!(
            RegionalDecimal::new(DecimalMark::Dot, None, 2, 3),
            Err(RegionalDecimalError::ScaleExceedsPrecision)
        ));
        assert!(matches!(
            RegionalDecimal::new(DecimalMark::Dot, None, 39, 0),
            Err(RegionalDecimalError::InvalidPrecision)
        ));
        let parser = RegionalDecimal::new(DecimalMark::Dot, None, 38, 38).unwrap();
        let values = parser.apply(&Utf8ViewArray::from_slice([
            Some("0.99999999999999999999999999999999999999"),
            Some("1.0"),
        ]));
        assert_eq!(
            values.values,
            PrimitiveArray::from([Some(10_i128.pow(38) - 1), None])
                .to(ArrowDataType::Decimal(38, 38))
        );
        assert_eq!(values.invalid, BooleanArray::from_slice([false, true]));
    }
}

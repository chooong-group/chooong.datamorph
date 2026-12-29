//! Exact money parsing, formatting and rounding for native Arrow batches.

use std::cmp::Ordering;
use std::fmt::{self, Write};

use polars_arrow::array::{
    BooleanArray, MutableBinaryViewArray, PrimitiveArray, StructArray, Utf8ViewArray,
};
use polars_arrow::datatypes::{ArrowDataType, Field};
use serde::Deserialize;

use crate::currency::is_currency_code;
use crate::dtypes::MAX_DECIMAL_PRECISION;
use crate::regional_decimal::{DecimalMark, GroupingMark, RegionalDecimal, SAME_SEPARATORS};

pub const MONEY_PARSE_ID: &str = "core.money.parse";
pub const MONEY_FORMAT_ID: &str = "core.money.format";
pub const MONEY_ROUND_ID: &str = "core.money.round";
pub const MONEY_ROUND_SCALE_ERROR: &str = "params.scale must not exceed the input scale";
pub const MONEY_INVALID: &str = "MONEY_INVALID";
pub const MONEY_INVALID_MESSAGE: &str =
    "Amount or currency does not match the configured money format";

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Placement {
    Prefix,
    Suffix,
}

#[derive(Debug, PartialEq, Eq)]
pub enum MoneyFormatError {
    Currency,
    Symbol,
    Separator,
    SameSeparators,
    InvalidDecimal,
    ValueTooLarge,
}

impl fmt::Display for MoneyFormatError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Currency => "currency must have three uppercase ASCII letters",
            Self::Symbol => "params.symbol must not be empty or start or end with whitespace",
            Self::Separator => "separator must contain only permitted spaces",
            Self::SameSeparators => SAME_SEPARATORS,
            Self::InvalidDecimal => "input requires a supported Decimal dtype",
            Self::ValueTooLarge => "formatted value exceeds the Arrow string limit",
        })
    }
}

impl std::error::Error for MoneyFormatError {}

fn money_affix(
    currency: &str,
    symbol: Option<&str>,
    placement: Placement,
    separator: &str,
) -> Result<String, MoneyFormatError> {
    if !is_currency_code(currency) {
        return Err(MoneyFormatError::Currency);
    }
    let token = symbol.unwrap_or(currency);
    // The configuration contract uses Python's str.strip for the token.
    if token.is_empty()
        || token.trim_matches(|character: char| {
            character.is_whitespace() || matches!(character, '\u{1c}'..='\u{1f}')
        }) != token
    {
        return Err(MoneyFormatError::Symbol);
    }
    if !separator
        .chars()
        .all(|mark| matches!(mark, ' ' | '\u{a0}' | '\u{202f}'))
    {
        return Err(MoneyFormatError::Separator);
    }
    Ok(match placement {
        Placement::Prefix => [token, separator].concat(),
        Placement::Suffix => [separator, token].concat(),
    })
}

pub struct MoneyParser {
    amount: RegionalDecimal,
    currency: String,
    placement: Placement,
    affix: String,
}

pub struct ParsedMoney {
    pub values: StructArray,
    pub invalid: BooleanArray,
}

impl MoneyParser {
    pub fn new(
        amount: RegionalDecimal,
        currency: String,
        symbol: Option<&str>,
        placement: Placement,
        separator: &str,
    ) -> Result<Self, MoneyFormatError> {
        let affix = money_affix(&currency, symbol, placement, separator)?;
        Ok(Self {
            amount,
            currency,
            placement,
            affix,
        })
    }

    pub fn apply(&self, source: &Utf8ViewArray) -> ParsedMoney {
        let parsed = self.amount.apply_with(source, |text| match self.placement {
            Placement::Prefix => text.trim().strip_prefix(&self.affix),
            Placement::Suffix => text.trim().strip_suffix(&self.affix),
        });
        let mut currency = MutableBinaryViewArray::with_capacity(source.len());
        for value in parsed.values.iter() {
            currency.push(value.map(|_| self.currency.as_str()));
        }
        let currency: Utf8ViewArray = currency.into();
        let dtype = ArrowDataType::Struct(vec![
            Field::new("amount".into(), parsed.values.dtype().clone(), true),
            Field::new("currency".into(), ArrowDataType::Utf8View, true),
        ]);
        let validity = parsed.values.validity().cloned();
        let values = StructArray::new(
            dtype,
            source.len(),
            vec![Box::new(parsed.values), Box::new(currency)],
            validity,
        );
        ParsedMoney {
            values,
            invalid: parsed.invalid,
        }
    }
}

pub struct MoneyFormatter {
    decimal: char,
    grouping: Option<char>,
    placement: Placement,
    affix: String,
}

impl MoneyFormatter {
    pub fn new(
        decimal: DecimalMark,
        grouping: Option<GroupingMark>,
        currency: &str,
        symbol: Option<&str>,
        placement: Placement,
        separator: &str,
    ) -> Result<Self, MoneyFormatError> {
        let decimal = decimal.as_char();
        let grouping = grouping.map(GroupingMark::as_char);
        if grouping == Some(decimal) {
            return Err(MoneyFormatError::SameSeparators);
        }
        let affix = money_affix(currency, symbol, placement, separator)?;
        Ok(Self {
            decimal,
            grouping,
            placement,
            affix,
        })
    }

    pub fn apply(&self, source: &PrimitiveArray<i128>) -> Result<Utf8ViewArray, MoneyFormatError> {
        let scale = decimal_scale(source.dtype()).ok_or(MoneyFormatError::InvalidDecimal)?;
        let mut output = MutableBinaryViewArray::with_capacity(source.len());
        let mut digits = String::new();
        let mut text = String::new();
        for coefficient in source.iter() {
            let Some(&coefficient) = coefficient else {
                output.push_null();
                continue;
            };
            digits.clear();
            write!(
                digits,
                "{:0width$}",
                coefficient.unsigned_abs(),
                width = scale + 1
            )
            .expect("formatting into a String cannot fail");
            let (whole, fraction) = digits.split_at(digits.len() - scale);
            text.clear();
            if matches!(self.placement, Placement::Prefix) {
                text.push_str(&self.affix);
            }
            if coefficient < 0 {
                text.push('-');
            }
            if let Some(mark) = self.grouping {
                let first = (whole.len() - 1) % 3 + 1;
                let (leading, mut groups) = whole.split_at(first);
                text.push_str(leading);
                while !groups.is_empty() {
                    let (group, rest) = groups.split_at(3);
                    text.push(mark);
                    text.push_str(group);
                    groups = rest;
                }
            } else {
                text.push_str(whole);
            }
            if scale != 0 {
                text.push(self.decimal);
                text.push_str(fraction);
            }
            if matches!(self.placement, Placement::Suffix) {
                text.push_str(&self.affix);
            }
            u32::try_from(text.len()).map_err(|_| MoneyFormatError::ValueTooLarge)?;
            output.push_value(text.as_str());
        }
        Ok(output.into())
    }
}

pub(crate) fn decimal_scale(dtype: &ArrowDataType) -> Option<usize> {
    match *dtype {
        ArrowDataType::Decimal(precision, scale)
            if (1..=usize::from(MAX_DECIMAL_PRECISION)).contains(&precision)
                && scale <= precision =>
        {
            Some(scale)
        }
        _ => None,
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rounding {
    HalfToEven,
    HalfAwayFromZero,
}

impl Rounding {
    /// Round a signed coefficient by an even power-of-ten divisor.
    pub(crate) fn round_by(self, coefficient: i128, divisor: i128) -> i128 {
        let quotient = coefficient / divisor;
        let remainder = (coefficient % divisor).abs();
        let round_up = match remainder.cmp(&(divisor / 2)) {
            Ordering::Less => false,
            Ordering::Greater => true,
            Ordering::Equal => matches!(self, Self::HalfAwayFromZero) || quotient % 2 != 0,
        };
        quotient + if round_up { coefficient.signum() } else { 0 }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum MoneyRoundError {
    InvalidDecimal,
    ScaleExceedsInput,
}

impl fmt::Display for MoneyRoundError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidDecimal => "input requires a supported Decimal dtype",
            Self::ScaleExceedsInput => MONEY_ROUND_SCALE_ERROR,
        })
    }
}

impl std::error::Error for MoneyRoundError {}

/// Round to the requested scale and return Decimal(38, scale).
pub fn round_money(
    source: &PrimitiveArray<i128>,
    scale: u8,
    mode: Rounding,
) -> Result<PrimitiveArray<i128>, MoneyRoundError> {
    let input_scale = decimal_scale(source.dtype()).ok_or(MoneyRoundError::InvalidDecimal)?;
    let max_precision = usize::from(MAX_DECIMAL_PRECISION);
    let scale = usize::from(scale);
    let dropped = input_scale
        .checked_sub(scale)
        .ok_or(MoneyRoundError::ScaleExceedsInput)?;
    let target = ArrowDataType::Decimal(max_precision, scale);
    if dropped == 0 {
        return Ok(source.clone().to(target));
    }

    // Both scales are at most 38. Dividing first leaves room for a carry
    // even when an amount is only one coefficient below a power of ten.
    let divisor = 10_i128.pow(u32::try_from(dropped).expect("Decimal scale fits in u32"));
    let rounded = source
        .iter()
        .map(|value| value.map(|&coefficient| mode.round_by(coefficient, divisor)));
    Ok(PrimitiveArray::from_trusted_len_iter(rounded).to(target))
}

#[cfg(test)]
mod tests {
    use polars_arrow::array::Array;

    use super::*;

    #[test]
    fn formats_signed_values_and_all_fraction_digits_with_literal_grouping() {
        let formatter = MoneyFormatter::new(
            DecimalMark::Comma,
            Some(GroupingMark::NarrowNoBreakSpace),
            "EUR",
            Some("€"),
            Placement::Suffix,
            "\u{a0}",
        )
        .unwrap();
        let decimal = PrimitiveArray::from([Some(-1234560_i128), Some(1), Some(0), None])
            .to(ArrowDataType::Decimal(38, 3));
        assert_eq!(
            formatter.apply(&decimal).unwrap(),
            Utf8ViewArray::from_slice([
                Some("-1\u{202f}234,560\u{a0}€"),
                Some("0,001\u{a0}€"),
                Some("0,000\u{a0}€"),
                None,
            ]),
        );
        let full_scale = PrimitiveArray::from_slice([1_i128]).to(ArrowDataType::Decimal(38, 38));
        let expected = format!("0,{}1\u{a0}€", "0".repeat(37));
        assert_eq!(formatter.apply(&full_scale).unwrap().value(0), expected);

        let prefix = MoneyFormatter::new(
            DecimalMark::Dot,
            Some(GroupingMark::Apostrophe),
            "CHF",
            None,
            Placement::Prefix,
            "",
        )
        .unwrap();
        let integers =
            PrimitiveArray::from_slice([-1234567_i128, 12]).to(ArrowDataType::Decimal(38, 0));
        assert_eq!(
            prefix.apply(&integers).unwrap(),
            Utf8ViewArray::from_slice_values(["CHF-1'234'567", "CHF12"]),
        );
        assert_eq!(
            prefix.apply(&integers.to(ArrowDataType::Int128)),
            Err(MoneyFormatError::InvalidDecimal),
        );
        assert!(matches!(
            MoneyFormatter::new(
                DecimalMark::Dot,
                Some(GroupingMark::Dot),
                "CHF",
                None,
                Placement::Prefix,
                ""
            ),
            Err(MoneyFormatError::SameSeparators),
        ));
    }

    #[test]
    fn rounds_signed_ties_and_carries_at_maximum_scale() {
        let half = 5 * 10_i128.pow(37);
        let limit = 10_i128.pow(38) - 1;
        let source = PrimitiveArray::from([
            Some(half - 1),
            Some(half),
            Some(-half),
            Some(half + 1),
            Some(limit),
            Some(-limit),
            None,
        ])
        .to(ArrowDataType::Decimal(38, 38));
        let dtype = ArrowDataType::Decimal(38, 0);
        for (mode, positive_tie, negative_tie) in [
            (Rounding::HalfToEven, 0, 0),
            (Rounding::HalfAwayFromZero, 1, -1),
        ] {
            let output = round_money(&source, 0, mode).unwrap();
            let expected = PrimitiveArray::from([
                Some(0_i128),
                Some(positive_tie),
                Some(negative_tie),
                Some(1),
                Some(1),
                Some(-1),
                None,
            ])
            .to(dtype.clone());
            assert_eq!(output, expected);
        }
        let odd =
            PrimitiveArray::from_slice([15_i128, -15, 25, -25]).to(ArrowDataType::Decimal(3, 1));
        assert_eq!(
            round_money(&odd, 0, Rounding::HalfToEven).unwrap(),
            PrimitiveArray::from_slice([2_i128, -2, 2, -2]).to(dtype),
        );
    }

    #[test]
    fn checks_input_dtype_and_target_scale_and_shares_unchanged_coefficients() {
        let source = PrimitiveArray::from([Some(-123_i128), None]);
        assert_eq!(
            round_money(&source, 1, Rounding::HalfToEven),
            Err(MoneyRoundError::InvalidDecimal),
        );
        let decimal = source.to(ArrowDataType::Decimal(10, 2));
        assert_eq!(
            round_money(&decimal, 3, Rounding::HalfToEven),
            Err(MoneyRoundError::ScaleExceedsInput),
        );
        let output = round_money(&decimal, 2, Rounding::HalfToEven).unwrap();
        assert_eq!(output.dtype(), &ArrowDataType::Decimal(38, 2));
        assert_eq!(output.values().as_ptr(), decimal.values().as_ptr());
        assert_eq!(output.validity(), decimal.validity());
    }

    #[test]
    fn parses_exact_affixes_and_marks_invalid_structs() {
        let amount = RegionalDecimal::new(
            DecimalMark::Comma,
            Some(GroupingMark::NarrowNoBreakSpace),
            38,
            2,
        )
        .unwrap();
        let parser =
            MoneyParser::new(amount, "EUR".into(), Some("€"), Placement::Suffix, "\u{a0}").unwrap();
        let input = Utf8ViewArray::from_slice([
            Some(" -1\u{202f}234,5600\u{a0}€ "),
            Some("999999999999999999999999999999999999,99\u{a0}€"),
            Some("1,20\u{a0}\u{a0}€"),
            Some("1,20 €"),
            Some("1,20\u{a0}EUR"),
            Some("1,001\u{a0}€"),
            None,
        ]);
        let output = parser.apply(&input);
        let fields = output.values.values();
        let amounts = PrimitiveArray::from([
            Some(-123456_i128),
            Some(10_i128.pow(38) - 1),
            None,
            None,
            None,
            None,
            None,
        ])
        .to(ArrowDataType::Decimal(38, 2));
        let codes =
            Utf8ViewArray::from_slice([Some("EUR"), Some("EUR"), None, None, None, None, None]);
        assert_eq!(fields[0].as_ref(), &amounts as &dyn Array);
        assert_eq!(fields[1].as_ref(), &codes as &dyn Array);
        assert_eq!(output.values.validity(), amounts.validity());
        assert_eq!(
            output.invalid,
            BooleanArray::from_slice([false, false, true, true, true, true, false])
        );
    }

    #[test]
    fn accepts_empty_separator_and_rejects_bad_configuration() {
        let amount = || RegionalDecimal::new(DecimalMark::Dot, None, 4, 2).unwrap();
        let parser = MoneyParser::new(amount(), "USD".into(), None, Placement::Prefix, "").unwrap();
        let values = parser.apply(&Utf8ViewArray::from_slice([
            Some("USD+1.00"),
            Some("USD 1.00"),
        ]));
        assert_eq!(values.invalid, BooleanArray::from_slice([false, true]));
        for (code, symbol, separator, error) in [
            ("usd", None, "", MoneyFormatError::Currency),
            ("USD", Some(" $"), "", MoneyFormatError::Symbol),
            ("USD", None, "\t", MoneyFormatError::Separator),
        ] {
            assert!(matches!(
                MoneyParser::new(amount(), code.into(), symbol, Placement::Prefix, separator),
                Err(actual) if actual == error,
            ));
        }
    }
}

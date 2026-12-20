//! Exact money parsing for native Arrow string batches.

use std::fmt;

use polars_arrow::array::{BooleanArray, MutableBinaryViewArray, StructArray, Utf8ViewArray};
use polars_arrow::datatypes::{ArrowDataType, Field};
use serde::Deserialize;

use crate::regional_decimal::RegionalDecimal;

pub const MONEY_PARSE_ID: &str = "core.money.parse";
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
}

impl fmt::Display for MoneyFormatError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Currency => "currency must have three uppercase ASCII letters",
            Self::Symbol => "params.symbol must not be empty or start or end with whitespace",
            Self::Separator => "separator must contain only permitted spaces",
        })
    }
}

impl std::error::Error for MoneyFormatError {}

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
        if currency.len() != 3 || !currency.bytes().all(|byte| byte.is_ascii_uppercase()) {
            return Err(MoneyFormatError::Currency);
        }
        let token = symbol.unwrap_or(&currency);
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
        let affix = match placement {
            Placement::Prefix => [token, separator].concat(),
            Placement::Suffix => [separator, token].concat(),
        };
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

#[cfg(test)]
mod tests {
    use polars_arrow::array::{Array, PrimitiveArray};

    use crate::regional_decimal::{DecimalMark, GroupingMark};

    use super::*;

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

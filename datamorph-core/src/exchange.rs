//! Exact directed exchange-rate conversion on Arrow batches.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::fmt;

use polars_arrow::array::{
    BooleanArray, MutableBooleanArray, MutablePrimitiveArray, PrimitiveArray, Utf8ViewArray,
};
use polars_arrow::datatypes::ArrowDataType;

use crate::currency::{CURRENCY_UNKNOWN, is_currency_code};
use crate::dtypes::MAX_DECIMAL_PRECISION;
use crate::minor_units::{MAX_CURRENCY_EXPONENT, MinorUnitExponent, MinorUnitsError};
use crate::money::{Rounding, decimal_scale};
use crate::numeric_text::FixedPoint;

pub const CURRENCY_CONVERT_ID: &str = "core.currency.convert";
pub const UNKNOWN_SOURCE: (&str, &str) = (CURRENCY_UNKNOWN, "Currency is absent from the snapshot");
pub const UNDEFINED_SOURCE: (&str, &str) = (
    "CURRENCY_MINOR_UNITS_UNDEFINED",
    "Currency has no minor units",
);
pub const RATE_MISSING: (&str, &str) = (
    "CURRENCY_RATE_MISSING",
    "No directed exchange rate is configured",
);
pub const INTERMEDIATE_RANGE_ERROR: &str = "input Decimal precision and target rates at their common scale exceed the exact Int128 intermediate range";

pub struct RateQuote<'a> {
    pub source: &'a str,
    pub target: &'a str,
    pub rate: &'a str,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ExchangeError {
    InvalidInputDecimal,
    InvalidSnapshot,
    Currency(MinorUnitsError),
    InvalidTargetPrecision,
    DuplicatePair,
    InvalidRate,
    NonPositiveRate,
    SameCurrencyRate,
    IntermediateRange,
    InputChanged,
}

impl fmt::Display for ExchangeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidInputDecimal => "input requires a supported Decimal dtype",
            Self::InvalidSnapshot => "currency snapshot contains an invalid code or exponent",
            Self::Currency(error) => return fmt::Display::fmt(error, formatter),
            Self::InvalidTargetPrecision => {
                "target precision must accommodate the currency exponent"
            }
            Self::DuplicatePair => "the rate snapshot contains duplicate directed pairs",
            Self::InvalidRate => "expected a fixed-point rate within the maximum Decimal precision",
            Self::NonPositiveRate => "exchange rates must be positive",
            Self::SameCurrencyRate => "same-currency rates must equal one",
            Self::IntermediateRange => INTERMEDIATE_RANGE_ERROR,
            Self::InputChanged => {
                "currency conversion inputs differ from the bound schema or length"
            }
        })
    }
}

impl std::error::Error for ExchangeError {}

pub(crate) struct Rate {
    pub(crate) coefficient: i128,
    pub(crate) scale: u32,
}

impl RateQuote<'_> {
    pub(crate) fn fixed_point(&self) -> Result<Rate, ExchangeError> {
        if self.rate.len() > 128 || self.rate.starts_with(['-', '+']) {
            return Err(ExchangeError::InvalidRate);
        }
        let scale = self
            .rate
            .split_once('.')
            .map_or(0, |(_, fraction)| fraction.trim_end_matches('0').len());
        let digits = FixedPoint::parse(self.rate, MAX_DECIMAL_PRECISION.into(), scale, true)
            .map_err(|_| ExchangeError::InvalidRate)?;
        let scale = u32::try_from(scale).map_err(|_| ExchangeError::InvalidRate)?;
        let coefficient = digits
            .coefficient(scale)
            .ok_or(ExchangeError::InvalidRate)?;
        if coefficient == 0 {
            return Err(ExchangeError::NonPositiveRate);
        }
        if self.source == self.target && (coefficient != 1 || scale != 0) {
            return Err(ExchangeError::SameCurrencyRate);
        }
        Ok(Rate { coefficient, scale })
    }
}

enum SourceRate {
    Undefined,
    Missing,
    Found(i128),
}

enum ProductScale {
    Multiply(i128),
    Divide(i128, Rounding),
    Zero,
}

#[derive(Clone, Copy)]
enum Issue {
    Unknown,
    Undefined,
    Missing,
    Overflow,
}

pub struct Exchange {
    input: ArrowDataType,
    output: ArrowDataType,
    input_limit: i128,
    output_limit: i128,
    rates: HashMap<String, SourceRate>,
    scaling: ProductScale,
}

pub struct ExchangedAmounts {
    pub values: PrimitiveArray<i128>,
    pub unknown: BooleanArray,
    pub undefined: BooleanArray,
    pub rate_missing: BooleanArray,
    pub overflow: BooleanArray,
}

impl Exchange {
    pub fn bind<'a>(
        input: &ArrowDataType,
        target: &str,
        precision: u8,
        mode: Rounding,
        currencies: &HashMap<String, Option<u8>>,
        quotes: impl IntoIterator<Item = RateQuote<'a>>,
    ) -> Result<Self, ExchangeError> {
        let scale = decimal_scale(input).ok_or(ExchangeError::InvalidInputDecimal)?;
        let ArrowDataType::Decimal(input_precision, _) = *input else {
            return Err(ExchangeError::InvalidInputDecimal);
        };
        let scale = u32::try_from(scale).map_err(|_| ExchangeError::InvalidInputDecimal)?;
        let input_precision =
            u32::try_from(input_precision).map_err(|_| ExchangeError::InvalidInputDecimal)?;
        if currencies.iter().any(|(code, exponent)| {
            !is_currency_code(code) || exponent.is_some_and(|value| value > MAX_CURRENCY_EXPONENT)
        }) {
            return Err(ExchangeError::InvalidSnapshot);
        }
        let target_scale = MinorUnitExponent::from_snapshot(target, currencies)
            .map_err(ExchangeError::Currency)?
            .value();
        if !(1..=MAX_DECIMAL_PRECISION).contains(&precision) || precision < target_scale {
            return Err(ExchangeError::InvalidTargetPrecision);
        }

        let mut pairs = HashSet::new();
        let mut selected = Vec::new();
        let mut common_scale = 0;
        for quote in quotes {
            if !pairs.insert((quote.source, quote.target)) {
                return Err(ExchangeError::DuplicatePair);
            }
            MinorUnitExponent::from_snapshot(quote.source, currencies)
                .map_err(ExchangeError::Currency)?;
            MinorUnitExponent::from_snapshot(quote.target, currencies)
                .map_err(ExchangeError::Currency)?;
            let rate = quote.fixed_point()?;
            if quote.target == target {
                common_scale = common_scale.max(rate.scale);
                selected.push((quote.source, rate));
            }
        }
        let input_limit = 10_i128.pow(input_precision) - 1;
        let max_rate = i128::MAX / input_limit;
        let mut rates: HashMap<_, _> = currencies
            .iter()
            .map(|(code, exponent)| {
                let rate = if exponent.is_some() {
                    SourceRate::Missing
                } else {
                    SourceRate::Undefined
                };
                (code.clone(), rate)
            })
            .collect();
        for (code, rate) in selected {
            let coefficient = rate
                .coefficient
                .checked_mul(10_i128.pow(common_scale - rate.scale))
                .filter(|&value| value <= max_rate)
                .ok_or(ExchangeError::IntermediateRange)?;
            rates.insert(code.to_owned(), SourceRate::Found(coefficient));
        }
        let product_scale = scale + common_scale;
        let target_scale = u32::from(target_scale);
        let difference = target_scale.abs_diff(product_scale);
        let scaling = match target_scale.cmp(&product_scale) {
            Ordering::Equal | Ordering::Greater => ProductScale::Multiply(10_i128.pow(difference)),
            Ordering::Less if difference > u32::from(MAX_DECIMAL_PRECISION) => ProductScale::Zero,
            Ordering::Less => ProductScale::Divide(10_i128.pow(difference), mode),
        };
        Ok(Self {
            input: input.clone(),
            output: ArrowDataType::Decimal(precision.into(), target_scale as usize),
            input_limit,
            output_limit: 10_i128.pow(precision.into()) - 1,
            rates,
            scaling,
        })
    }

    fn convert(&self, amount: i128, code: &str) -> Result<i128, Issue> {
        let rate = match self.rates.get(code) {
            None => return Err(Issue::Unknown),
            Some(SourceRate::Undefined) => return Err(Issue::Undefined),
            Some(SourceRate::Missing) => return Err(Issue::Missing),
            Some(SourceRate::Found(rate)) => *rate,
        };
        if !(-self.input_limit..=self.input_limit).contains(&amount) {
            return Err(Issue::Overflow);
        }
        let product = amount * rate;
        let result = match self.scaling {
            ProductScale::Multiply(factor) => product.checked_mul(factor).ok_or(Issue::Overflow)?,
            ProductScale::Divide(divisor, mode) => mode.round_by(product, divisor),
            ProductScale::Zero => 0,
        };
        if (-self.output_limit..=self.output_limit).contains(&result) {
            Ok(result)
        } else {
            Err(Issue::Overflow)
        }
    }

    /// Missing operands yield a null with no diagnostic. Each failed row sets one mask.
    pub fn apply(
        &self,
        amounts: &PrimitiveArray<i128>,
        currencies: &Utf8ViewArray,
    ) -> Result<ExchangedAmounts, ExchangeError> {
        let len = amounts.len();
        if amounts.dtype() != &self.input || len != currencies.len() {
            return Err(ExchangeError::InputChanged);
        }
        let mut values =
            MutablePrimitiveArray::<i128>::with_capacity_from(len, self.output.clone());
        let mut unknown = MutableBooleanArray::with_capacity(len);
        let mut undefined = MutableBooleanArray::with_capacity(len);
        let mut rate_missing = MutableBooleanArray::with_capacity(len);
        let mut overflow = MutableBooleanArray::with_capacity(len);
        for (amount, code) in amounts.iter().zip(currencies.iter()) {
            let result = amount
                .zip(code)
                .map(|(&amount, code)| self.convert(amount, code));
            let issue = result.and_then(Result::err);
            values.push(result.and_then(Result::ok));
            unknown.push_value(matches!(issue, Some(Issue::Unknown)));
            undefined.push_value(matches!(issue, Some(Issue::Undefined)));
            rate_missing.push_value(matches!(issue, Some(Issue::Missing)));
            overflow.push_value(matches!(issue, Some(Issue::Overflow)));
        }
        Ok(ExchangedAmounts {
            values: values.into(),
            unknown: unknown.into(),
            undefined: undefined.into(),
            rate_missing: rate_missing.into(),
            overflow: overflow.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot() -> HashMap<String, Option<u8>> {
        HashMap::from([
            ("EUR".into(), Some(2)),
            ("USD".into(), Some(2)),
            ("KWD".into(), Some(3)),
            ("XAU".into(), None),
            ("JPY".into(), Some(0)),
        ])
    }

    #[test]
    fn preserves_diagnostic_precedence_and_exact_directed_rates() {
        let input = ArrowDataType::Decimal(6, 3);
        let binding = Exchange::bind(
            &input,
            "EUR",
            3,
            Rounding::HalfToEven,
            &snapshot(),
            [
                RateQuote {
                    source: "USD",
                    target: "EUR",
                    rate: "1.00500",
                },
                RateQuote {
                    source: "KWD",
                    target: "EUR",
                    rate: "1",
                },
                RateQuote {
                    source: "EUR",
                    target: "USD",
                    rate: "0.5",
                },
            ],
        )
        .unwrap();
        let amounts = PrimitiveArray::from([
            Some(1000_i128),
            Some(-3000),
            Some(1000),
            Some(1000),
            Some(1000),
            Some(9990),
            None,
            Some(1000),
            Some(1250),
        ])
        .to(input);
        let codes = Utf8ViewArray::from_slice([
            Some("USD"),
            Some("USD"),
            Some("ZZZ"),
            Some("XAU"),
            Some("EUR"),
            Some("USD"),
            Some("ZZZ"),
            None,
            Some("KWD"),
        ]);
        let batch = binding.apply(&amounts, &codes).unwrap();
        assert_eq!(
            batch.values,
            PrimitiveArray::from([
                Some(100_i128),
                Some(-302),
                None,
                None,
                None,
                None,
                None,
                None,
                Some(125)
            ])
            .to(ArrowDataType::Decimal(3, 2)),
        );
        for (mask, index) in [
            (batch.unknown, 2),
            (batch.undefined, 3),
            (batch.rate_missing, 4),
            (batch.overflow, 5),
        ] {
            assert_eq!(
                mask,
                BooleanArray::from_slice(std::array::from_fn::<_, 9, _>(|row| row == index))
            );
        }
    }

    #[test]
    fn rejects_intermediate_overflow_and_invalid_quotes_before_execution() {
        let source = ArrowDataType::Decimal(38, 0);
        assert!(matches!(
            Exchange::bind(
                &source,
                "EUR",
                38,
                Rounding::HalfToEven,
                &snapshot(),
                [
                    RateQuote {
                        source: "USD",
                        target: "EUR",
                        rate: "1"
                    },
                    RateQuote {
                        source: "KWD",
                        target: "EUR",
                        rate: "0.1"
                    },
                ]
            ),
            Err(ExchangeError::IntermediateRange)
        ));
        let bind = |rate| {
            Exchange::bind(
                &source,
                "EUR",
                38,
                Rounding::HalfToEven,
                &snapshot(),
                [RateQuote {
                    source: "EUR",
                    target: "EUR",
                    rate,
                }],
            )
        };
        assert!(matches!(bind("0.0"), Err(ExchangeError::NonPositiveRate)));
        assert!(matches!(bind("1.1"), Err(ExchangeError::SameCurrencyRate)));
        assert!(matches!(bind("+1"), Err(ExchangeError::InvalidRate)));
        assert!(bind("1.000").is_ok());
    }
}

use std::collections::{HashMap, HashSet};

use polars_arrow::array::MutablePrimitiveArray;
use polars_arrow::bitmap::MutableBitmap;
use serde::Deserialize;

use super::{exchange::CurrencySnapshot, *};
use crate::{exchange as fx, minor_units::MinorUnitExponent, money};

const AMOUNT: &str = "amount";
const CURRENCY: &str = "currency";
const RATE_DATE: &str = "rate_date";
const VERSION: &str = "snapshot_version";
const OUT_DTYPE: ArrowDataType = ArrowDataType::Decimal(38, 4);
const OUT_LIMIT: i128 = 10_i128.pow(38) - 1;
const UNKNOWN: (&str, &str) = ("CURRENCY_UNKNOWN", "Currency is absent from the snapshot");
const UNDEFINED: (&str, &str) = (
    "CURRENCY_MINOR_UNITS_UNDEFINED",
    "Currency has no defined minor units",
);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CurrencyParams {
    currencies: CurrencySnapshot,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoricalRate {
    source_currency: String,
    target_currency: String,
    rate: String,
    rate_date: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    source: String,
    version: String,
    rate_type: String,
    entries: Vec<HistoricalRate>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FxParams {
    target_currency: String,
    mode: money::Rounding,
    currencies: CurrencySnapshot,
    rates: Snapshot,
}

struct Quote {
    coefficient: i128,
    divisor: Option<i128>,
    multiplier: i128,
}

struct HistoricalExchange {
    quotes: HashMap<String, HashMap<i32, Quote>>,
    currencies: HashMap<String, Option<u8>>,
    version: String,
    target: String,
    mode: money::Rounding,
    input_limit: i128,
}

impl HistoricalExchange {
    fn new(params: FxParams, field: &Field) -> Result<Self, NativePluginError> {
        let dtype = field.dtype();
        let ArrowDataType::Decimal(precision, scale) = dtype else {
            return Err(input_dtype(field, "Decimal"));
        };
        if money::decimal_scale(dtype).is_none() {
            return Err(input_dtype(
                field,
                "Decimal with supported precision and scale",
            ));
        }
        let snapshot = params.rates;
        if [&snapshot.source, &snapshot.version, &snapshot.rate_type]
            .into_iter()
            .any(|value| value.trim().is_empty())
            || snapshot.entries.len() > 16_384
        {
            return Err(invalid_parameter(
                Some("rates"),
                "invalid historical rate snapshot",
            ));
        }
        let currencies = params.currencies.exponents()?;
        let exponent = MinorUnitExponent::from_snapshot(&params.target_currency, &currencies)
            .map_err(|error| invalid_parameter(Some("target_currency"), error))?
            .value();
        let input_limit = 10_i128.pow(*precision as u32) - 1;
        let mut keys = HashSet::new();
        let mut quotes: HashMap<String, HashMap<i32, Quote>> = HashMap::new();
        for entry in &snapshot.entries {
            let source = entry.source_currency.as_str();
            let target = entry.target_currency.as_str();
            let day = temporal::parse_date(&entry.rate_date)
                .map_err(|error| invalid_parameter(Some("rates"), error))?;
            let day =
                i32::try_from(day).map_err(|error| invalid_parameter(Some("rates"), error))?;
            if !keys.insert((source, target, day)) {
                return Err(invalid_parameter(
                    Some("rates"),
                    "the rate snapshot contains duplicate currency pair and date keys",
                ));
            }
            MinorUnitExponent::from_snapshot(source, &currencies)
                .map_err(|error| invalid_parameter(Some("rates"), error))?;
            MinorUnitExponent::from_snapshot(target, &currencies)
                .map_err(|error| invalid_parameter(Some("rates"), error))?;
            let rate = fx::RateQuote {
                source,
                target,
                rate: &entry.rate,
            }
            .fixed_point()
            .map_err(|error| invalid_parameter(Some("rates"), error))?;
            if target != params.target_currency {
                continue;
            }
            if rate.coefficient > i128::MAX / input_limit {
                return Err(invalid_parameter(
                    Some("rates"),
                    "input Decimal precision and rate coefficient exceed the exact Int128 range",
                ));
            }
            let shift = *scale as i32 + rate.scale as i32 - i32::from(exponent);
            let divisor = (shift <= 38).then(|| 10_i128.pow(shift.max(0) as u32));
            let multiplier = 10_i128.pow(4 - u32::from(exponent) + (-shift).max(0) as u32);
            quotes.entry(source.into()).or_default().insert(
                day,
                Quote {
                    coefficient: rate.coefficient,
                    divisor,
                    multiplier,
                },
            );
        }
        Ok(Self {
            quotes,
            currencies,
            version: snapshot.version,
            target: params.target_currency,
            mode: params.mode,
            input_limit,
        })
    }

    fn convert(&self, amount: i128, quote: &Quote) -> Option<i128> {
        if !(-self.input_limit..=self.input_limit).contains(&amount) {
            return None;
        }
        let product = amount * quote.coefficient;
        let units = match quote.divisor {
            Some(1) => product,
            Some(divisor) => self.mode.round_by(product, divisor),
            None => 0,
        };
        let limit = OUT_LIMIT / quote.multiplier;
        (-limit..=limit)
            .contains(&units)
            .then(|| units * quote.multiplier)
    }

    fn apply(&self, inputs: &[Input<'_>]) -> Result<NativeResult, NativePluginError> {
        let amount = inputs[0].array::<PrimitiveArray<i128>>()?;
        let code = inputs[1].array::<Utf8ViewArray>()?;
        let day = inputs[2].array::<PrimitiveArray<i32>>()?;
        let len = amount.len();
        let mut values = MutablePrimitiveArray::<i128>::with_capacity_from(len, OUT_DTYPE);
        let mut currency = MutableBinaryViewArray::<str>::with_capacity(len);
        let mut dates =
            MutablePrimitiveArray::<i32>::with_capacity_from(len, ArrowDataType::Date32);
        let mut version = MutableBinaryViewArray::<str>::with_capacity(len);
        let mut validity = MutableBitmap::with_capacity(len);
        let mut unsupported = MutableBooleanArray::with_capacity(len);
        let mut missing = MutableBooleanArray::with_capacity(len);
        let mut overflow = MutableBooleanArray::with_capacity(len);
        for ((amount, code), day) in amount.iter().zip(code.iter()).zip(day.iter()) {
            let row = amount.zip(code).zip(day);
            let supported =
                code.is_some_and(|code| self.currencies.get(code).is_some_and(Option::is_some));
            let quote = code
                .zip(day)
                .and_then(|(code, day)| self.quotes.get(code)?.get(day));
            let converted = amount
                .zip(quote)
                .and_then(|(&amount, quote)| self.convert(amount, quote));
            let valid = converted.is_some();
            values.push(converted);
            currency.push(valid.then_some(self.target.as_str()));
            dates.push(day.copied().filter(|_| valid));
            version.push(valid.then_some(self.version.as_str()));
            validity.push(valid);
            unsupported.push_value(row.is_some() && !supported);
            missing.push_value(row.is_some() && supported && quote.is_none());
            overflow.push_value(row.is_some() && quote.is_some() && !valid);
        }
        let fields = [
            (AMOUNT, OUT_DTYPE),
            (CURRENCY, ArrowDataType::Utf8View),
            (RATE_DATE, ArrowDataType::Date32),
            (VERSION, ArrowDataType::Utf8View),
        ]
        .map(|(name, dtype)| Field::new(name.into(), dtype, true))
        .into();
        let arrays: Vec<Box<dyn Array>> = vec![
            Box::new(PrimitiveArray::from(values)),
            Box::new(Utf8ViewArray::from(currency)),
            Box::new(PrimitiveArray::from(dates)),
            Box::new(Utf8ViewArray::from(version)),
        ];
        let value = StructArray::new(
            ArrowDataType::Struct(fields),
            len,
            arrays,
            Some(validity.into()),
        );
        Ok(NativeResult {
            value: Box::new(value),
            issues: vec![
                inputs[1].issue(
                    unsupported.into(),
                    (
                        "FX_CURRENCY_UNSUPPORTED",
                        "Source currency is absent or has no defined minor units",
                    ),
                ),
                inputs[2].issue(
                    missing.into(),
                    (
                        "FX_RATE_MISSING",
                        "No directed exchange rate for the exact date",
                    ),
                ),
                inputs[0].issue(
                    overflow.into(),
                    (
                        "FX_AMOUNT_OVERFLOW",
                        "Rounded amount exceeds the supported result range",
                    ),
                ),
            ],
        })
    }
}

pub(super) fn register(registry: &mut PluginRegistry<&'static str, Plugin>) {
    super::register(
        registry,
        "finance.currency.minor_units",
        &[(CURRENCY, Some(ArrowDataType::Utf8View))],
        super::IssueMode::Declared,
        |params: CurrencyParams| {
            let currencies = params.currencies.exponents()?;
            Ok(move |inputs: &[Input<'_>]| {
                let code = &inputs[0];
                let codes = code.array::<Utf8ViewArray>()?;
                let len = codes.len();
                let mut values = MutablePrimitiveArray::<i8>::with_capacity(len);
                let mut unknown = MutableBooleanArray::with_capacity(len);
                let mut undefined = MutableBooleanArray::with_capacity(len);
                for value in codes.iter() {
                    let exponent = value.and_then(|value| currencies.get(value));
                    unknown.push_value(value.is_some() && exponent.is_none());
                    undefined.push_value(exponent == Some(&None));
                    values.push(
                        exponent
                            .and_then(|&exponent| exponent)
                            .map(|value| value as i8),
                    );
                }
                Ok(NativeResult {
                    value: Box::new(PrimitiveArray::from(values)),
                    issues: vec![
                        code.issue(unknown.into(), UNKNOWN),
                        code.issue(undefined.into(), UNDEFINED),
                    ],
                })
            })
        },
    );
    register_with_schema(
        registry,
        "finance.amount.validate_scale",
        &[(AMOUNT, None), (CURRENCY, Some(ArrowDataType::Utf8View))],
        super::IssueMode::Declared,
        |params: CurrencyParams, fields| {
            let dtype = fields[0].1.dtype().clone();
            let scale =
                money::decimal_scale(&dtype).ok_or_else(|| input_dtype(&fields[0].1, "Decimal"))?;
            let divisors: [i128; 5] =
                std::array::from_fn(|exponent| 10_i128.pow(scale.saturating_sub(exponent) as u32));
            let currencies = params.currencies.exponents()?;
            Ok(move |inputs: &[Input<'_>]| {
                let amounts = inputs[0].array::<PrimitiveArray<i128>>()?;
                let codes = inputs[1].array::<Utf8ViewArray>()?;
                let len = amounts.len();
                let mut values =
                    MutablePrimitiveArray::<i128>::with_capacity_from(len, dtype.clone());
                let mut unknown = MutableBooleanArray::with_capacity(len);
                let mut undefined = MutableBooleanArray::with_capacity(len);
                let mut excess = MutableBooleanArray::with_capacity(len);
                for (value, code) in amounts.iter().zip(codes.iter()) {
                    let present = value.is_some() && code.is_some();
                    let exponent = code.and_then(|code| currencies.get(code));
                    let known = exponent.and_then(|exponent| *exponent);
                    let exact = value
                        .zip(known)
                        .map(|(&value, exponent)| value % divisors[usize::from(exponent)] == 0);
                    values.push(value.copied().filter(|_| exact == Some(true)));
                    unknown.push_value(present && exponent.is_none());
                    undefined.push_value(present && exponent == Some(&None));
                    excess.push_value(exact == Some(false));
                }
                Ok(NativeResult {
                    value: Box::new(PrimitiveArray::from(values)),
                    issues: vec![
                        inputs[1].issue(unknown.into(), UNKNOWN),
                        inputs[1].issue(undefined.into(), UNDEFINED),
                        inputs[0].issue(
                            excess.into(),
                            (
                                "AMOUNT_SCALE_EXCEEDED",
                                "Amount has nonzero digits below its currency minor unit",
                            ),
                        ),
                    ],
                })
            })
        },
    );
    register_with_schema(
        registry,
        "finance.fx.convert",
        &[
            (AMOUNT, None),
            ("source_currency", Some(ArrowDataType::Utf8View)),
            (RATE_DATE, Some(ArrowDataType::Date32)),
        ],
        super::IssueMode::Declared,
        |params: FxParams, fields| {
            let exchange = HistoricalExchange::new(params, &fields[0].1)?;
            Ok(move |inputs: &[Input<'_>]| exchange.apply(inputs))
        },
    );
}

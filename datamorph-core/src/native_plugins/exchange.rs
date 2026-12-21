use std::collections::HashMap;

use serde::Deserialize;

use super::{
    ArrowDataType, BoundFields, Input, NativePluginError, NativeResult, Plugin, PluginRegistry,
    VALUE, execution, register_with_schema,
};
use crate::{currency, exchange, minor_units, money, temporal};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CurrencyEntry {
    code: String,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    exponent: Option<u8>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CurrencySnapshot {
    source: String,
    version: String,
    entries: Vec<CurrencyEntry>,
}

impl CurrencySnapshot {
    pub(super) fn exponents(self) -> Result<HashMap<String, Option<u8>>, NativePluginError> {
        if self.source.trim().is_empty()
            || self.version.trim().is_empty()
            || !(1..=26_usize.pow(3)).contains(&self.entries.len())
        {
            return Err(NativePluginError::InvalidParameters);
        }
        let mut exponents = HashMap::with_capacity(self.entries.len());
        for entry in self.entries {
            if !currency::is_currency_code(&entry.code)
                || entry
                    .exponent
                    .is_some_and(|value| value > minor_units::MAX_CURRENCY_EXPONENT)
            {
                return Err(NativePluginError::InvalidParameters);
            }
            if exponents.insert(entry.code, entry.exponent).is_some() {
                return Err(execution("the currency snapshot contains duplicate codes"));
            }
        }
        Ok(exponents)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Direction {
    ToMinor,
    ToMajor,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MinorParams {
    currency: String,
    direction: Direction,
    currencies: CurrencySnapshot,
    precision: Option<u8>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RateEntry {
    source_currency: String,
    target_currency: String,
    rate: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RateSnapshot {
    source: String,
    version: String,
    as_of: String,
    entries: Vec<RateEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConvertParams {
    target_currency: String,
    precision: u8,
    mode: money::Rounding,
    currencies: CurrencySnapshot,
    rates: RateSnapshot,
}

pub(super) fn register(registry: &mut PluginRegistry<&'static str, Plugin>) {
    register_with_schema(
        registry,
        minor_units::MINOR_UNITS_ID,
        &[(VALUE, None)],
        super::IssueMode::Declared,
        |params: MinorParams, fields| {
            let (_, field) = &fields[0];
            let exponent = minor_units::MinorUnitExponent::from_snapshot(
                &params.currency,
                &params.currencies.exponents()?,
            )
            .map_err(execution)?;
            let major_precision = match (params.direction, params.precision) {
                (Direction::ToMinor, None) => {
                    if money::decimal_scale(field.dtype()).is_none() {
                        return Err(NativePluginError::UnexpectedDtype(field.name.to_string()));
                    }
                    None
                }
                (Direction::ToMajor, Some(precision)) => {
                    if field.dtype() != &ArrowDataType::Int64 {
                        return Err(NativePluginError::UnexpectedDtype(field.name.to_string()));
                    }
                    exponent.validate_precision(precision).map_err(execution)?;
                    Some(precision)
                }
                _ => return Err(NativePluginError::InvalidParameters),
            };
            Ok(move |inputs: &[Input<'_>]| {
                let input = &inputs[0];
                if let Some(precision) = major_precision {
                    let result = exponent
                        .to_major(input.array()?, precision)
                        .map_err(execution)?;
                    return Ok(NativeResult {
                        value: Box::new(result.values),
                        issues: vec![input.issue(result.overflow, minor_units::OVERFLOW)],
                    });
                }
                let result = exponent.to_minor(input.array()?).map_err(execution)?;
                Ok(NativeResult {
                    value: Box::new(result.values),
                    issues: vec![
                        input.issue(result.inexact, minor_units::INEXACT),
                        input.issue(result.overflow, minor_units::OVERFLOW),
                    ],
                })
            })
        },
    );
    register_with_schema(
        registry,
        exchange::CURRENCY_CONVERT_ID,
        &[
            ("amount", None),
            ("source_currency", Some(ArrowDataType::Utf8View)),
        ],
        super::IssueMode::Declared,
        |params: ConvertParams, fields: &BoundFields| {
            if params.rates.source.trim().is_empty() || params.rates.version.trim().is_empty() {
                return Err(NativePluginError::InvalidParameters);
            }
            temporal::parse_date(&params.rates.as_of).map_err(execution)?;
            let converter = exchange::Exchange::bind(
                fields[0].1.dtype(),
                &params.target_currency,
                params.precision,
                params.mode,
                &params.currencies.exponents()?,
                params.rates.entries.iter().map(|rate| exchange::RateQuote {
                    source: &rate.source_currency,
                    target: &rate.target_currency,
                    rate: &rate.rate,
                }),
            )
            .map_err(execution)?;
            Ok(move |inputs: &[Input<'_>]| {
                let amount = &inputs[0];
                let code = &inputs[1];
                let result = converter
                    .apply(amount.array()?, code.array()?)
                    .map_err(execution)?;
                Ok(NativeResult {
                    value: Box::new(result.values),
                    issues: vec![
                        code.issue(result.unknown, exchange::UNKNOWN_SOURCE),
                        code.issue(result.undefined, exchange::UNDEFINED_SOURCE),
                        code.issue(result.rate_missing, exchange::RATE_MISSING),
                        amount.issue(result.overflow, minor_units::OVERFLOW),
                    ],
                })
            })
        },
    );
}

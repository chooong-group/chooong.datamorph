//! Exact conversions between major decimal amounts and integer minor units.

use std::collections::HashMap;
use std::fmt;

use polars_arrow::array::{
    BooleanArray, MutableBooleanArray, MutablePrimitiveArray, PrimitiveArray,
};
use polars_arrow::datatypes::ArrowDataType;

use crate::dtypes::MAX_DECIMAL_PRECISION;
use crate::money::decimal_scale;

pub const MINOR_UNITS_ID: &str = "core.currency.minor_units";
pub const MAX_CURRENCY_EXPONENT: u8 = 4;
pub const INEXACT: (&str, &str) = (
    "CURRENCY_AMOUNT_INEXACT",
    "Amount is not a whole number of minor units",
);
pub const OVERFLOW: (&str, &str) = (
    "CURRENCY_AMOUNT_OVERFLOW",
    "Amount exceeds the supported result range",
);

#[derive(Debug, PartialEq, Eq)]
pub enum MinorUnitsError {
    MissingCurrency,
    UndefinedExponent,
    InvalidExponent,
    InvalidPrecision,
    InsufficientPrecision,
    InvalidInputDecimal,
}

impl fmt::Display for MinorUnitsError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::MissingCurrency => "configured currency is absent from the currency snapshot",
            Self::UndefinedExponent => "configured currency has no defined minor units",
            Self::InvalidExponent => "currency exponent is outside the supported range",
            Self::InvalidPrecision => "precision is outside the supported Decimal range",
            Self::InsufficientPrecision => "precision must be at least the currency exponent",
            Self::InvalidInputDecimal => "input requires a supported Decimal dtype",
        })
    }
}

impl std::error::Error for MinorUnitsError {}

pub struct MinorUnitExponent(u8);

pub struct MinorAmounts {
    pub values: PrimitiveArray<i64>,
    pub inexact: BooleanArray,
    pub overflow: BooleanArray,
}

pub struct MajorAmounts {
    pub values: PrimitiveArray<i128>,
    pub overflow: BooleanArray,
}

impl MinorUnitExponent {
    pub(crate) fn value(&self) -> u8 {
        self.0
    }

    pub fn from_snapshot(
        currency: &str,
        exponents: &HashMap<String, Option<u8>>,
    ) -> Result<Self, MinorUnitsError> {
        let exponent = exponents
            .get(currency)
            .ok_or(MinorUnitsError::MissingCurrency)?
            .ok_or(MinorUnitsError::UndefinedExponent)?;
        Self::new(exponent)
    }

    pub fn new(exponent: u8) -> Result<Self, MinorUnitsError> {
        if exponent > MAX_CURRENCY_EXPONENT {
            return Err(MinorUnitsError::InvalidExponent);
        }
        Ok(Self(exponent))
    }

    /// Scale exact multiples into Int64. Inexact rows take precedence over overflow.
    pub fn to_minor(&self, source: &PrimitiveArray<i128>) -> Result<MinorAmounts, MinorUnitsError> {
        let scale = decimal_scale(source.dtype()).ok_or(MinorUnitsError::InvalidInputDecimal)?;
        let scale = u32::try_from(scale).map_err(|_| MinorUnitsError::InvalidInputDecimal)?;
        let exponent = u32::from(self.0);
        let factor = 10_i128.pow(exponent.abs_diff(scale));
        let mut values = MutablePrimitiveArray::<i64>::with_capacity(source.len());
        let mut inexact = MutableBooleanArray::with_capacity(source.len());
        let mut overflow = MutableBooleanArray::with_capacity(source.len());
        for coefficient in source.iter().map(|value| value.copied()) {
            let fractional =
                scale > exponent && coefficient.is_some_and(|value| value % factor != 0);
            let value = coefficient.and_then(|value| {
                if fractional {
                    None
                } else if scale > exponent {
                    i64::try_from(value / factor).ok()
                } else {
                    value
                        .checked_mul(factor)
                        .and_then(|scaled| i64::try_from(scaled).ok())
                }
            });
            values.push(value);
            inexact.push_value(fractional);
            overflow.push_value(coefficient.is_some() && !fractional && value.is_none());
        }
        Ok(MinorAmounts {
            values: values.into(),
            inexact: inexact.into(),
            overflow: overflow.into(),
        })
    }

    /// Use the entire minor-unit amount as the exact coefficient at the currency scale.
    pub fn to_major(
        &self,
        source: &PrimitiveArray<i64>,
        precision: u8,
    ) -> Result<MajorAmounts, MinorUnitsError> {
        self.validate_precision(precision)?;
        let limit = 10_i128.pow(precision.into()) - 1;
        let dtype = ArrowDataType::Decimal(precision.into(), self.0.into());
        let mut values = MutablePrimitiveArray::<i128>::with_capacity_from(source.len(), dtype);
        let mut overflow = MutableBooleanArray::with_capacity(source.len());
        for value in source.iter().map(|value| value.copied().map(i128::from)) {
            let bounded = value.filter(|value| (-limit..=limit).contains(value));
            values.push(bounded);
            overflow.push_value(value.is_some() && bounded.is_none());
        }
        Ok(MajorAmounts {
            values: values.into(),
            overflow: overflow.into(),
        })
    }

    pub(crate) fn validate_precision(&self, precision: u8) -> Result<(), MinorUnitsError> {
        if !(1..=MAX_DECIMAL_PRECISION).contains(&precision) {
            return Err(MinorUnitsError::InvalidPrecision);
        }
        if precision < self.0 {
            return Err(MinorUnitsError::InsufficientPrecision);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_signed_int64_bounds_and_checks_decimal_precision() {
        let source = PrimitiveArray::from([Some(i64::MIN), Some(i64::MAX), Some(-999), None]);
        let exponent = MinorUnitExponent::new(4).unwrap();
        let major = exponent.to_major(&source, 19).unwrap();
        assert_eq!(major.values.dtype(), &ArrowDataType::Decimal(19, 4));
        assert_eq!(major.overflow, BooleanArray::from_slice([false; 4]));
        assert_eq!(exponent.to_minor(&major.values).unwrap().values, source);
        let exponent = MinorUnitExponent::new(2).unwrap();
        let major = exponent.to_major(&source, 3).unwrap();
        assert_eq!(
            major.values,
            PrimitiveArray::from([None, None, Some(-999_i128), None])
                .to(ArrowDataType::Decimal(3, 2)),
        );
        assert_eq!(
            major.overflow,
            BooleanArray::from_slice([true, true, false, false])
        );
        assert!(matches!(
            exponent.to_major(&source, 1),
            Err(MinorUnitsError::InsufficientPrecision)
        ));
    }

    #[test]
    fn reports_fractional_minor_units_separately_from_overflow() {
        let exponent = MinorUnitExponent::new(2).unwrap();
        let input = PrimitiveArray::from([
            Some(12300_i128),
            Some(-12301),
            Some((i128::from(i64::MAX) + 1) * 100),
            Some(i128::from(i64::MIN) * 100),
            Some(10_i128.pow(38) - 1),
            None,
        ])
        .to(ArrowDataType::Decimal(38, 4));
        let output = exponent.to_minor(&input).unwrap();
        assert_eq!(
            output.values,
            PrimitiveArray::from([Some(123_i64), None, None, Some(i64::MIN), None, None])
        );
        assert_eq!(
            output.inexact,
            BooleanArray::from_slice([false, true, false, false, true, false])
        );
        assert_eq!(
            output.overflow,
            BooleanArray::from_slice([false, false, true, false, false, false])
        );

        let scale_up = PrimitiveArray::from_slice([123_i128, 10_i128.pow(38) - 1])
            .to(ArrowDataType::Decimal(38, 0));
        let output = exponent.to_minor(&scale_up).unwrap();
        assert_eq!(output.values, PrimitiveArray::from([Some(12300_i64), None]));
        assert_eq!(output.inexact, BooleanArray::from_slice([false; 2]));
        assert_eq!(output.overflow, BooleanArray::from_slice([false, true]));
    }

    #[test]
    fn distinguishes_undefined_missing_and_invalid_snapshot_entries() {
        let exponents = HashMap::from([
            ("XAU".into(), None),
            ("EUR".into(), Some(2)),
            ("XXX".into(), Some(5)),
        ]);
        assert!(MinorUnitExponent::from_snapshot("EUR", &exponents).is_ok());
        assert!(matches!(
            MinorUnitExponent::from_snapshot("XAU", &exponents),
            Err(MinorUnitsError::UndefinedExponent)
        ));
        assert!(matches!(
            MinorUnitExponent::from_snapshot("JPY", &exponents),
            Err(MinorUnitsError::MissingCurrency)
        ));
        assert!(matches!(
            MinorUnitExponent::from_snapshot("XXX", &exponents),
            Err(MinorUnitsError::InvalidExponent)
        ));
    }
}

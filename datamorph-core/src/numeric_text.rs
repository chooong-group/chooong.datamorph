//! Exact integer and fixed-point text conversions.

use std::fmt;

use crate::dtypes::Scalar;

#[derive(Clone, Copy)]
pub enum NumberSyntax {
    Csv,
    Json,
}

pub fn integer_form(value: &str, syntax: NumberSyntax) -> bool {
    let digits = match syntax {
        NumberSyntax::Csv => value.strip_prefix(['-', '+']).unwrap_or(value),
        NumberSyntax::Json => value.strip_prefix('-').unwrap_or(value),
    };
    !digits.is_empty()
        && digits.len() <= 39
        && (matches!(syntax, NumberSyntax::Csv) || digits.len() == 1 || !digits.starts_with('0'))
        && digits.bytes().all(|byte| byte.is_ascii_digit())
}

/// Parse a finite float without rounding a nonzero value to zero.
/// The native text path leaves unusually long literals to the general parser.
pub(crate) fn finite_float(text: &str, syntax: NumberSyntax) -> Option<f64> {
    // At most the smallest positive CPython integer-conversion limit.
    const MAX_NATIVE_FLOAT_BYTES: usize = 640;
    if text.len() > MAX_NATIVE_FLOAT_BYTES {
        return None;
    }
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => {
            let digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
            if digits.is_empty()
                || digits.len() > 9
                || !digits.bytes().all(|byte| byte.is_ascii_digit())
            {
                return None;
            }
            (mantissa, true)
        }
        None => (text, false),
    };
    let digits = match syntax {
        NumberSyntax::Csv => mantissa.strip_prefix(['+', '-']).unwrap_or(mantissa),
        NumberSyntax::Json => mantissa.strip_prefix('-').unwrap_or(mantissa),
    };
    let (whole, fraction) = match digits.split_once('.') {
        Some((_, "")) => return None,
        Some((whole, fraction)) => (whole, fraction),
        None => (digits, ""),
    };
    if whole.is_empty()
        || matches!(syntax, NumberSyntax::Json) && whole.len() > 1 && whole.starts_with('0')
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    // JSON's integer -0 becomes positive zero before conversion to a float.
    if matches!(syntax, NumberSyntax::Json) && !exponent && fraction.is_empty() && whole == "0" {
        return Some(0.0);
    }
    let number: f64 = text.parse().ok()?;
    let nonzero = whole
        .bytes()
        .chain(fraction.bytes())
        .any(|byte| byte != b'0');
    (number.is_finite() && (number != 0.0 || !nonzero)).then_some(number)
}

pub(crate) fn narrow_float(number: f64) -> Option<f32> {
    let narrow = number as f32;
    (narrow.is_finite() && (narrow != 0.0 || number == 0.0)).then_some(narrow)
}

#[derive(Debug, PartialEq, Eq)]
pub enum IntegerValue {
    Negative(i128),
    Nonnegative(u128),
}

#[derive(Debug, PartialEq, Eq)]
pub struct IntegerBounds {
    pub minimum: i128,
    pub maximum: u128,
}

#[derive(Debug, PartialEq, Eq)]
pub struct InvalidInteger;

impl fmt::Display for InvalidInteger {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("expected an integer in the declared range")
    }
}

impl std::error::Error for InvalidInteger {}

impl IntegerBounds {
    pub fn from_scalar(scalar: Scalar) -> Option<Self> {
        let (width, signed) = match scalar {
            Scalar::Int8 => (8, true),
            Scalar::Int16 => (16, true),
            Scalar::Int32 => (32, true),
            Scalar::Int64 => (64, true),
            Scalar::Int128 => (128, true),
            Scalar::UInt8 => (8, false),
            Scalar::UInt16 => (16, false),
            Scalar::UInt32 => (32, false),
            Scalar::UInt64 => (64, false),
            Scalar::UInt128 => (128, false),
            _ => return None,
        };
        let shift = 128 - width;
        Some(if signed {
            Self {
                minimum: i128::MIN >> shift,
                maximum: (i128::MAX >> shift) as u128,
            }
        } else {
            Self {
                minimum: 0,
                maximum: u128::MAX >> shift,
            }
        })
    }

    pub fn parse_csv(&self, text: &str) -> Result<IntegerValue, InvalidInteger> {
        if !integer_form(text, NumberSyntax::Csv) {
            return Err(InvalidInteger);
        }
        let positive = if text.starts_with('-') {
            let value = text.parse::<i128>().map_err(|_| InvalidInteger)?;
            if value < 0 {
                return (value >= self.minimum)
                    .then_some(IntegerValue::Negative(value))
                    .ok_or(InvalidInteger);
            }
            0
        } else {
            text.parse::<u128>().map_err(|_| InvalidInteger)?
        };
        let minimum = self.minimum.max(0) as u128;
        (minimum <= positive && positive <= self.maximum)
            .then_some(IntegerValue::Nonnegative(positive))
            .ok_or(InvalidInteger)
    }
}

/// A fixed-point value whose spelling retains its scale and sign, including negative zero.
#[derive(Debug)]
pub struct FixedPoint<'a> {
    negative: bool,
    whole: &'a str,
    fraction: &'a str,
}

#[derive(Debug, PartialEq, Eq)]
pub struct InvalidFixedPoint;

impl fmt::Display for InvalidFixedPoint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("expected a fixed-point string within the declared precision and scale")
    }
}

impl std::error::Error for InvalidFixedPoint {}

impl<'a> FixedPoint<'a> {
    pub fn parse(
        text: &'a str,
        precision: usize,
        scale: usize,
        trim_trailing_zeros: bool,
    ) -> Result<Self, InvalidFixedPoint> {
        let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
        let (whole, fraction) = match unsigned.split_once('.') {
            Some((whole, fraction)) if !fraction.is_empty() => (whole, fraction),
            Some(_) => return Err(InvalidFixedPoint),
            None => (unsigned, ""),
        };
        if whole.is_empty()
            || !whole.bytes().all(|byte| byte.is_ascii_digit())
            || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(InvalidFixedPoint);
        }
        let whole = whole.trim_start_matches('0');
        let fraction = if trim_trailing_zeros {
            fraction.trim_end_matches('0')
        } else {
            fraction
        };
        let whole_limit = precision.checked_sub(scale).ok_or(InvalidFixedPoint)?;
        if whole.len() > whole_limit || fraction.len() > scale {
            return Err(InvalidFixedPoint);
        }
        Ok(Self {
            negative: text.starts_with('-'),
            whole: if whole.is_empty() { "0" } else { whole },
            fraction,
        })
    }

    /// Convert the validated spelling to the signed Arrow decimal coefficient.
    pub fn coefficient(&self, scale: u32) -> Option<i128> {
        let fraction_digits = u32::try_from(self.fraction.len()).ok()?;
        let whole = self.whole.parse::<i128>().ok()?;
        let fraction = if self.fraction.is_empty() {
            0
        } else {
            self.fraction.parse::<i128>().ok()?
        };
        let scaled_whole = whole.checked_mul(10_i128.checked_pow(scale)?)?;
        let scaled_fraction =
            fraction.checked_mul(10_i128.checked_pow(scale.checked_sub(fraction_digits)?)?)?;
        let coefficient = scaled_whole.checked_add(scaled_fraction)?;
        Some(if self.negative {
            -coefficient
        } else {
            coefficient
        })
    }
}

impl fmt::Display for FixedPoint<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.negative {
            formatter.write_str("-")?;
        }
        formatter.write_str(self.whole)?;
        if !self.fraction.is_empty() {
            write!(formatter, ".{}", self.fraction)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integer_text_keeps_both_wide_boundaries_without_wrapping() {
        let signed = IntegerBounds::from_scalar(Scalar::Int128).unwrap();
        let unsigned = IntegerBounds::from_scalar(Scalar::UInt128).unwrap();
        assert_eq!(
            signed.parse_csv("-170141183460469231731687303715884105728"),
            Ok(IntegerValue::Negative(i128::MIN))
        );
        assert_eq!(
            unsigned.parse_csv("+340282366920938463463374607431768211455"),
            Ok(IntegerValue::Nonnegative(u128::MAX))
        );
        assert_eq!(
            unsigned.parse_csv("340282366920938463463374607431768211456"),
            Err(InvalidInteger)
        );
        assert_eq!(unsigned.parse_csv("-0"), Ok(IntegerValue::Nonnegative(0)));
        assert_eq!(unsigned.parse_csv("-1"), Err(InvalidInteger));
    }

    #[test]
    fn fixed_point_keeps_scale_and_only_trims_when_requested() {
        assert_eq!(
            FixedPoint::parse("-000.0000", 5, 4, false)
                .unwrap()
                .to_string(),
            "-0.0000"
        );
        assert!(FixedPoint::parse("+001.2300", 4, 2, false).is_err());
        assert_eq!(
            FixedPoint::parse("+001.2300", 4, 2, true)
                .unwrap()
                .to_string(),
            "1.23"
        );
        assert!(FixedPoint::parse("1e-2", 4, 2, true).is_err());
    }

    #[test]
    fn floating_text_preserves_zero_sign_and_subnormals() {
        assert_eq!(finite_float("-0", NumberSyntax::Json).unwrap().to_bits(), 0);
        assert_eq!(
            finite_float("-0", NumberSyntax::Csv).unwrap().to_bits(),
            (-0.0_f64).to_bits()
        );
        assert_eq!(
            finite_float("-0e1", NumberSyntax::Json).unwrap().to_bits(),
            (-0.0_f64).to_bits()
        );
        assert_eq!(
            finite_float("5e-324", NumberSyntax::Json),
            Some(f64::from_bits(1))
        );
        assert!(finite_float("1e-500", NumberSyntax::Json).is_none());
        assert_eq!(narrow_float(8e-46), Some(f32::from_bits(1)));
        assert!(narrow_float(7e-46).is_none());
        assert!(finite_float("01", NumberSyntax::Json).is_none());
        assert!(finite_float("1.", NumberSyntax::Csv).is_none());
    }
}

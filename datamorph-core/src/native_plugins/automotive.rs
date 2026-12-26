use polars_arrow::array::MutablePrimitiveArray;
use serde::Deserialize;

use super::*;
use crate::money;

const VIN: Roles = &[("vin", Some(ArrowDataType::Utf8View))];
const VIN_INVALID: &str = "VIN_FORMAT_INVALID";
const TRANSLITERATION: &[u8] = b"12345678 12345 7 923456789";
const WEIGHTS: [u16; 17] = [8, 7, 6, 5, 4, 3, 2, 10, 0, 9, 8, 7, 6, 5, 4, 3, 2];
const ODOMETER_DTYPE: ArrowDataType = ArrowDataType::Decimal(38, 12);
const MAX_COEFFICIENT: i128 = 10_i128.pow(38) - 1;

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Separator {
    #[default]
    None,
    Space,
    Hyphen,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum VinProfile {
    Format,
    Us,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Normalize {
    #[serde(default)]
    separator: Separator,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Validate {
    profile: VinProfile,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NoParams {}

fn vin_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'A'..=b'Z' => {
            let digit = TRANSLITERATION[usize::from(byte - b'A')];
            digit.is_ascii_digit().then(|| digit - b'0')
        }
        _ => None,
    }
}

fn normalize_vin(value: &str, separator: Separator) -> Option<Cow<'_, str>> {
    let value = value.trim_matches([' ', '\t', '\r', '\n']);
    let separator = match separator {
        Separator::None => None,
        Separator::Space => Some(b' '),
        Separator::Hyphen => Some(b'-'),
    };
    let mut buffer = [0; 17];
    let mut len = 0;
    for byte in value.bytes().filter(|byte| Some(*byte) != separator) {
        let upper = byte.to_ascii_uppercase();
        vin_value(upper)?;
        *buffer.get_mut(len)? = upper;
        len += 1;
    }
    if len != buffer.len() {
        return None;
    }
    if buffer.as_slice() == value.as_bytes() {
        return Some(Cow::Borrowed(value));
    }
    Some(Cow::Owned(buffer.into_iter().map(char::from).collect()))
}

fn validate_vin(
    inputs: &[Input<'_>],
    profile: VinProfile,
) -> Result<NativeResult, NativePluginError> {
    let source = &inputs[0];
    let input = source.array::<Utf8ViewArray>()?;
    let mut value = MutableBinaryViewArray::<str>::with_capacity(input.len());
    let mut invalid = MutableBooleanArray::with_capacity(input.len());
    let mut checksum = MutableBooleanArray::with_capacity(input.len());
    let us = matches!(profile, VinProfile::Us);
    for text in input.iter() {
        let shaped = text.filter(|text| {
            text.len() == 17
                && text.bytes().all(|value| vin_value(value).is_some())
                && (!us || matches!(text.as_bytes()[8], b'0'..=b'9' | b'X'))
        });
        let wrong_check = us
            && shaped.is_some_and(|text| {
                let total: u16 = text
                    .bytes()
                    .zip(WEIGHTS)
                    .map(|(byte, weight)| {
                        u16::from(vin_value(byte).expect("VIN shape has been checked")) * weight
                    })
                    .sum();
                let expected = match total % 11 {
                    10 => b'X',
                    digit => b'0' + digit as u8,
                };
                text.as_bytes()[8] != expected
            });
        invalid.push_value(text.is_some() && shaped.is_none());
        checksum.push_value(wrong_check);
        value.push(shaped.filter(|_| !wrong_check));
    }
    let mut issues = vec![source.issue(
        invalid.into(),
        (VIN_INVALID, "VIN does not match the selected format"),
    )];
    if us {
        issues.push(source.issue(
            checksum.into(),
            ("VIN_CHECKSUM_INVALID", "US VIN check digit does not match"),
        ));
    }
    Ok(NativeResult {
        value: Box::new(Utf8ViewArray::from(value)),
        issues,
    })
}

struct Ratio {
    numerator: i128,
    denominator: i128,
}

impl Ratio {
    fn new(coefficient: i128, scale: usize, input_scale: usize) -> Self {
        let input_scale = input_scale + scale;
        if input_scale <= 12 {
            return Self {
                numerator: coefficient * 10_i128.pow((12 - input_scale) as u32),
                denominator: 1,
            };
        }
        let denominator = 10_i128.pow((input_scale - 12) as u32);
        let (mut a, mut b) = (denominator, coefficient);
        while b != 0 {
            (a, b) = (b, a % b);
        }
        Self {
            numerator: coefficient / a,
            denominator: denominator / a,
        }
    }

    fn exact(&self, reading: i128) -> Option<i128> {
        if reading < 0 || reading % self.denominator != 0 {
            return None;
        }
        let quotient = reading / self.denominator;
        (quotient <= MAX_COEFFICIENT / self.numerator).then(|| quotient * self.numerator)
    }
}

pub(super) fn register(registry: &mut PluginRegistry<&'static str, Plugin>) {
    super::register(
        registry,
        "automotive.vin.normalize",
        VIN,
        super::IssueMode::Declared,
        |params: Normalize| {
            Ok(move |inputs: &[Input<'_>]| {
                contact(
                    inputs,
                    |value| normalize_vin(value, params.separator),
                    (
                        VIN_INVALID,
                        "VIN must contain 17 permitted ASCII characters",
                    ),
                )
            })
        },
    );
    super::register(
        registry,
        "automotive.vin.validate",
        VIN,
        super::IssueMode::Declared,
        |params: Validate| Ok(move |inputs: &[Input<'_>]| validate_vin(inputs, params.profile)),
    );

    register_with_schema(
        registry,
        "automotive.odometer.convert",
        &[("reading", None), ("unit", Some(ArrowDataType::Utf8View))],
        super::IssueMode::Declared,
        |_: NoParams, fields| {
            let (_, field) = &fields[0];
            let scale = money::decimal_scale(field.dtype())
                .ok_or_else(|| NativePluginError::UnexpectedDtype(field.name.to_string()))?;
            let km = Ratio::new(1, 0, scale);
            let miles = Ratio::new(1_609_344, 6, scale);
            Ok(move |inputs: &[Input<'_>]| {
                let reading = &inputs[0];
                let unit = &inputs[1];
                let readings = reading.array::<PrimitiveArray<i128>>()?;
                let units = unit.array::<Utf8ViewArray>()?;
                let mut values = MutablePrimitiveArray::<i128>::with_capacity_from(
                    readings.len(),
                    ODOMETER_DTYPE,
                );
                let mut unknown = MutableBooleanArray::with_capacity(readings.len());
                let mut negative = MutableBooleanArray::with_capacity(readings.len());
                let mut overflow = MutableBooleanArray::with_capacity(readings.len());
                for (value, label) in readings.iter().zip(units.iter()) {
                    let present = value.zip(label);
                    let ratio = match label {
                        Some("km") => Some(&km),
                        Some("mi") => Some(&miles),
                        _ => None,
                    };
                    let is_negative = present.is_some_and(|(&value, _)| value < 0);
                    let result = value
                        .zip(ratio)
                        .and_then(|(&value, ratio)| ratio.exact(value));
                    unknown.push_value(present.is_some() && ratio.is_none());
                    negative.push_value(is_negative);
                    overflow.push_value(
                        present.is_some() && !is_negative && ratio.is_some() && result.is_none(),
                    );
                    values.push(result);
                }
                Ok(NativeResult {
                    value: Box::new(PrimitiveArray::from(values)),
                    issues: vec![
                        unit.issue(
                            unknown.into(),
                            (
                                "ODOMETER_UNIT_UNKNOWN",
                                "Use km or international land miles (mi)",
                            ),
                        ),
                        reading.issue(
                            negative.into(),
                            ("ODOMETER_NEGATIVE", "Odometer reading must be nonnegative"),
                        ),
                        reading.issue(
                            overflow.into(),
                            (
                                "ODOMETER_OVERFLOW",
                                "Kilometres cannot be represented exactly as Decimal(38,12)",
                            ),
                        ),
                    ],
                })
            })
        },
    );

    register_with_schema(
        registry,
        "automotive.odometer.compare",
        &[
            ("previous_at", None),
            ("previous_km", None),
            ("current_at", None),
            ("current_km", None),
        ],
        super::IssueMode::Declared,
        |_: NoParams, fields| {
            let previous_time = fields[0].1.dtype();
            if !matches!(previous_time, ArrowDataType::Timestamp(_, _))
                || previous_time != fields[2].1.dtype()
            {
                return Err(input_dtype(
                    &fields[2].1,
                    "the same Datetime dtype and time zone as the previous timestamp",
                ));
            }
            let dtype = fields[1].1.dtype();
            if money::decimal_scale(dtype).is_none() || dtype != fields[3].1.dtype() {
                return Err(input_dtype(
                    &fields[3].1,
                    "the same Decimal dtype as the previous reading",
                ));
            }
            let dtype = dtype.clone();
            Ok(move |inputs: &[Input<'_>]| {
                let previous_at = inputs[0].array::<PrimitiveArray<i64>>()?;
                let previous_km = inputs[1].array::<PrimitiveArray<i128>>()?;
                let current_at = inputs[2].array::<PrimitiveArray<i64>>()?;
                let current_km = inputs[3].array::<PrimitiveArray<i128>>()?;
                let mut values = MutablePrimitiveArray::<i128>::with_capacity_from(
                    current_km.len(),
                    dtype.clone(),
                );
                let mut invalid = MutableBooleanArray::with_capacity(current_km.len());
                let mut decreased = MutableBooleanArray::with_capacity(current_km.len());
                for ((prev_at, now_at), (prev_km, now_km)) in previous_at
                    .iter()
                    .zip(current_at.iter())
                    .zip(previous_km.iter().zip(current_km.iter()))
                {
                    let order = prev_at
                        .zip(now_at)
                        .map(|(previous, current)| current > previous);
                    let time_ok = order == Some(true);
                    let lower = time_ok
                        && prev_km
                            .zip(now_km)
                            .is_some_and(|(previous, current)| current < previous);
                    values.push(
                        now_km
                            .copied()
                            .filter(|_| time_ok && prev_km.is_some() && !lower),
                    );
                    invalid.push_value(order == Some(false));
                    decreased.push_value(lower);
                }
                Ok(NativeResult {
                    value: Box::new(PrimitiveArray::from(values)),
                    issues: vec![
                        inputs[2].issue(
                            invalid.into(),
                            (
                                "ODOMETER_TIMESTAMP_ORDER_INVALID",
                                "Current timestamp must be after the previous timestamp",
                            ),
                        ),
                        inputs[3].issue(
                            decreased.into(),
                            (
                                "ODOMETER_READING_DECREASED",
                                "Current odometer reading is below the previous reading",
                            ),
                        ),
                    ],
                })
            })
        },
    );
}

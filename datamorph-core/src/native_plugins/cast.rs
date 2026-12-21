use std::sync::LazyLock;

use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, NaiveTime, Timelike};
use num_bigint::BigUint;
use polars_arrow::array::builder::{ShareStrategy, make_builder};
use polars_arrow::array::{BinaryViewArray, FixedSizeListArray, ListArray, new_null_array};
use polars_arrow::bitmap::{Bitmap, MutableBitmap};
use polars_arrow::datatypes::TimeUnit as ArrowUnit;
use polars_arrow::offset::Offsets;
use polars_compute::cast::cast_default;
use regex::Regex;
use serde::Deserialize;

use super::*;
use crate::{
    dtypes::{Dtype, TimeUnit},
    numeric_text::{FixedPoint, NumberSyntax, integer_form},
};

#[derive(Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum FloatRounding {
    #[default]
    Exact,
    Nearest,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    dtype: String,
    #[serde(default = "strict")]
    strict: bool,
    #[serde(default)]
    float_rounding: FloatRounding,
}

fn strict() -> bool {
    true
}

fn arrow_unit(unit: TimeUnit) -> ArrowUnit {
    match unit {
        TimeUnit::Milliseconds => ArrowUnit::Millisecond,
        TimeUnit::Microseconds => ArrowUnit::Microsecond,
        TimeUnit::Nanoseconds => ArrowUnit::Nanosecond,
    }
}

fn dtype(target: &Dtype) -> Result<ArrowDataType, NativePluginError> {
    use crate::dtypes::Scalar;
    use ArrowDataType::*;
    Ok(match target {
        Dtype::Scalar(scalar) => match scalar {
            Scalar::String => Utf8View,
            Scalar::Boolean => Boolean,
            Scalar::Date => Date32,
            Scalar::Time => Time64(ArrowUnit::Nanosecond),
            Scalar::Binary => BinaryView,
            Scalar::Null => Null,
            Scalar::Int8 => Int8,
            Scalar::Int16 => Int16,
            Scalar::Int32 => Int32,
            Scalar::Int64 => Int64,
            Scalar::Int128 => Int128,
            Scalar::UInt8 => UInt8,
            Scalar::UInt16 => UInt16,
            Scalar::UInt32 => UInt32,
            Scalar::UInt64 => UInt64,
            Scalar::UInt128 => UInt128,
            Scalar::Float32 => Float32,
            Scalar::Float64 => Float64,
        },
        Dtype::Decimal { precision, scale } => Decimal((*precision).into(), (*scale).into()),
        Dtype::Datetime { unit, zone } => Timestamp(
            arrow_unit(*unit),
            zone.as_deref()
                .map(|name| crate::datetime::zone(name).map(|zone| zone.name().into()))
                .transpose()
                .map_err(execution)?,
        ),
        Dtype::Duration(unit) => Duration(arrow_unit(*unit)),
        Dtype::List(inner) => LargeList(Box::new(Field::new("item".into(), dtype(inner)?, true))),
        Dtype::Array { inner, width } => FixedSizeList(
            Box::new(Field::new("item".into(), dtype(inner)?, true)),
            width.get() as usize,
        ),
        Dtype::Struct(fields) => Struct(
            fields
                .iter()
                .map(|field| {
                    Ok(Field::new(
                        field.name.as_str().into(),
                        dtype(&field.dtype)?,
                        true,
                    ))
                })
                .collect::<Result<_, NativePluginError>>()?,
        ),
    })
}

fn integer(dtype: &ArrowDataType) -> bool {
    use ArrowDataType::*;
    matches!(
        dtype,
        Int8 | Int16 | Int32 | Int64 | Int128 | UInt8 | UInt16 | UInt32 | UInt64 | UInt128
    )
}

fn float(dtype: &ArrowDataType) -> bool {
    matches!(dtype, ArrowDataType::Float32 | ArrowDataType::Float64)
}

fn decimal(dtype: &ArrowDataType) -> bool {
    matches!(dtype, ArrowDataType::Decimal(_, _))
}

fn numeric_pair(source: &ArrowDataType, target: &ArrowDataType) -> bool {
    use ArrowDataType::Boolean;
    if decimal(source) && (float(target) || *target == Boolean)
        || decimal(target) && (float(source) || *source == Boolean)
    {
        return false;
    }
    let numeric = |dtype: &ArrowDataType| {
        integer(dtype) || float(dtype) || decimal(dtype) || *dtype == Boolean
    };
    numeric(source) && numeric(target)
}

fn tick_rate(unit: ArrowUnit) -> i64 {
    match unit {
        ArrowUnit::Second => 1,
        ArrowUnit::Millisecond => 1_000,
        ArrowUnit::Microsecond => 1_000_000,
        ArrowUnit::Nanosecond => 1_000_000_000,
    }
}

fn as_text_unit(unit: ArrowUnit) -> Option<TimeUnit> {
    match unit {
        ArrowUnit::Second => None,
        ArrowUnit::Millisecond => Some(TimeUnit::Milliseconds),
        ArrowUnit::Microsecond => Some(TimeUnit::Microseconds),
        ArrowUnit::Nanosecond => Some(TimeUnit::Nanoseconds),
    }
}

fn item(dtype: &ArrowDataType) -> Option<&Field> {
    use ArrowDataType::*;
    match dtype {
        List(field) | LargeList(field) | FixedSizeList(field, _) => Some(field),
        _ => None,
    }
}

enum Plan {
    Identity,
    Nulls(ArrowDataType),
    FromText(ArrowDataType, FloatRounding),
    ToText,
    Numeric(ArrowDataType),
    Ticks {
        target: ArrowDataType,
        factor: i64,
        divisor: i64,
    },
    List {
        target: ArrowDataType,
        child: Box<Plan>,
    },
    Struct {
        target: ArrowDataType,
        children: Vec<(usize, Plan)>,
    },
}

impl Plan {
    fn bind(
        source: &ArrowDataType,
        target: &ArrowDataType,
        rounding: FloatRounding,
        depth: usize,
    ) -> Result<Self, NativePluginError> {
        use ArrowDataType::*;
        if depth > 32 {
            return Err(execution("cast nesting exceeds 32 levels"));
        }
        let ticks = |factor, divisor| Self::Ticks {
            target: target.clone(),
            factor,
            divisor,
        };
        Ok(match (source, target) {
            _ if source == target => Self::Identity,
            (Null, _) | (_, Null) => Self::Nulls(target.clone()),
            (Struct(old), Struct(new)) => {
                if old.len() != new.len() {
                    return Err(execution("struct casts require the same field names"));
                }
                let children = new
                    .iter()
                    .map(|field| {
                        let (index, previous) = old
                            .iter()
                            .enumerate()
                            .find(|(_, other)| field.name == other.name)
                            .ok_or_else(|| {
                                execution("struct casts require the same field names")
                            })?;
                        Ok((
                            index,
                            Self::bind(previous.dtype(), field.dtype(), rounding, depth + 1)?,
                        ))
                    })
                    .collect::<Result<_, NativePluginError>>()?;
                Self::Struct {
                    target: target.clone(),
                    children,
                }
            }
            _ if item(source).is_some() && item(target).is_some() => {
                let (previous, next) = item(source)
                    .zip(item(target))
                    .expect("the list dtypes were matched");
                Self::List {
                    target: target.clone(),
                    child: Box::new(Self::bind(
                        previous.dtype(),
                        next.dtype(),
                        rounding,
                        depth + 1,
                    )?),
                }
            }
            (Utf8View, _) if !target.is_nested() => Self::FromText(target.clone(), rounding),
            (_, Utf8View) if !source.is_nested() => Self::ToText,
            _ if numeric_pair(source, target) => Self::Numeric(target.clone()),
            (Timestamp(old, zone1), Timestamp(new, zone2))
                if zone1.is_some() == zone2.is_some() =>
            {
                ticks(tick_rate(*new), tick_rate(*old))
            }
            (Duration(old), Duration(new)) => ticks(tick_rate(*new), tick_rate(*old)),
            (Date32, Timestamp(unit, None)) => ticks(86_400 * tick_rate(*unit), 1),
            (Timestamp(unit, None), Date32) => ticks(1, 86_400 * tick_rate(*unit)),
            _ => {
                return Err(execution(format!(
                    "unsupported cast from {source:?} to {target:?}"
                )));
            }
        })
    }

    fn apply(&self, source: &dyn Array) -> Result<Box<dyn Array>, NativePluginError> {
        match self {
            Self::Identity => Ok(source.to_boxed()),
            Self::Nulls(target) => Ok(new_null_array(target.clone(), source.len())),
            Self::FromText(target, rounding) => from_text(array(source)?, target, *rounding),
            Self::ToText => to_text(source),
            Self::Numeric(target) => exact_native(source, target),
            Self::Ticks {
                target,
                factor,
                divisor,
            } => cast_ticks(source, target, *factor, *divisor),
            Self::List { target, child } => cast_list(source, target, child),
            Self::Struct { target, children } => {
                let source = array::<StructArray>(source)?;
                let fields = children
                    .iter()
                    .map(|(index, plan)| plan.apply(source.values()[*index].as_ref()))
                    .collect::<Result<Vec<_>, _>>()?;
                let valid = (0..source.len())
                    .map(|row| {
                        source.is_valid(row)
                            && children.iter().zip(&fields).all(|((index, _), field)| {
                                source.values()[*index].is_null(row) || field.is_valid(row)
                            })
                    })
                    .collect();
                Ok(Box::new(StructArray::new(
                    target.clone(),
                    source.len(),
                    fields,
                    Some(valid),
                )))
            }
        }
    }
}

fn array<T: 'static>(source: &dyn Array) -> Result<&T, NativePluginError> {
    source
        .as_any()
        .downcast_ref()
        .ok_or(NativePluginError::ChangedSchema)
}

fn cast_ticks(
    source: &dyn Array,
    target: &ArrowDataType,
    factor: i64,
    divisor: i64,
) -> Result<Box<dyn Array>, NativePluginError> {
    let ticks = |value: i64| {
        let scaled = i128::from(value) * i128::from(factor);
        (scaled % i128::from(divisor) == 0)
            .then(|| scaled / i128::from(divisor))
            .and_then(|value| i64::try_from(value).ok())
    };
    if *source.dtype() == ArrowDataType::Date32 {
        let source = array::<PrimitiveArray<i32>>(source)?;
        let result = PrimitiveArray::<i64>::from_trusted_len_iter(
            source.iter().map(|v| v.and_then(|&v| ticks(v.into()))),
        );
        return Ok(Box::new(result.to(target.clone())));
    }
    let values = array::<PrimitiveArray<i64>>(source)?;
    if *target == ArrowDataType::Date32 {
        let result = PrimitiveArray::<i32>::from_trusted_len_iter(values.iter().map(|v| {
            v.and_then(|&v| ticks(v))
                .and_then(|v| i32::try_from(v).ok())
        }));
        return Ok(Box::new(result.to(target.clone())));
    }
    if factor == divisor {
        return Ok(Box::new(values.clone().to(target.clone())));
    }
    let result = PrimitiveArray::<i64>::from_trusted_len_iter(
        values.iter().map(|v| v.and_then(|&v| ticks(v))),
    );
    Ok(Box::new(result.to(target.clone())))
}

fn exact_native(
    source: &dyn Array,
    target: &ArrowDataType,
) -> Result<Box<dyn Array>, NativePluginError> {
    let converted = cast_default(source, target).map_err(execution)?;
    let restored = cast_default(converted.as_ref(), source.dtype()).map_err(execution)?;
    let other_float = float(target);
    let valid: Bitmap = match source.dtype() {
        ArrowDataType::Float32 => array::<PrimitiveArray<f32>>(source)?
            .iter()
            .zip(array::<PrimitiveArray<f32>>(restored.as_ref())?.iter())
            .map(|(a, b)| {
                a.zip(b)
                    .is_some_and(|(&a, &b)| exact_float(f64::from(a), f64::from(b), other_float))
            })
            .collect(),
        ArrowDataType::Float64 => array::<PrimitiveArray<f64>>(source)?
            .iter()
            .zip(array::<PrimitiveArray<f64>>(restored.as_ref())?.iter())
            .map(|(a, b)| {
                a.zip(b)
                    .is_some_and(|(&a, &b)| exact_float(a, b, other_float))
            })
            .collect(),
        _ => {
            let mismatch = crate::comparison::Comparison::Eq
                .failure_mask(source, restored.as_ref())
                .map_err(execution)?;
            (0..source.len())
                .map(|row| {
                    converted.is_valid(row) && restored.is_valid(row) && !mismatch.value(row)
                })
                .collect()
        }
    };
    Ok(converted.with_validity(Some(valid)))
}

fn exact_float(source: f64, restored: f64, other_float: bool) -> bool {
    if other_float {
        source == restored || (source.is_nan() && restored.is_nan())
    } else {
        source == restored && (source != 0.0 || source.is_sign_positive())
    }
}

fn cast_list(
    source: &dyn Array,
    target: &ArrowDataType,
    child: &Plan,
) -> Result<Box<dyn Array>, NativePluginError> {
    use ArrowDataType::*;
    type Bounds<'a> = Box<dyn Fn(usize) -> (usize, usize) + 'a>;
    let (values, ranges): (&dyn Array, Bounds<'_>) = match source.dtype() {
        List(_) => {
            let source = array::<ListArray<i32>>(source)?;
            (
                source.values().as_ref(),
                Box::new(|row| source.offsets().start_end(row)),
            )
        }
        LargeList(_) => {
            let source = array::<ListArray<i64>>(source)?;
            (
                source.values().as_ref(),
                Box::new(|row| source.offsets().start_end(row)),
            )
        }
        FixedSizeList(_, width) => {
            let source = array::<FixedSizeListArray>(source)?;
            (
                source.values().as_ref(),
                Box::new(move |row| (row * width, (row + 1) * width)),
            )
        }
        _ => return Err(NativePluginError::ChangedSchema),
    };
    let converted = child.apply(values)?;
    let fixed = match target {
        FixedSizeList(_, width) => Some(*width),
        _ => None,
    };
    let mut validity = MutableBitmap::with_capacity(source.len());
    let mut offsets = Offsets::<i64>::with_capacity(source.len());
    let mut builder = make_builder(converted.dtype());
    for row in 0..source.len() {
        let (start, end) = ranges(row);
        let len = end - start;
        let active = source.is_valid(row)
            && fixed.is_none_or(|width| width == len)
            && (start..end).all(|index| values.is_null(index) || converted.is_valid(index));
        validity.push(active);
        if active {
            builder.subslice_extend(converted.as_ref(), start, len, ShareStrategy::Always);
        } else if let Some(width) = fixed {
            builder.extend_nulls(width);
        }
        if fixed.is_none() {
            offsets
                .try_push(if active { len } else { 0 })
                .map_err(execution)?;
        }
    }
    let values = builder.freeze_reset();
    let validity = Some(validity.into());
    if fixed.is_some() {
        Ok(Box::new(FixedSizeListArray::new(
            target.clone(),
            source.len(),
            values,
            validity,
        )))
    } else {
        Ok(Box::new(ListArray::<i64>::new(
            target.clone(),
            offsets.into(),
            values,
            validity,
        )))
    }
}

static FLOAT_VALUE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\A[+-]?[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?\z").expect("valid float syntax")
});

fn text_is_zero(text: &str) -> bool {
    text.split(['e', 'E'])
        .next()
        .is_some_and(|s| !s.bytes().any(|b| matches!(b, b'1'..=b'9')))
}

fn exact_decimal_float(text: &str, float: f64) -> bool {
    if float == 0.0 {
        return text_is_zero(text);
    }
    let text = text.trim_start_matches(['+', '-']);
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => {
            let Ok(exponent) = exponent.parse::<i64>() else {
                return false;
            };
            (mantissa, exponent)
        }
        None => (text, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let leading = whole
        .bytes()
        .chain(fraction.bytes())
        .take_while(|&digit| digit == b'0')
        .count();
    let trailing = fraction
        .bytes()
        .rev()
        .chain(whole.bytes().rev())
        .take_while(|&digit| digit == b'0')
        .count();
    let digits = whole.len() + fraction.len() - leading - trailing;
    if digits > 1080 {
        return false;
    }
    let Some(power) = exponent
        .checked_sub(fraction.len() as i64)
        .and_then(|value| value.checked_add(trailing as i64))
    else {
        return false;
    };
    if !(-1080..=310).contains(&power) {
        return false;
    }
    let digits: Vec<_> = whole
        .bytes()
        .chain(fraction.bytes())
        .skip(leading)
        .take(digits)
        .collect();
    let Some(mut decimal) = BigUint::parse_bytes(&digits, 10) else {
        return false;
    };
    let bits = float.to_bits();
    let exponent = ((bits >> 52) & 0x7ff) as i32;
    let mantissa = (bits & ((1_u64 << 52) - 1)) + if exponent == 0 { 0 } else { 1_u64 << 52 };
    let binary_power = exponent.max(1) - 1023 - 52;
    let mut binary = BigUint::from(mantissa);
    if power >= 0 {
        decimal *= BigUint::from(10_u8).pow(power as u32);
    } else {
        binary *= BigUint::from(10_u8).pow(power.unsigned_abs() as u32);
    }
    if binary_power >= 0 {
        binary <<= binary_power as usize;
    } else {
        decimal <<= binary_power.unsigned_abs() as usize;
    }
    decimal == binary
}

fn from_text(
    source: &Utf8ViewArray,
    target: &ArrowDataType,
    rounding: FloatRounding,
) -> Result<Box<dyn Array>, NativePluginError> {
    use ArrowDataType::*;
    macro_rules! values {
        ($type:ty, $parse:expr) => {{
            let array = PrimitiveArray::<$type>::from_trusted_len_iter(
                source.iter().map(|value| value.and_then($parse)),
            );
            Ok(Box::new(array.to(target.clone())))
        }};
    }
    if integer(target) {
        return cast_default(source, target).map_err(execution);
    }
    static ZERO: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\A[+-]?0+(?:\.0+)?(?:[eE][+-]?[0-9]+)?\z").expect("valid zero syntax")
    });
    let valid_float = |text, value: f64| {
        FLOAT_VALUE.is_match(text)
            && value.is_finite()
            && (value != 0.0 || ZERO.is_match(text))
            && (rounding == FloatRounding::Nearest || exact_decimal_float(text, value))
    };
    match target {
        Float32 => values!(f32, |text: &str| {
            let value = match rounding {
                FloatRounding::Nearest => text.parse().ok()?,
                FloatRounding::Exact => text.parse::<f64>().ok()? as f32,
            };
            valid_float(text, f64::from(value)).then_some(value)
        }),
        Float64 => values!(f64, |text: &str| {
            let value = text.parse().ok()?;
            valid_float(text, value).then_some(value)
        }),
        Boolean => Ok(Box::new(BooleanArray::from_trusted_len_iter(
            source
                .iter()
                .map(|text| text.and_then(|text| crate::scalar_text::parse_boolean(text).ok())),
        ))),
        Decimal(precision, scale) => values!(i128, |text| FixedPoint::parse(
            text, *precision, *scale, true
        )
        .ok()?
        .coefficient(*scale as u32)),
        Date32 => values!(i32, |text| i32::try_from(temporal::parse_date(text).ok()?)
            .ok()),
        Time64(ArrowUnit::Nanosecond) => values!(i64, |text| temporal::parse_time(text).ok()),
        Timestamp(unit, zone) => {
            let unit = as_text_unit(*unit).ok_or_else(|| execution("unsupported datetime unit"))?;
            let policy = if zone.is_some() {
                temporal::OffsetPolicy::Required
            } else {
                temporal::OffsetPolicy::Forbidden
            };
            values!(i64, |text| temporal::parse_timestamp(text, unit, policy)
                .ok())
        }
        Duration(_) => values!(i64, |text: &str| integer_form(text, NumberSyntax::Csv)
            .then(|| text.parse().ok())
            .flatten()),
        BinaryView => {
            let mut output = MutableBinaryViewArray::<[u8]>::with_capacity(source.len());
            for value in source.iter() {
                output.push(value.and_then(|value| crate::scalar_text::decode_binary(value).ok()));
            }
            Ok(Box::new(BinaryViewArray::from(output)))
        }
        _ => Err(execution("unsupported scalar cast from String")),
    }
}

fn to_text(source: &dyn Array) -> Result<Box<dyn Array>, NativePluginError> {
    use ArrowDataType::*;
    let mut output = MutableBinaryViewArray::<str>::with_capacity(source.len());
    match source.dtype() {
        BinaryView => {
            for value in array::<BinaryViewArray>(source)?.iter() {
                output.push(value.map(|value| STANDARD.encode(value)));
            }
        }
        Date32 => {
            for value in array::<PrimitiveArray<i32>>(source)?.iter() {
                output.push(
                    value
                        .and_then(|&days| DateTime::from_timestamp(i64::from(days) * 86_400, 0))
                        .map(|date| date.format("%Y-%m-%d").to_string()),
                );
            }
        }
        Time64(ArrowUnit::Nanosecond) => {
            for value in array::<PrimitiveArray<i64>>(source)?.iter() {
                output.push(
                    value
                        .and_then(|&ticks| {
                            let seconds = u32::try_from(ticks.div_euclid(1_000_000_000)).ok()?;
                            NaiveTime::from_num_seconds_from_midnight_opt(
                                seconds,
                                ticks.rem_euclid(1_000_000_000) as u32,
                            )
                        })
                        .map(|time| time.format("%H:%M:%S%.9f").to_string()),
                );
            }
        }
        Timestamp(unit, zone) => {
            let rate = tick_rate(*unit);
            let decimals = rate.ilog10() as usize;
            let suffix = if zone.is_some() { "Z" } else { "" };
            for value in array::<PrimitiveArray<i64>>(source)?.iter() {
                output.push(value.and_then(|&ticks| {
                    let nanos = (ticks.rem_euclid(rate) * (1_000_000_000 / rate)) as u32;
                    let instant = DateTime::from_timestamp(ticks.div_euclid(rate), nanos)?;
                    let stamp = instant.format("%Y-%m-%dT%H:%M:%S");
                    let fraction = i64::from(instant.nanosecond()) / (1_000_000_000 / rate);
                    Some(format!("{stamp}.{fraction:0decimals$}{suffix}"))
                }));
            }
        }
        Duration(_) => {
            return cast_default(
                &array::<PrimitiveArray<i64>>(source)?.clone().to(Int64),
                &Utf8View,
            )
            .map_err(execution);
        }
        _ => return cast_default(source, &Utf8View).map_err(execution),
    }
    Ok(Box::new(Utf8ViewArray::from(output)))
}

pub(super) fn register(registry: &mut PluginRegistry<&'static str, Plugin>) {
    register_with_schema(
        registry,
        "core.cast",
        &[(VALUE, None)],
        super::IssueMode::Declared,
        |params: Params, fields| {
            let target = params.dtype.parse().map_err(|_| {
                NativePluginError::InvalidParameterPath(vec![crate::config::ConfigLocation::Key(
                    "dtype".to_owned(),
                )])
            })?;
            let target = dtype(&target)?;
            let plan = Plan::bind(fields[0].1.dtype(), &target, params.float_rounding, 0)?;
            let message = format!(
                "Non-null value cannot be cast to {} without loss",
                params.dtype
            );
            Ok(move |inputs: &[Input<'_>]| {
                let source = &inputs[0];
                let value = plan.apply(source.values)?;
                let issues = if params.strict {
                    let mask = (0..value.len())
                        .map(|row| source.values.is_valid(row) && value.is_null(row))
                        .collect();
                    let mut issue = source
                        .issue(
                            BooleanArray::new(ArrowDataType::Boolean, mask, None),
                            ("CAST_INVALID", ""),
                        )
                        .with_raw_value();
                    issue.message = Cow::Owned(message.clone());
                    vec![issue]
                } else {
                    vec![]
                };
                Ok(NativeResult { value, issues })
            })
        },
    );
}

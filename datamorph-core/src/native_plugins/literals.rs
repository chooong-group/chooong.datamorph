use std::str::FromStr;

use polars_arrow::array::{Array, BooleanArray, PrimitiveArray, Utf8ViewArray};
use polars_arrow::datatypes::{ArrowDataType, TimeUnit};
use polars_arrow::types::NativeType;
use serde::Deserialize;
use serde_json::Value;

use super::{
    Input, NativePluginError, NativeResult, Plugin, PluginRegistry, VALUE, execution,
    register_with_schema,
};
use crate::{dtypes, nulls, numeric_range, numeric_text::FixedPoint, temporal};

fn integer_text(value: &Value) -> Result<String, NativePluginError> {
    let text = value
        .as_number()
        .ok_or(NativePluginError::InvalidParameters)?
        .to_string();
    if text.contains(['.', 'e', 'E']) {
        return Err(NativePluginError::InvalidParameters);
    }
    Ok(text)
}

fn integer<T: FromStr>(value: &Value) -> Result<T, NativePluginError> {
    integer_text(value)?
        .parse()
        .map_err(|_| NativePluginError::InvalidParameters)
}

fn float64(value: &Value) -> Result<f64, NativePluginError> {
    let number = value
        .as_number()
        .ok_or(NativePluginError::InvalidParameters)?;
    let converted = number
        .as_f64()
        .filter(|value| value.is_finite())
        .ok_or(NativePluginError::InvalidParameters)?;
    if let Ok(integer) = integer_text(value) {
        if integer == "-0" {
            return Ok(0.0);
        }
        if format!("{converted:.0}") != integer {
            return Err(NativePluginError::InvalidParameters);
        }
    }
    Ok(converted)
}

fn float32(value: &Value) -> Result<f32, NativePluginError> {
    let value = float64(value)?;
    let single = value as f32;
    if f64::from(single) != value {
        return Err(NativePluginError::InvalidParameters);
    }
    Ok(single)
}

fn decimal_text(value: &Value) -> Result<String, NativePluginError> {
    match value {
        Value::String(text) => Ok(text.clone()),
        Value::Number(_) => integer_text(value),
        _ => Err(NativePluginError::InvalidParameters),
    }
}

macro_rules! number_types {
    ($dtype:expr, $operation:ident, $decimal:ident, $other:expr) => {
        match $dtype {
            ArrowDataType::Int8 => $operation!(i8, integer),
            ArrowDataType::Int16 => $operation!(i16, integer),
            ArrowDataType::Int32 => $operation!(i32, integer),
            ArrowDataType::Int64 => $operation!(i64, integer),
            ArrowDataType::Int128 => $operation!(i128, integer),
            ArrowDataType::UInt8 => $operation!(u8, integer),
            ArrowDataType::UInt16 => $operation!(u16, integer),
            ArrowDataType::UInt32 => $operation!(u32, integer),
            ArrowDataType::UInt64 => $operation!(u64, integer),
            ArrowDataType::UInt128 => $operation!(u128, integer),
            ArrowDataType::Float32 => $operation!(f32, float32),
            ArrowDataType::Float64 => $operation!(f64, float64),
            ArrowDataType::Decimal(precision, scale) => $decimal!(*precision, *scale),
            _ => $other,
        }
    };
}

fn replacement(dtype: &ArrowDataType, value: &Value) -> Result<Box<dyn Array>, NativePluginError> {
    fn one<T: NativeType>(value: T, dtype: &ArrowDataType) -> Box<dyn Array> {
        Box::new(PrimitiveArray::from_vec(vec![value]).to(dtype.clone()))
    }

    macro_rules! numeric_replacement {
        ($type:ty, $parse:ident) => {
            $parse(value).map(|literal: $type| one(literal, dtype))
        };
    }
    macro_rules! decimal_replacement {
        ($precision:expr, $scale:expr) => {{
            let text = decimal_text(value)?;
            let fixed = FixedPoint::parse(&text, $precision, $scale, true).map_err(execution)?;
            let scale = u32::try_from($scale).map_err(|_| NativePluginError::InvalidParameters)?;
            let coefficient = fixed
                .coefficient(scale)
                .ok_or(NativePluginError::InvalidParameters)?;
            Ok(one(coefficient, dtype))
        }};
    }
    number_types!(
        dtype,
        numeric_replacement,
        decimal_replacement,
        match dtype {
            ArrowDataType::Boolean => value
                .as_bool()
                .map(|value| Box::new(BooleanArray::from_slice([value])) as Box<dyn Array>)
                .ok_or(NativePluginError::InvalidParameters),
            ArrowDataType::Utf8View => value
                .as_str()
                .map(|value| Box::new(Utf8ViewArray::from_slice_values([value])) as Box<dyn Array>)
                .ok_or(NativePluginError::InvalidParameters),
            ArrowDataType::Timestamp(unit, Some(_)) => {
                let unit = match unit {
                    TimeUnit::Millisecond => dtypes::TimeUnit::Milliseconds,
                    TimeUnit::Microsecond => dtypes::TimeUnit::Microseconds,
                    TimeUnit::Nanosecond => dtypes::TimeUnit::Nanoseconds,
                    TimeUnit::Second => {
                        return Err(execution(nulls::FillNullError::UnsupportedDtype));
                    }
                };
                let text = value.as_str().ok_or(NativePluginError::InvalidParameters)?;
                let ticks = temporal::parse_timestamp(text, unit, temporal::OffsetPolicy::Required)
                    .map_err(execution)?;
                Ok(one(ticks, dtype))
            }
            _ => Err(execution(nulls::FillNullError::UnsupportedDtype)),
        }
    )
}

type RangeCheck = dyn Fn(&Input<'_>) -> Result<BooleanArray, NativePluginError> + Send + Sync;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RangeParams {
    minimum: Option<Value>,
    maximum: Option<Value>,
}

fn range_check(
    dtype: &ArrowDataType,
    params: RangeParams,
) -> Result<Box<RangeCheck>, NativePluginError> {
    use numeric_range::{NumericRange, NumericRangeValue};
    fn bind<T: NumericRangeValue>(range: NumericRange<T>) -> Box<RangeCheck> {
        Box::new(move |input| range.out_of_range(input.array()?).map_err(execution))
    }
    let minimum = params.minimum.as_ref();
    let maximum = params.maximum.as_ref();
    macro_rules! numeric_range {
        ($type:ty, $parse:ident) => {
            NumericRange::<$type>::new(
                minimum.map($parse).transpose()?,
                maximum.map($parse).transpose()?,
            )
            .map(bind)
            .map_err(execution)
        };
    }
    macro_rules! decimal_range {
        ($precision:expr, $scale:expr) => {{
            let precision =
                u8::try_from($precision).map_err(|_| NativePluginError::InvalidParameters)?;
            let scale = u8::try_from($scale).map_err(|_| NativePluginError::InvalidParameters)?;
            NumericRange::decimal(
                minimum.map(decimal_text).transpose()?.as_deref(),
                maximum.map(decimal_text).transpose()?.as_deref(),
                precision,
                scale,
            )
            .map(bind)
            .map_err(execution)
        }};
    }
    number_types!(
        dtype,
        numeric_range,
        decimal_range,
        Err(execution(
            "expected an Integer, Float or Decimal input column"
        ))
    )
}

pub(super) fn register(registry: &mut PluginRegistry<&'static str, Plugin>) {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct FillParams {
        value: Value,
    }
    register_with_schema(
        registry,
        nulls::FILL_NULL_ID,
        &[(VALUE, None)],
        super::IssueMode::None,
        |params: FillParams, fields| {
            let literal = replacement(fields[0].1.dtype(), &params.value)?;
            Ok(move |inputs: &[Input<'_>]| {
                Ok(NativeResult {
                    value: nulls::fill_null(inputs[0].values, literal.as_ref())
                        .map_err(execution)?,
                    issues: Vec::new(),
                })
            })
        },
    );
    register_with_schema(
        registry,
        numeric_range::VALIDATE_RANGE_ID,
        &[(VALUE, None)],
        super::IssueMode::Declared,
        |params: RangeParams, fields| {
            let check = range_check(fields[0].1.dtype(), params)?;
            Ok(move |inputs: &[Input<'_>]| {
                let source = &inputs[0];
                let invalid = check(source)?;
                Ok(NativeResult {
                    value: source.values.to_boxed(),
                    issues: vec![
                        source
                            .issue(
                                invalid,
                                (
                                    numeric_range::VALUE_OUT_OF_RANGE,
                                    numeric_range::VALUE_OUT_OF_RANGE_MESSAGE,
                                ),
                            )
                            .with_raw_value(),
                    ],
                })
            })
        },
    );
}

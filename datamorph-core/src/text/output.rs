//! Convert typed Arrow columns into the wire values shared by CSV and NDJSON.

use std::fmt;

use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, NaiveTime};
use polars_arrow::{
    array::{
        Array, BinaryArray, BinaryViewArray, FixedSizeListArray, ListArray, MutableBinaryViewArray,
        PrimitiveArray, StructArray, Utf8ViewArray,
    },
    bitmap::{Bitmap, BitmapBuilder, and},
    datatypes::{ArrowDataType as Dtype, Field, TimeUnit},
    temporal_conversions::date32_to_date_opt,
    types::NativeType,
};
use polars_compute::cast::cast_default;
use polars_json::json::write::new_serializer;
use polars_utils::float16::pf16;

use crate::temporal::{FIRST_SECOND, LAST_SECOND, SECONDS_PER_DAY};

#[derive(Debug, PartialEq, Eq)]
pub enum TextEncodingError {
    Unsupported,
    Value(usize),
    TimestampRange(usize),
}

impl fmt::Display for TextEncodingError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsupported => formatter.write_str("unsupported Arrow layout for text output"),
            Self::Value(column) => {
                write!(formatter, "unrepresentable text value in column {column}")
            }
            Self::TimestampRange(column) => {
                write!(
                    formatter,
                    "column {column}: timestamp is outside UTC years 0001–9999"
                )
            }
        }
    }
}

impl std::error::Error for TextEncodingError {}

#[derive(Clone, Copy)]
enum Invalid {
    Layout,
    Value,
    TimestampRange,
}

pub fn encode_batch(batch: &StructArray, csv: bool) -> Result<StructArray, TextEncodingError> {
    if batch.null_count() != 0 {
        return Err(TextEncodingError::Unsupported);
    }
    let columns = batch
        .values()
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let encode = || {
                let encoded = normalize(column.as_ref(), None)?;
                if !csv {
                    return Ok(encoded);
                }
                if matches!(
                    encoded.dtype(),
                    Dtype::Struct(_) | Dtype::LargeList(_) | Dtype::FixedSizeList(..)
                ) {
                    let mut serializer = new_serializer(encoded.as_ref(), 0, encoded.len());
                    let mut values = MutableBinaryViewArray::<str>::new();
                    for i in 0..encoded.len() {
                        let bytes = serializer.next().ok_or(Invalid::Layout)?;
                        if encoded.is_valid(i) {
                            values.push_value(
                                std::str::from_utf8(bytes).map_err(|_| Invalid::Layout)?,
                            );
                        } else {
                            values.push_null();
                        }
                    }
                    Ok(Utf8ViewArray::from(values).boxed())
                } else {
                    cast_default(encoded.as_ref(), &Dtype::Utf8View).map_err(|_| Invalid::Layout)
                }
            };
            encode().map_err(|error| match error {
                Invalid::Value => TextEncodingError::Value(index),
                Invalid::TimestampRange => TextEncodingError::TimestampRange(index),
                Invalid::Layout => TextEncodingError::Unsupported,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let fields = batch
        .fields()
        .iter()
        .zip(&columns)
        .map(|(field, column)| {
            Field::new(
                field.name.clone(),
                column.dtype().clone(),
                field.is_nullable,
            )
        })
        .collect();
    StructArray::try_new(Dtype::Struct(fields), batch.len(), columns, None)
        .map_err(|_| TextEncodingError::Unsupported)
}

pub(crate) fn diagnostic_scalar(
    array: &dyn Array,
    row: usize,
) -> Result<Option<String>, TextEncodingError> {
    if array.dtype().is_nested() {
        return Ok(None);
    }
    let scalar = array.sliced(row, 1);
    // Diagnostics are strings, so rejected non-finite floats can be represented.
    // Typed text sinks still reject these values in normalize().
    let scalar = match scalar.dtype() {
        Dtype::Float32 | Dtype::Float64 => scalar,
        _ => normalize(scalar.as_ref(), None).map_err(|_| TextEncodingError::Value(0))?,
    };
    let text = cast_default(scalar.as_ref(), &Dtype::Utf8View)
        .map_err(|_| TextEncodingError::Unsupported)?;
    Ok(typed::<Utf8ViewArray>(text.as_ref())
        .map_err(|_| TextEncodingError::Unsupported)?
        .get(0)
        .map(str::to_owned))
}

fn typed<T: Array + 'static>(array: &dyn Array) -> Result<&T, Invalid> {
    array.as_any().downcast_ref().ok_or(Invalid::Layout)
}

fn visible(ancestor: Option<&Bitmap>, index: usize) -> bool {
    ancestor.is_none_or(|bitmap| bitmap.get_bit(index))
}

fn validity(ancestor: Option<&Bitmap>, array: &dyn Array) -> Option<Bitmap> {
    match (ancestor, array.validity()) {
        (Some(ancestor), Some(own)) => Some(and(ancestor, own)),
        (left, right) => left.or(right).cloned(),
    }
}

fn sequence_visibility(
    parent: Option<Bitmap>,
    start: usize,
    total: usize,
    lengths: impl Iterator<Item = usize>,
) -> Option<Bitmap> {
    let mut mask = BitmapBuilder::new();
    mask.extend_constant(start, false);
    for (index, length) in lengths.enumerate() {
        mask.extend_constant(length, visible(parent.as_ref(), index));
    }
    mask.extend_constant(total - mask.len(), false);
    mask.into_opt_validity()
}

fn primitive_text<T: NativeType>(
    array: &dyn Array,
    ancestor: Option<&Bitmap>,
    convert: impl Fn(T) -> Option<String>,
) -> Result<Box<dyn Array>, Invalid> {
    let mut output = MutableBinaryViewArray::<str>::new();
    for (i, value) in typed::<PrimitiveArray<T>>(array)?.iter().enumerate() {
        if let Some(value) = value.filter(|_| visible(ancestor, i)) {
            output.push_value(convert(*value).ok_or(Invalid::Value)?);
        } else {
            output.push_null();
        }
    }
    Ok(Utf8ViewArray::from(output).boxed())
}

fn check_float<T: NativeType>(
    array: &dyn Array,
    ancestor: Option<&Bitmap>,
    finite: impl Fn(T) -> bool,
) -> Result<(), Invalid> {
    if typed::<PrimitiveArray<T>>(array)?
        .iter()
        .enumerate()
        .any(|(i, v)| visible(ancestor, i) && v.is_some_and(|v| !finite(*v)))
    {
        return Err(Invalid::Value);
    }
    Ok(())
}

fn ticks(unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    }
}

fn timestamp(value: i64, unit: TimeUnit, with_zone: bool) -> Option<String> {
    let scale = ticks(unit);
    let secs = value.div_euclid(scale);
    if !(FIRST_SECOND..=LAST_SECOND).contains(&secs) {
        return None;
    }
    let fraction = value.rem_euclid(scale);
    let nanos = u32::try_from(fraction * (1_000_000_000 / scale)).ok()?;
    let utc = DateTime::from_timestamp(secs, nanos)?;
    let format = match unit {
        TimeUnit::Second => "%Y-%m-%dT%H:%M:%S",
        TimeUnit::Millisecond => "%Y-%m-%dT%H:%M:%S%.3f",
        TimeUnit::Microsecond => "%Y-%m-%dT%H:%M:%S%.6f",
        TimeUnit::Nanosecond => "%Y-%m-%dT%H:%M:%S%.9f",
    };
    let mut output = utc.format(format).to_string();
    if with_zone {
        output.push('Z');
    }
    Some(output)
}

fn time(value: i64, unit: TimeUnit) -> Option<String> {
    let scale = ticks(unit);
    let secs = u32::try_from(value.div_euclid(scale)).ok()?;
    let nanos = u32::try_from(value.rem_euclid(scale) * (1_000_000_000 / scale)).ok()?;
    let time = NaiveTime::from_num_seconds_from_midnight_opt(secs, nanos)?;
    Some(time.format("%H:%M:%S%.9f").to_string())
}

fn normalize(array: &dyn Array, ancestor: Option<&Bitmap>) -> Result<Box<dyn Array>, Invalid> {
    match array.dtype() {
        Dtype::Struct(_) => {
            let array = typed::<StructArray>(array)?;
            let visible = validity(ancestor, array);
            let columns = array
                .values()
                .iter()
                .map(|child| normalize(child.as_ref(), visible.as_ref()))
                .collect::<Result<Vec<_>, _>>()?;
            let fields = array
                .fields()
                .iter()
                .zip(&columns)
                .map(|(field, child)| {
                    Field::new(field.name.clone(), child.dtype().clone(), field.is_nullable)
                })
                .collect();
            Ok(StructArray::new(
                Dtype::Struct(fields),
                array.len(),
                columns,
                array.validity().cloned(),
            )
            .boxed())
        }
        Dtype::List(field) => {
            let array = cast_default(array, &Dtype::LargeList(field.clone()))
                .map_err(|_| Invalid::Layout)?;
            normalize(array.as_ref(), ancestor)
        }
        Dtype::LargeList(field) => {
            let array = typed::<ListArray<i64>>(array)?;
            let offsets = array.offsets();
            let start = *offsets.first() as usize;
            let parent = validity(ancestor, array);
            let visible = if parent.is_none()
                && start == 0
                && *offsets.last() as usize == array.values().len()
            {
                None
            } else {
                sequence_visibility(parent, start, array.values().len(), offsets.lengths())
            };
            let child = normalize(array.values().as_ref(), visible.as_ref())?;
            let dtype = Dtype::LargeList(Box::new(Field::new(
                field.name.clone(),
                child.dtype().clone(),
                field.is_nullable,
            )));
            Ok(ListArray::new(dtype, offsets.clone(), child, array.validity().cloned()).boxed())
        }
        Dtype::FixedSizeList(field, width) => {
            let array = typed::<FixedSizeListArray>(array)?;
            let visible = validity(ancestor, array).and_then(|visible| {
                sequence_visibility(
                    Some(visible),
                    0,
                    array.values().len(),
                    std::iter::repeat_n(*width, array.len()),
                )
            });
            let child = normalize(array.values().as_ref(), visible.as_ref())?;
            let dtype = Dtype::FixedSizeList(
                Box::new(Field::new(
                    field.name.clone(),
                    child.dtype().clone(),
                    field.is_nullable,
                )),
                *width,
            );
            Ok(
                FixedSizeListArray::new(dtype, array.len(), child, array.validity().cloned())
                    .boxed(),
            )
        }
        Dtype::Timestamp(unit, zone) => {
            primitive_text(array, ancestor, |v| timestamp(v, *unit, zone.is_some())).map_err(
                |error| match error {
                    Invalid::Value => Invalid::TimestampRange,
                    other => other,
                },
            )
        }
        Dtype::Duration(_) => cast_default(array, &Dtype::Int64).map_err(|_| Invalid::Layout),
        Dtype::Time32(unit) => primitive_text(array, ancestor, |v: i32| time(v.into(), *unit)),
        Dtype::Time64(unit) => primitive_text(array, ancestor, |v| time(v, *unit)),
        Dtype::Date32 => primitive_text(array, ancestor, |days: i32| {
            let seconds = i64::from(days) * SECONDS_PER_DAY;
            if !(FIRST_SECOND..=LAST_SECOND).contains(&seconds) {
                return None;
            }
            Some(date32_to_date_opt(days)?.to_string())
        }),
        Dtype::Decimal(..) => cast_default(array, &Dtype::Utf8View).map_err(|_| Invalid::Layout),
        Dtype::BinaryView | Dtype::LargeBinary | Dtype::Binary => {
            let mut output = MutableBinaryViewArray::<str>::new();
            fn push<'a>(
                output: &mut MutableBinaryViewArray<str>,
                values: impl Iterator<Item = Option<&'a [u8]>>,
            ) {
                for value in values {
                    if let Some(value) = value {
                        output.push_value(STANDARD.encode(value));
                    } else {
                        output.push_null();
                    }
                }
            }
            match array.dtype() {
                Dtype::BinaryView => push(&mut output, typed::<BinaryViewArray>(array)?.iter()),
                Dtype::LargeBinary => push(&mut output, typed::<BinaryArray<i64>>(array)?.iter()),
                _ => push(&mut output, typed::<BinaryArray<i32>>(array)?.iter()),
            }
            Ok(Utf8ViewArray::from(output).boxed())
        }
        Dtype::Float16 => {
            check_float(array, ancestor, pf16::is_finite)?;
            Ok(array.to_boxed())
        }
        Dtype::Float32 => {
            check_float(array, ancestor, f32::is_finite)?;
            Ok(array.to_boxed())
        }
        Dtype::Float64 => {
            check_float(array, ancestor, f64::is_finite)?;
            Ok(array.to_boxed())
        }
        Dtype::Utf8 => cast_default(array, &Dtype::Utf8View).map_err(|_| Invalid::Layout),
        dtype if crate::ndjson::normalized_json(dtype) => Ok(array.to_boxed()),
        _ => Err(Invalid::Layout),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ndjson::NdjsonWriter;

    #[test]
    fn typed_output_checks_only_visible_values_and_preserves_wire_types() {
        let amount = PrimitiveArray::from_slice([125_i128, 0]).to(Dtype::Decimal(12, 2));
        let times = PrimitiveArray::from_slice([-1_i64, i64::MAX]).to(Dtype::Timestamp(
            TimeUnit::Microsecond,
            Some("Europe/Berlin".into()),
        ));
        let nested = StructArray::new(
            Dtype::Struct(vec![
                Field::new("amount".into(), amount.dtype().clone(), true),
                Field::new("time".into(), times.dtype().clone(), true),
            ]),
            2,
            vec![amount.boxed(), times.boxed()],
            Some([true, false].into_iter().collect()),
        );
        let make_batch = |nested: StructArray| {
            StructArray::new(
                Dtype::Struct(vec![Field::new(
                    "event".into(),
                    nested.dtype().clone(),
                    true,
                )]),
                2,
                vec![nested.boxed()],
                None,
            )
        };
        let batch = make_batch(nested.clone());
        let mut writer = NdjsonWriter::new(Vec::new(), Some(256));
        writer
            .write_batch(&encode_batch(&batch, false).unwrap())
            .unwrap();
        assert_eq!(writer.finish().unwrap(),
            b"{\"event\":{\"amount\":\"1.25\",\"time\":\"1969-12-31T23:59:59.999999Z\"}}\n{\"event\":null}\n");
        let csv = encode_batch(&batch, true).unwrap();
        let column = typed::<Utf8ViewArray>(csv.values()[0].as_ref())
            .ok()
            .unwrap();
        assert_eq!(
            column.get(0),
            Some(r#"{"amount":"1.25","time":"1969-12-31T23:59:59.999999Z"}"#)
        );
        assert_eq!(column.get(1), None);

        let visible = make_batch(
            nested
                .with_validity(None)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap()
                .clone(),
        );
        assert_eq!(
            encode_batch(&visible, false).err(),
            Some(TextEncodingError::TimestampRange(0))
        );
    }
}

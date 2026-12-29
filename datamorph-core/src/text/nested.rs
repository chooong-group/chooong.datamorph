//! Schema application and Arrow construction for JSON containers.

use std::borrow::Cow;

use indexmap::IndexMap;
use polars_arrow::{
    array::{Array, FixedSizeListArray, ListArray, StructArray},
    bitmap::BitmapBuilder,
    datatypes::ArrowDataType,
    offset::Offsets,
};

use super::{Column, ColumnType, Value, Values};
use crate::json_record::{self, JsonValue};

const MAX_ARROW_BATCH_VALUES: usize = 1_000_000;

#[derive(Clone, Copy)]
pub struct JsonCellOptions {
    pub max_depth: usize,
    pub max_nodes: usize,
}

impl JsonCellOptions {
    pub(super) fn parse<'a>(&self, data: &'a str, kind: &ColumnType) -> Option<Value<'a>> {
        let value = json_record::decode(data, self.max_depth, self.max_nodes).ok()?;
        FieldPolicy::default().convert(kind, value)
    }
}

#[derive(Clone, Copy)]
pub struct NdjsonOptions {
    pub limits: JsonCellOptions,
    pub missing_fields_error: bool,
    pub ignore_unknown_fields: bool,
}

impl NdjsonOptions {
    pub(super) fn parse<'a>(
        &self,
        data: &'a str,
        columns: &[Column],
        row: &mut Vec<Value<'a>>,
    ) -> Option<()> {
        let JsonValue::Object(mut object) =
            json_record::decode(data, self.limits.max_depth, self.limits.max_nodes).ok()?
        else {
            return None;
        };
        let policy = FieldPolicy {
            missing_error: self.missing_fields_error,
            ignore_unknown: self.ignore_unknown_fields,
        };
        for column in columns {
            row.push(policy.member(&mut object, &column.name, &column.kind)?);
        }
        policy.check_remaining(&object)
    }
}

#[derive(Default)]
pub(super) struct FieldPolicy {
    pub(super) missing_error: bool,
    pub(super) ignore_unknown: bool,
}

impl FieldPolicy {
    pub(super) fn member<'a>(
        &self,
        object: &mut IndexMap<Cow<'a, str>, JsonValue<'a>>,
        name: &str,
        kind: &ColumnType,
    ) -> Option<Value<'a>> {
        match object.swap_remove(name) {
            Some(value) => self.convert(kind, value),
            None => (!self.missing_error).then_some(Value::Null),
        }
    }

    fn check_remaining(&self, object: &IndexMap<Cow<'_, str>, JsonValue<'_>>) -> Option<()> {
        (object.is_empty() || self.ignore_unknown && object.values().all(compatible_numbers))
            .then_some(())
    }

    pub(super) fn convert<'a>(&self, kind: &ColumnType, value: JsonValue<'a>) -> Option<Value<'a>> {
        match (kind, value) {
            (_, JsonValue::Null) => Some(Value::Null),
            (ColumnType::Boolean, JsonValue::Boolean(value)) => Some(Value::Boolean(value)),
            (kind, JsonValue::String(text)) if kind.json_string_value() => kind.parse(text, false),
            (kind, JsonValue::Number(number))
                if !kind.json_string_value() && !matches!(kind, ColumnType::Boolean) =>
            {
                kind.parse(Cow::Borrowed(number.text), false)
            }
            (ColumnType::List(item), JsonValue::Array(values)) => self.sequence(item, values),
            (ColumnType::Array(item, width), JsonValue::Array(values))
                if *width == values.len() =>
            {
                self.sequence(item, values)
            }
            (ColumnType::Struct(fields), JsonValue::Object(mut object)) => {
                let values = fields
                    .iter()
                    .map(|(name, kind)| self.member(&mut object, name, kind))
                    .collect::<Option<_>>()?;
                self.check_remaining(&object)?;
                Some(Value::Nested(values))
            }
            _ => None,
        }
    }

    fn sequence<'a>(&self, item: &ColumnType, values: Vec<JsonValue<'a>>) -> Option<Value<'a>> {
        values
            .into_iter()
            .map(|value| self.convert(item, value))
            .collect::<Option<_>>()
            .map(Value::Nested)
    }
}

// Ignored fields are still decoded by the compatibility path. Retry there
// when a number may exceed CPython's integer or Decimal parser bounds.
pub(super) fn compatible_number(text: &str) -> bool {
    text.len() <= 640
        && text
            .split_once(['e', 'E'])
            .is_none_or(|(_, exponent)| exponent.trim_start_matches(['-', '+']).len() <= 9)
}

pub(super) fn compatible_numbers(value: &JsonValue<'_>) -> bool {
    match value {
        JsonValue::Number(number) => compatible_number(number.text),
        JsonValue::Array(values) => values.iter().all(compatible_numbers),
        JsonValue::Object(fields) => fields.values().all(compatible_numbers),
        _ => true,
    }
}

enum Children {
    List(Box<Values>, Offsets<i64>),
    Array(Box<Values>, usize),
    Struct(Vec<Values>),
}

pub(super) struct NestedValues {
    dtype: ArrowDataType,
    validity: BitmapBuilder,
    children: Children,
}

impl NestedValues {
    pub(super) fn new(kind: &ColumnType) -> Self {
        let children = match kind {
            ColumnType::List(item) => Children::List(Box::new(Values::new(item)), Offsets::new()),
            ColumnType::Array(item, width) => Children::Array(Box::new(Values::new(item)), *width),
            ColumnType::Struct(fields) => {
                Children::Struct(fields.iter().map(|(_, kind)| Values::new(kind)).collect())
            }
            _ => unreachable!("nested column required"),
        };
        Self {
            dtype: kind.dtype(),
            validity: BitmapBuilder::new(),
            children,
        }
    }

    pub(super) fn push(&mut self, value: Value<'_>) {
        self.validity.push(!matches!(value, Value::Null));
        match (&mut self.children, value) {
            (Children::List(item, offsets), Value::Nested(values)) => {
                offsets
                    .try_push(values.len())
                    .expect("bounded Arrow offsets");
                for value in values {
                    item.push(value);
                }
            }
            (Children::List(_, offsets), Value::Null) => offsets.extend_constant(1),
            (Children::Array(item, _), Value::Nested(values)) => {
                for value in values {
                    item.push(value);
                }
            }
            (Children::Array(item, width), Value::Null) => {
                for _ in 0..*width {
                    item.push(Value::Null);
                }
            }
            (Children::Struct(children), Value::Nested(values)) => {
                for (child, value) in children.iter_mut().zip(values) {
                    child.push(value);
                }
            }
            (Children::Struct(children), Value::Null) => {
                for child in children {
                    child.push(Value::Null);
                }
            }
            _ => unreachable!("value and builder are selected by the same column"),
        }
    }

    pub(super) fn finish(self) -> Box<dyn Array> {
        let length = self.validity.len();
        let validity = self.validity.into_opt_validity();
        match self.children {
            Children::List(item, offsets) => Box::new(ListArray::new(
                self.dtype,
                offsets.into(),
                item.finish(),
                validity,
            )),
            Children::Array(item, _) => Box::new(FixedSizeListArray::new(
                self.dtype,
                length,
                item.finish(),
                validity,
            )),
            Children::Struct(children) => Box::new(StructArray::new(
                self.dtype,
                length,
                children.into_iter().map(Values::finish).collect(),
                validity,
            )),
        }
    }
}

/// Bound Arrow slots as well as input bytes. A null fixed-size array still
/// needs its full width of child slots, even if the input token was only "null".
pub(super) struct ValueSlots(Option<usize>);

impl ValueSlots {
    pub(super) fn new(nested: bool) -> Self {
        Self(nested.then_some(MAX_ARROW_BATCH_VALUES))
    }

    pub(super) fn admit(&mut self, columns: &[Column], row: &[Value<'_>]) -> bool {
        let Some(remaining) = &mut self.0 else {
            return true;
        };
        let count = sum_slots(
            columns
                .iter()
                .zip(row)
                .map(|(column, value)| slots(&column.kind, value)),
        );
        if count > *remaining {
            return false;
        }
        *remaining -= count;
        true
    }
}

fn slots(kind: &ColumnType, value: &Value<'_>) -> usize {
    let children = match (kind, value) {
        (ColumnType::Array(item, width), Value::Null) => {
            width.saturating_mul(slots(item, &Value::Null))
        }
        (ColumnType::List(item) | ColumnType::Array(item, _), Value::Nested(values)) => {
            sum_slots(values.iter().map(|value| slots(item, value)))
        }
        (ColumnType::Struct(fields), Value::Nested(values)) => sum_slots(
            fields
                .iter()
                .zip(values)
                .map(|((_, kind), value)| slots(kind, value)),
        ),
        (ColumnType::Struct(fields), Value::Null) => {
            sum_slots(fields.iter().map(|(_, kind)| slots(kind, &Value::Null)))
        }
        _ => 0,
    };
    1usize.saturating_add(children)
}

fn sum_slots(counts: impl Iterator<Item = usize>) -> usize {
    counts.fold(0, usize::saturating_add)
}

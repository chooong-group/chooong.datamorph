//! DataMorph's shared type grammar for text schemas and casts.

use std::collections::HashSet;
use std::fmt;
use std::num::NonZeroU32;
use std::str::FromStr;

use polars_arrow::datatypes::{ArrowDataType, TimeUnit as ArrowTimeUnit};
use serde::de::{Error, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};

use crate::config::is_config_whitespace;

pub const MAX_DECIMAL_PRECISION: u8 = 38;
const MAX_TYPE_DEPTH: usize = 32;

macro_rules! scalar_types {
    ($($name:ident),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum Scalar {
            $($name),+
        }

        impl Scalar {
            pub fn as_str(self) -> &'static str {
                match self {
                    $(Self::$name => stringify!($name)),+
                }
            }

            pub(crate) fn parse(name: &str) -> Option<Self> {
                match name {
                    $(stringify!($name) => Some(Self::$name),)+
                    _ => None,
                }
            }
        }
    };
}

scalar_types!(
    String, Boolean, Int8, Int16, Int32, Int64, Int128, UInt8, UInt16, UInt32, UInt64, UInt128,
    Float32, Float64, Date, Time, Binary, Null,
);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeUnit {
    Milliseconds,
    Microseconds,
    Nanoseconds,
}

impl TimeUnit {
    pub const ALL: [Self; 3] = [Self::Milliseconds, Self::Microseconds, Self::Nanoseconds];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Milliseconds => "ms",
            Self::Microseconds => "us",
            Self::Nanoseconds => "ns",
        }
    }

    pub fn fraction_digits(self) -> u32 {
        match self {
            Self::Milliseconds => 3,
            Self::Microseconds => 6,
            Self::Nanoseconds => 9,
        }
    }

    pub fn ticks_per_second(self) -> i64 {
        10_i64.pow(self.fraction_digits())
    }
}

impl FromStr for TimeUnit {
    type Err = InvalidDtype;

    fn from_str(name: &str) -> Result<Self, InvalidDtype> {
        match name {
            "ms" => Ok(Self::Milliseconds),
            "us" => Ok(Self::Microseconds),
            "ns" => Ok(Self::Nanoseconds),
            _ => Err(InvalidDtype),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Dtype {
    Scalar(Scalar),
    Decimal {
        precision: u8,
        scale: u8,
    },
    Datetime {
        unit: TimeUnit,
        zone: Option<String>,
    },
    Duration(TimeUnit),
    List(Box<Dtype>),
    Array {
        inner: Box<Dtype>,
        width: NonZeroU32,
    },
    Struct(Vec<Field>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Field {
    pub name: String,
    pub dtype: Dtype,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidDtype;

impl fmt::Display for InvalidDtype {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("unsupported dtype expression")
    }
}

impl std::error::Error for InvalidDtype {}

impl FromStr for Dtype {
    type Err = InvalidDtype;

    fn from_str(name: &str) -> Result<Self, InvalidDtype> {
        Self::parse(name, 0)
    }
}

impl Dtype {
    fn parse(name: &str, depth: usize) -> Result<Self, InvalidDtype> {
        if depth > MAX_TYPE_DEPTH || name.contains('\n') {
            return Err(InvalidDtype);
        }
        if let Some(scalar) = Scalar::parse(name) {
            return Ok(Self::Scalar(scalar));
        }
        let (kind, body) = name.split_once('(').ok_or(InvalidDtype)?;
        let body = body
            .strip_suffix(')')
            .filter(|body| !body.is_empty())
            .ok_or(InvalidDtype)?;
        match kind {
            "Decimal" => decimal(body),
            "Datetime" => datetime(body),
            "Duration" => Ok(Self::Duration(body.parse()?)),
            "List" => Ok(Self::List(Box::new(Self::parse(
                body.trim_matches(is_config_whitespace),
                depth + 1,
            )?))),
            "Array" => {
                let (inner, width) = body.rsplit_once(',').ok_or(InvalidDtype)?;
                let width = width.trim_matches(is_config_whitespace);
                if width.starts_with('0') || !ascii_digits(width, 9) {
                    return Err(InvalidDtype);
                }
                Ok(Self::Array {
                    inner: Box::new(Self::parse(
                        inner.trim_matches(is_config_whitespace),
                        depth + 1,
                    )?),
                    width: width.parse().map_err(|_| InvalidDtype)?,
                })
            }
            "Struct" => {
                let fields =
                    serde_json::from_str::<StructFields>(body).map_err(|_| InvalidDtype)?;
                Ok(Self::Struct(
                    fields
                        .0
                        .into_iter()
                        .map(|(name, spec)| {
                            Ok(Field {
                                name,
                                dtype: Self::parse(&spec, depth + 1)?,
                            })
                        })
                        .collect::<Result<_, InvalidDtype>>()?,
                ))
            }
            _ => Err(InvalidDtype),
        }
    }
}

fn ascii_digits(text: &str, max_len: usize) -> bool {
    !text.is_empty() && text.len() <= max_len && text.bytes().all(|byte| byte.is_ascii_digit())
}

fn decimal(body: &str) -> Result<Dtype, InvalidDtype> {
    let (precision, scale) = body.split_once(',').ok_or(InvalidDtype)?;
    let scale = scale.trim_start_matches(is_config_whitespace);
    if !ascii_digits(precision, 2) || !ascii_digits(scale, 2) {
        return Err(InvalidDtype);
    }
    let precision = precision.parse().map_err(|_| InvalidDtype)?;
    let scale = scale.parse().map_err(|_| InvalidDtype)?;
    if !(1..=MAX_DECIMAL_PRECISION).contains(&precision) || scale > precision {
        return Err(InvalidDtype);
    }
    Ok(Dtype::Decimal { precision, scale })
}

fn datetime(body: &str) -> Result<Dtype, InvalidDtype> {
    let (unit, zone) = if let Some((unit, zone)) = body.split_once(',') {
        let zone = zone.trim_matches(is_config_whitespace);
        if zone.is_empty()
            || zone.contains([',', '(', ')'])
            || zone.chars().any(is_config_whitespace)
        {
            return Err(InvalidDtype);
        }
        (unit, Some(zone.to_owned()))
    } else {
        (body, None)
    };
    Ok(Dtype::Datetime {
        unit: unit.parse()?,
        zone,
    })
}

struct StructFields(Vec<(String, String)>);

impl<'de> Deserialize<'de> for StructFields {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct StructVisitor;

        impl<'de> Visitor<'de> for StructVisitor {
            type Value = StructFields;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a nonempty object mapping field names to dtype strings")
            }

            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut fields = Vec::new();
                let mut names = HashSet::new();
                while let Some((name, spec)) = map.next_entry::<String, String>()? {
                    if name.is_empty() || name.contains('\0') || !names.insert(name.clone()) {
                        return Err(M::Error::custom("invalid or duplicate struct field"));
                    }
                    fields.push((name, spec));
                }
                if fields.is_empty() {
                    return Err(M::Error::custom("expected named struct fields"));
                }
                Ok(StructFields(fields))
            }
        }

        deserializer.deserialize_map(StructVisitor)
    }
}

fn arrow_time_unit_name(unit: ArrowTimeUnit) -> &'static str {
    match unit {
        ArrowTimeUnit::Second => "s",
        ArrowTimeUnit::Millisecond => "ms",
        ArrowTimeUnit::Microsecond => "us",
        ArrowTimeUnit::Nanosecond => "ns",
    }
}

pub fn dtype_name(dtype: &ArrowDataType) -> String {
    use ArrowDataType as Dtype;
    match dtype {
        Dtype::Utf8 | Dtype::LargeUtf8 | Dtype::Utf8View => "String".to_owned(),
        Dtype::Binary | Dtype::LargeBinary | Dtype::BinaryView | Dtype::FixedSizeBinary(_) => {
            "Binary".to_owned()
        }
        Dtype::Date32 => "Date".to_owned(),
        Dtype::Time32(_) | Dtype::Time64(_) => "Time".to_owned(),
        Dtype::Timestamp(unit, zone) => {
            let zone = zone
                .as_ref()
                .map_or_else(|| "None".to_owned(), |zone| format!("'{zone}'"));
            format!(
                "Datetime(time_unit='{}', time_zone={zone})",
                arrow_time_unit_name(*unit)
            )
        }
        Dtype::Duration(unit) => format!("Duration(time_unit='{}')", arrow_time_unit_name(*unit)),
        Dtype::Decimal(precision, scale)
        | Dtype::Decimal32(precision, scale)
        | Dtype::Decimal64(precision, scale)
        | Dtype::Decimal256(precision, scale) => {
            format!("Decimal(precision={precision}, scale={scale})")
        }
        Dtype::List(item) | Dtype::LargeList(item) => format!("List({})", dtype_name(item.dtype())),
        Dtype::FixedSizeList(item, count) => {
            let mut element = item.dtype();
            let mut shape = vec![count.to_string()];
            while let Dtype::FixedSizeList(item, count) = element {
                shape.push(count.to_string());
                element = item.dtype();
            }
            let trailing = if shape.len() == 1 { "," } else { "" };
            format!(
                "Array({}, shape=({}{trailing}))",
                dtype_name(element),
                shape.join(", ")
            )
        }
        Dtype::Struct(fields) => {
            let fields = fields
                .iter()
                .map(|field| format!("'{}': {}", field.name, dtype_name(field.dtype())))
                .collect::<Vec<_>>();
            format!("Struct({{{}}})", fields.join(", "))
        }
        other => format!("{other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn struct_types_preserve_order_and_reject_duplicate_members() {
        let input = r#"Struct({"z":"List(Decimal(5, 2))","a":"Datetime(ns,Europe/Berlin)"})"#;
        let Dtype::Struct(fields) = input.parse().unwrap() else {
            panic!("expected Struct");
        };
        assert_eq!(
            fields,
            vec![
                Field {
                    name: "z".into(),
                    dtype: Dtype::List(Box::new(Dtype::Decimal {
                        precision: 5,
                        scale: 2
                    })),
                },
                Field {
                    name: "a".into(),
                    dtype: Dtype::Datetime {
                        unit: TimeUnit::Nanoseconds,
                        zone: Some("Europe/Berlin".into()),
                    },
                },
            ],
        );
        assert_eq!(
            r#"Struct({"z":"Int64","z":"Int8"})"#.parse::<Dtype>(),
            Err(InvalidDtype)
        );
        assert!(
            format!("{}Int64{}", "List(".repeat(32), ")".repeat(32))
                .parse::<Dtype>()
                .is_ok()
        );
        assert_eq!(
            format!("{}Int64{}", "List(".repeat(33), ")".repeat(33)).parse::<Dtype>(),
            Err(InvalidDtype)
        );
    }
}

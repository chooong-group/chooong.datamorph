//! Strict Gregorian date parsing and formatting for Arrow batches.

use std::fmt::{self, Write};

use polars_arrow::array::{
    BooleanArray, MutableBinaryViewArray, MutableBooleanArray, MutablePrimitiveArray,
    PrimitiveArray, Utf8ViewArray,
};
use polars_arrow::datatypes::ArrowDataType;

use crate::date_arithmetic::supported_iso;
use crate::temporal::GregorianParts;

pub const DATE_PARSE_ID: &str = "core.date.parse";
pub const DATE_FORMAT_ID: &str = "core.date.format";
pub const DATE_INVALID: &str = "DATE_INVALID";
pub const DATE_INVALID_MESSAGE: &str = "Expected a Gregorian date matching the configured format";
pub const UNSUPPORTED_DIRECTIVE: &str = "params.format contains an unsupported strftime directive";
pub const REQUIRED_DATE_FIELDS: &str =
    "params.format must contain each required date/time field once";

#[derive(Debug, PartialEq, Eq)]
pub enum DateTextError {
    InvalidFormatLength,
    UnsupportedDirective,
    RequiredFields,
    InvalidDtype,
}

impl fmt::Display for DateTextError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidFormatLength => "params.format must have between 1 and 128 characters",
            Self::UnsupportedDirective => UNSUPPORTED_DIRECTIVE,
            Self::RequiredFields => REQUIRED_DATE_FIELDS,
            Self::InvalidDtype => "date formatting requires a Date column",
        })
    }
}

impl std::error::Error for DateTextError {}

#[derive(Clone, Copy)]
enum Part<'a> {
    Year,
    Month,
    Day,
    Literal(&'a str),
}

fn parts(mut format: &str) -> Result<Vec<Part<'_>>, DateTextError> {
    if format.is_empty() || format.chars().take(129).count() > 128 {
        return Err(DateTextError::InvalidFormatLength);
    }
    let mut parts = Vec::new();
    while let Some(index) = format.find('%') {
        if index != 0 {
            parts.push(Part::Literal(&format[..index]));
        }
        let (directive, rest) = format[index..]
            .split_at_checked(2)
            .ok_or(DateTextError::UnsupportedDirective)?;
        parts.push(match directive {
            "%Y" => Part::Year,
            "%m" => Part::Month,
            "%d" => Part::Day,
            "%%" => Part::Literal("%"),
            _ => return Err(DateTextError::UnsupportedDirective),
        });
        format = rest;
    }
    if !format.is_empty() {
        parts.push(Part::Literal(format));
    }
    Ok(parts)
}

pub struct DateParser<'a>(Vec<Part<'a>>);
pub struct DateFormatter<'a>(Vec<Part<'a>>);

pub struct ParsedDates {
    pub values: PrimitiveArray<i32>,
    pub invalid: BooleanArray,
}

pub struct FormattedDates {
    pub values: Utf8ViewArray,
    pub out_of_range: BooleanArray,
}

impl<'a> DateParser<'a> {
    pub fn new(format: &'a str) -> Result<Self, DateTextError> {
        let parts = parts(format)?;
        let mut fields = [0; 3];
        for part in &parts {
            match part {
                Part::Year => fields[0] += 1,
                Part::Month => fields[1] += 1,
                Part::Day => fields[2] += 1,
                Part::Literal(_) => (),
            }
        }
        if fields != [1; 3] {
            return Err(DateTextError::RequiredFields);
        }
        Ok(Self(parts))
    }

    fn parse(&self, mut text: &str) -> Option<i32> {
        let mut date = GregorianParts {
            year: 0,
            month: 0,
            day: 0,
        };
        for part in &self.0 {
            if let Part::Literal(literal) = part {
                text = text.strip_prefix(literal)?;
                continue;
            }
            let width = if matches!(part, Part::Year) { 4 } else { 2 };
            let (field, rest) = text.split_at_checked(width)?;
            if !field.bytes().all(|byte| byte.is_ascii_digit()) {
                return None;
            }
            match part {
                Part::Year => date.year = field.parse().ok()?,
                Part::Month => date.month = field.parse().ok()?,
                Part::Day => date.day = field.parse().ok()?,
                Part::Literal(_) => unreachable!(),
            }
            text = rest;
        }
        if !text.is_empty() {
            return None;
        }
        i32::try_from(date.days().ok()?).ok()
    }

    pub fn apply(&self, source: &Utf8ViewArray) -> ParsedDates {
        let len = source.len();
        let mut values =
            MutablePrimitiveArray::<i32>::with_capacity_from(len, ArrowDataType::Date32);
        let mut invalid = MutableBooleanArray::with_capacity(len);
        for text in source.iter() {
            let value = text.and_then(|text| self.parse(text));
            values.push(value);
            invalid.push_value(text.is_some() && value.is_none());
        }
        ParsedDates {
            values: values.into(),
            invalid: invalid.into(),
        }
    }
}

impl<'a> DateFormatter<'a> {
    pub fn new(format: &'a str) -> Result<Self, DateTextError> {
        parts(format).map(Self)
    }

    pub fn apply(&self, source: &PrimitiveArray<i32>) -> Result<FormattedDates, DateTextError> {
        if source.dtype() != &ArrowDataType::Date32 {
            return Err(DateTextError::InvalidDtype);
        }
        let mut values = MutableBinaryViewArray::with_capacity(source.len());
        let mut out_of_range = MutableBooleanArray::with_capacity(source.len());
        let mut text = String::new();
        for day in source.iter() {
            let Some(date) = day.and_then(|&day| supported_iso(day)) else {
                values.push_null();
                out_of_range.push_value(day.is_some());
                continue;
            };
            text.clear();
            for part in &self.0 {
                match part {
                    Part::Year => write!(text, "{:04}", date.year().extended_year()),
                    Part::Month => write!(text, "{:02}", date.month().ordinal),
                    Part::Day => write!(text, "{:02}", date.day_of_month().0),
                    Part::Literal(literal) => text.write_str(literal),
                }
                .expect("formatting into a String cannot fail");
            }
            values.push_value(text.as_str());
            out_of_range.push_value(false);
        }
        Ok(FormattedDates {
            values: values.into(),
            out_of_range: out_of_range.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_exact_reordered_fields_and_preserves_nulls() {
        let parser = DateParser::new("%d%%日期%m%Y").unwrap();
        let result = parser.apply(&Utf8ViewArray::from_slice([
            Some("29%日期022024"),
            Some("29%日期022023"),
            Some("1%日期012024"),
            Some("01%日期010000"),
            Some("01%日期012024 "),
            Some("０１%日期012024"),
            None,
        ]));
        assert_eq!(
            result.invalid,
            BooleanArray::from_slice([false, true, true, true, true, true, false])
        );
        assert_eq!(
            result.values,
            PrimitiveArray::from([Some(19_782_i32), None, None, None, None, None, None])
                .to(ArrowDataType::Date32)
        );
        for format in ["%Y/%m", "%Y%m%d%Y"] {
            assert!(matches!(
                DateParser::new(format),
                Err(DateTextError::RequiredFields)
            ));
        }
        assert!(matches!(
            DateParser::new("%Y-%m-%d%"),
            Err(DateTextError::UnsupportedDirective)
        ));
    }

    #[test]
    fn formats_repeated_fields_and_reports_out_of_range_dates() {
        let dates = PrimitiveArray::from([Some(-719_162_i32), Some(19_782), Some(i32::MAX), None])
            .to(ArrowDataType::Date32);
        let result = DateFormatter::new("Jahr %Y (%Y) %m.%d%%")
            .unwrap()
            .apply(&dates)
            .unwrap();
        assert_eq!(
            result.values,
            Utf8ViewArray::from_slice([
                Some("Jahr 0001 (0001) 01.01%"),
                Some("Jahr 2024 (2024) 02.29%"),
                None,
                None,
            ])
        );
        assert_eq!(
            result.out_of_range,
            BooleanArray::from_slice([false, false, true, false])
        );
        assert!(matches!(
            DateFormatter::new("%F"),
            Err(DateTextError::UnsupportedDirective)
        ));
        assert!(matches!(
            DateFormatter::new(&"ä".repeat(129)),
            Err(DateTextError::InvalidFormatLength)
        ));
    }
}

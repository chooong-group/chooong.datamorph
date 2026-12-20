//! Gregorian calendar addition and signed date differences on Arrow batches.

use std::fmt;

use icu_calendar::Date;
use icu_calendar::cal::Iso;
use icu_calendar::types::DateDuration;
use polars_arrow::array::{
    BooleanArray, MutableBooleanArray, MutablePrimitiveArray, PrimitiveArray,
};
use polars_arrow::datatypes::ArrowDataType;

use crate::calendar::UNIX_EPOCH;
use crate::temporal::{FIRST_SECOND, LAST_SECOND, SECONDS_PER_DAY};

pub const DATE_ADD_ID: &str = "core.date.add";
pub const DATE_DIFF_ID: &str = "core.date.diff";
pub const DATE_ADD_MAX_MONTHS: i32 = 120_000;
pub const DATE_ADD_MAX_DAYS: i32 = 3_652_059;
pub const FIRST_DATE_DAY: i64 = FIRST_SECOND / SECONDS_PER_DAY;
pub const LAST_DATE_DAY: i64 = LAST_SECOND / SECONDS_PER_DAY;
pub const DATE_ADD_OUT_OF_RANGE_MESSAGE: &str =
    "Date arithmetic exceeds the supported years 0001 through 9999";

#[derive(Debug, PartialEq, Eq)]
pub enum DateArithmeticError {
    InvalidOffset,
    InvalidDtype,
    LengthMismatch,
}

impl fmt::Display for DateArithmeticError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidOffset => "calendar offset is outside the configured limits",
            Self::InvalidDtype => "calendar arithmetic requires Date inputs",
            Self::LengthMismatch => "date arrays must have the same length",
        })
    }
}

impl std::error::Error for DateArithmeticError {}

pub struct DateOffset {
    months: i32,
    days: i32,
}

pub struct ShiftedDates {
    pub values: PrimitiveArray<i32>,
    pub out_of_range: BooleanArray,
}

impl DateOffset {
    pub fn new(months: i32, days: i32) -> Result<Self, DateArithmeticError> {
        if !(-DATE_ADD_MAX_MONTHS..=DATE_ADD_MAX_MONTHS).contains(&months)
            || !(-DATE_ADD_MAX_DAYS..=DATE_ADD_MAX_DAYS).contains(&days)
        {
            return Err(DateArithmeticError::InvalidOffset);
        }
        Ok(Self { months, days })
    }

    fn shift(&self, day: i32) -> Option<i32> {
        let day = i64::from(day);
        let supported = FIRST_DATE_DAY..=LAST_DATE_DAY;
        if !supported.contains(&day) {
            return None;
        }
        let shifted = if self.months == 0 {
            day
        } else {
            Date::from_rata_die(*UNIX_EPOCH + day, Iso)
                .try_added_with_options(DateDuration::for_months(self.months), Default::default())
                .ok()?
                .to_rata_die()
                - *UNIX_EPOCH
        };
        // A day offset can bring an intermediate date back within range.
        let result = shifted + i64::from(self.days);
        if supported.contains(&result) {
            i32::try_from(result).ok()
        } else {
            None
        }
    }

    /// Apply calendar months before days. Null inputs yield no diagnostic.
    pub fn apply(&self, source: &PrimitiveArray<i32>) -> Result<ShiftedDates, DateArithmeticError> {
        if source.dtype() != &ArrowDataType::Date32 {
            return Err(DateArithmeticError::InvalidDtype);
        }
        let len = source.len();
        let mut values =
            MutablePrimitiveArray::<i32>::with_capacity_from(len, ArrowDataType::Date32);
        let mut out_of_range = MutableBooleanArray::with_capacity(len);
        for day in source.iter() {
            let value = day.and_then(|&day| self.shift(day));
            values.push(value);
            out_of_range.push_value(day.is_some() && value.is_none());
        }
        Ok(ShiftedDates {
            values: values.into(),
            out_of_range: out_of_range.into(),
        })
    }
}

/// Subtract the physical Date32 day counts in Int64, preserving missing operands.
pub fn date_diff(
    start: &PrimitiveArray<i32>,
    end: &PrimitiveArray<i32>,
) -> Result<PrimitiveArray<i64>, DateArithmeticError> {
    if start.dtype() != &ArrowDataType::Date32 || end.dtype() != &ArrowDataType::Date32 {
        return Err(DateArithmeticError::InvalidDtype);
    }
    if start.len() != end.len() {
        return Err(DateArithmeticError::LengthMismatch);
    }
    Ok(PrimitiveArray::from_trusted_len_iter(
        start.iter().zip(end.iter()).map(|(start, end)| {
            start
                .zip(end)
                .map(|(&start, &end)| i64::from(end) - i64::from(start))
        }),
    ))
}

#[cfg(test)]
mod tests {
    use crate::temporal::parse_date;

    use super::*;

    fn dates(input: impl IntoIterator<Item = Option<&'static str>>) -> PrimitiveArray<i32> {
        PrimitiveArray::from_iter(
            input
                .into_iter()
                .map(|value| value.map(|text| i32::try_from(parse_date(text).unwrap()).unwrap())),
        )
        .to(ArrowDataType::Date32)
    }

    #[test]
    fn clamps_short_months_before_days_and_checks_the_final_date() {
        let source = dates([
            Some("2024-01-31"),
            Some("2023-01-31"),
            Some("9999-12-31"),
            None,
        ]);
        let result = DateOffset::new(1, 1).unwrap().apply(&source).unwrap();
        assert_eq!(
            result.values,
            dates([Some("2024-03-01"), Some("2023-03-01"), None, None])
        );
        assert_eq!(
            result.out_of_range,
            BooleanArray::from_slice([false, false, true, false])
        );

        let lower = dates([Some("0001-01-01"), Some("2024-03-31")]);
        let result = DateOffset::new(-1, 31).unwrap().apply(&lower).unwrap();
        assert_eq!(
            result.values,
            dates([Some("0001-01-01"), Some("2024-03-31")])
        );
        let outside = PrimitiveArray::from_slice([i32::try_from(FIRST_DATE_DAY - 1).unwrap()])
            .to(ArrowDataType::Date32);
        let result = DateOffset::new(0, 1).unwrap().apply(&outside).unwrap();
        assert_eq!(result.out_of_range, BooleanArray::from_slice([true]));
        assert!(matches!(
            DateOffset::new(DATE_ADD_MAX_MONTHS + 1, 0),
            Err(DateArithmeticError::InvalidOffset)
        ));
    }

    #[test]
    fn date_difference_widens_before_subtraction_and_preserves_nulls() {
        let start =
            PrimitiveArray::from([Some(i32::MIN), Some(i32::MAX), None]).to(ArrowDataType::Date32);
        let end = PrimitiveArray::from_slice([i32::MAX, i32::MIN, 0]).to(ArrowDataType::Date32);
        assert_eq!(
            date_diff(&start, &end).unwrap(),
            PrimitiveArray::from([Some(4_294_967_295_i64), Some(-4_294_967_295), None]),
        );
        assert_eq!(
            date_diff(&start, &end.clone().to(ArrowDataType::Int32)),
            Err(DateArithmeticError::InvalidDtype)
        );
        assert_eq!(
            date_diff(&start, &dates([None])),
            Err(DateArithmeticError::LengthMismatch)
        );
    }
}

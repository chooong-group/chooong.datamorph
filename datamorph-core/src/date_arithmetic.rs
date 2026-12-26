//! Gregorian calendar operations on Arrow batches.

use std::fmt;

use icu_calendar::Date;
use icu_calendar::cal::Iso;
use icu_calendar::types::DateDuration;
use polars_arrow::array::{
    BooleanArray, MutableBooleanArray, MutablePrimitiveArray, PrimitiveArray, StructArray,
};
use polars_arrow::datatypes::{ArrowDataType, Field};
use serde::Deserialize;

use crate::calendar::UNIX_EPOCH;
use crate::temporal::{FIRST_SECOND, LAST_SECOND, SECONDS_PER_DAY};

pub const DATE_ADD_ID: &str = "core.date.add";
pub const DATE_DIFF_ID: &str = "core.date.diff";
pub const DATE_EXTRACT_ID: &str = "core.date.extract";
pub const FISCAL_PERIOD_ID: &str = "core.date.fiscal_period";
pub const DATE_OUT_OF_RANGE: &str = "DATE_OUT_OF_RANGE";
pub const DATE_OUT_OF_RANGE_MESSAGE: &str = "Date is outside the supported years 0001 through 9999";
pub const FISCAL_OUT_OF_RANGE_MESSAGE: &str =
    "Date or fiscal year is outside years 0001 through 9999";
pub const DATE_ADD_MAX_MONTHS: i32 = 120_000;
pub const DATE_ADD_MAX_DAYS: i32 = 3_652_059;
pub const FIRST_DATE_DAY: i64 = FIRST_SECOND / SECONDS_PER_DAY;
pub const LAST_DATE_DAY: i64 = LAST_SECOND / SECONDS_PER_DAY;
pub const DATE_ADD_OUT_OF_RANGE_MESSAGE: &str =
    "Date arithmetic exceeds the supported years 0001 through 9999";

#[derive(Debug, PartialEq, Eq)]
pub enum DateArithmeticError {
    InvalidOffset,
    InvalidStartMonth,
    InvalidDtype,
    LengthMismatch,
}

impl fmt::Display for DateArithmeticError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidOffset => "calendar offset is outside the configured limits",
            Self::InvalidStartMonth => "fiscal start month must be between 1 and 12",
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

pub(crate) fn supported_iso(day: i32) -> Option<Date<Iso>> {
    let day = i64::from(day);
    (FIRST_DATE_DAY..=LAST_DATE_DAY)
        .contains(&day)
        .then(|| Date::from_rata_die(*UNIX_EPOCH + day, Iso))
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DatePart {
    Year,
    Month,
    Day,
    Quarter,
    IsoYear,
    IsoWeek,
    Weekday,
}

pub struct ExtractedDates {
    pub values: PrimitiveArray<i32>,
    pub out_of_range: BooleanArray,
}

impl DatePart {
    pub fn apply(
        self,
        source: &PrimitiveArray<i32>,
    ) -> Result<ExtractedDates, DateArithmeticError> {
        if source.dtype() != &ArrowDataType::Date32 {
            return Err(DateArithmeticError::InvalidDtype);
        }
        let mut values = MutablePrimitiveArray::<i32>::with_capacity(source.len());
        let mut out_of_range = MutableBooleanArray::with_capacity(source.len());
        for day in source.iter() {
            let value = day
                .and_then(|&day| supported_iso(day))
                .map(|date| match self {
                    Self::Year => date.year().extended_year(),
                    Self::Month => i32::from(date.month().ordinal),
                    Self::Day => i32::from(date.day_of_month().0),
                    Self::Quarter => i32::from((date.month().ordinal - 1) / 3 + 1),
                    Self::IsoYear => date.week_of_year().iso_year,
                    Self::IsoWeek => i32::from(date.week_of_year().week_number),
                    Self::Weekday => date.weekday() as i32,
                });
            values.push(value);
            out_of_range.push_value(day.is_some() && value.is_none());
        }
        Ok(ExtractedDates {
            values: values.into(),
            out_of_range: out_of_range.into(),
        })
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum YearLabel {
    Start,
    End,
}

pub struct FiscalCalendar {
    start_month: i8,
    label_at_end: bool,
}

pub struct FiscalPeriods {
    pub values: StructArray,
    pub out_of_range: BooleanArray,
}

struct FiscalPeriod {
    year: i32,
    period: i8,
}

impl FiscalCalendar {
    pub fn new(start_month: i8, label: YearLabel) -> Result<Self, DateArithmeticError> {
        if !(1..=12).contains(&start_month) {
            return Err(DateArithmeticError::InvalidStartMonth);
        }
        Ok(Self {
            start_month,
            label_at_end: matches!(label, YearLabel::End) && start_month != 1,
        })
    }

    fn period(&self, day: i32) -> Option<FiscalPeriod> {
        let date = supported_iso(day)?;
        let month = date.month().ordinal as i8;
        let year = date.year().extended_year() - i32::from(month < self.start_month)
            + i32::from(self.label_at_end);
        if !(1..=9999).contains(&year) {
            return None;
        }
        let period = (month - self.start_month).rem_euclid(12) + 1;
        Some(FiscalPeriod { year, period })
    }

    pub fn apply(
        &self,
        source: &PrimitiveArray<i32>,
    ) -> Result<FiscalPeriods, DateArithmeticError> {
        if source.dtype() != &ArrowDataType::Date32 {
            return Err(DateArithmeticError::InvalidDtype);
        }
        let len = source.len();
        let mut year = MutablePrimitiveArray::<i32>::with_capacity(len);
        let mut quarter = MutablePrimitiveArray::<i8>::with_capacity(len);
        let mut period = MutablePrimitiveArray::<i8>::with_capacity(len);
        let mut out_of_range = MutableBooleanArray::with_capacity(len);
        for day in source.iter() {
            let value = day.and_then(|&day| self.period(day));
            out_of_range.push_value(day.is_some() && value.is_none());
            year.push(value.as_ref().map(|value| value.year));
            quarter.push(value.as_ref().map(|value| (value.period - 1) / 3 + 1));
            period.push(value.map(|value| value.period));
        }
        let year: PrimitiveArray<i32> = year.into();
        let quarter: PrimitiveArray<i8> = quarter.into();
        let period: PrimitiveArray<i8> = period.into();
        let validity = year.validity().cloned();
        let dtype = ArrowDataType::Struct(vec![
            Field::new("fiscal_year".into(), ArrowDataType::Int32, true),
            Field::new("quarter".into(), ArrowDataType::Int8, true),
            Field::new("period".into(), ArrowDataType::Int8, true),
        ]);
        Ok(FiscalPeriods {
            values: StructArray::new(
                dtype,
                len,
                vec![Box::new(year), Box::new(quarter), Box::new(period)],
                validity,
            ),
            out_of_range: out_of_range.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::temporal::parse_date;
    use polars_arrow::array::Array;

    use super::*;

    #[test]
    fn extracts_iso_week_boundaries_and_distinguishes_invalid_dates_from_nulls() {
        let source = dates([Some("2019-12-30"), Some("2021-01-03"), None]);
        for (part, expected) in [
            (DatePart::Year, [2019, 2021]),
            (DatePart::Month, [12, 1]),
            (DatePart::Day, [30, 3]),
            (DatePart::Quarter, [4, 1]),
            (DatePart::IsoYear, [2020, 2020]),
            (DatePart::IsoWeek, [1, 53]),
            (DatePart::Weekday, [1, 7]),
        ] {
            let result = part.apply(&source).unwrap();
            assert_eq!(
                result.values,
                PrimitiveArray::from([Some(expected[0]), Some(expected[1]), None])
            );
            assert_eq!(result.out_of_range, BooleanArray::from_slice([false; 3]));
        }
        let invalid = PrimitiveArray::from([Some(i32::MIN), None]).to(ArrowDataType::Date32);
        let result = DatePart::Year.apply(&invalid).unwrap();
        assert_eq!(result.values, PrimitiveArray::<i32>::from([None, None]));
        assert_eq!(result.out_of_range, BooleanArray::from_slice([true, false]));
    }

    #[test]
    fn fiscal_period_preserves_struct_schema_and_checks_label_boundaries() {
        let source = dates([
            Some("0001-01-01"),
            Some("2025-06-30"),
            Some("2025-07-01"),
            Some("9999-12-31"),
            None,
        ]);
        let result = FiscalCalendar::new(7, YearLabel::End)
            .unwrap()
            .apply(&source)
            .unwrap();
        let fields = result.values.values();
        for (index, expected) in [
            (
                1,
                PrimitiveArray::from([Some(3_i8), Some(4), Some(1), None, None]),
            ),
            (
                2,
                PrimitiveArray::from([Some(7_i8), Some(12), Some(1), None, None]),
            ),
        ] {
            assert_eq!(fields[index].as_ref(), &expected as &dyn Array);
        }
        let years = PrimitiveArray::from([Some(1_i32), Some(2025), Some(2026), None, None]);
        assert_eq!(fields[0].as_ref(), &years as &dyn Array);
        assert_eq!(result.values.validity(), years.validity());
        assert_eq!(
            result.out_of_range,
            BooleanArray::from_slice([false, false, false, true, false])
        );
        let start = FiscalCalendar::new(7, YearLabel::Start)
            .unwrap()
            .apply(&source)
            .unwrap();
        assert_eq!(
            start.out_of_range,
            BooleanArray::from_slice([true, false, false, false, false])
        );
        let january = FiscalCalendar::new(1, YearLabel::End)
            .unwrap()
            .apply(&source)
            .unwrap();
        assert_eq!(january.out_of_range, BooleanArray::from_slice([false; 5]));
        assert!(matches!(
            FiscalCalendar::new(13, YearLabel::End),
            Err(DateArithmeticError::InvalidStartMonth)
        ));
    }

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

//! Signed workday counts on half-open Date32 intervals.

use std::fmt;

use polars_arrow::array::{
    BooleanArray, MutableBooleanArray, MutablePrimitiveArray, PrimitiveArray,
};
use polars_arrow::datatypes::ArrowDataType;

use crate::date_arithmetic::{DateArithmeticError, FIRST_DATE_DAY, LAST_DATE_DAY};

pub const BUSINESS_DAYS_ID: &str = "core.date.business_days";
pub const INVALID_WEEKEND: &str =
    "weekend requires unique ISO weekdays and at least one working day";
pub const DUPLICATE_HOLIDAYS: &str = "holidays must contain unique dates";
const DAYS_PER_WEEK: i64 = 7;

#[derive(Debug, PartialEq, Eq)]
pub enum BusinessCalendarError {
    InvalidWeekend,
    DuplicateHolidays,
    InvalidHoliday,
}

impl fmt::Display for BusinessCalendarError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidWeekend => INVALID_WEEKEND,
            Self::DuplicateHolidays => DUPLICATE_HOLIDAYS,
            Self::InvalidHoliday => "holiday is outside the supported years 0001 through 9999",
        })
    }
}

impl std::error::Error for BusinessCalendarError {}

pub struct BusinessCalendar {
    working: [bool; DAYS_PER_WEEK as usize],
    working_per_week: i64,
    holidays: Vec<i32>,
}

pub struct BusinessDays {
    pub values: PrimitiveArray<i64>,
    pub invalid_start: BooleanArray,
    pub invalid_end: BooleanArray,
}

impl BusinessCalendar {
    /// Weekend days use ISO numbering. Holidays are Date32 offsets from the Unix epoch.
    pub fn new(weekend: &[u8], mut holidays: Vec<i32>) -> Result<Self, BusinessCalendarError> {
        let mut working = [true; DAYS_PER_WEEK as usize];
        for &day in weekend {
            let slot = day
                .checked_sub(1)
                .and_then(|index| working.get_mut(usize::from(index)));
            let Some(slot) = slot else {
                return Err(BusinessCalendarError::InvalidWeekend);
            };
            if !std::mem::replace(slot, false) {
                return Err(BusinessCalendarError::InvalidWeekend);
            }
        }
        let working_per_week = working.iter().copied().map(i64::from).sum();
        if working_per_week == 0 {
            return Err(BusinessCalendarError::InvalidWeekend);
        }
        holidays.sort_unstable();
        if holidays.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(BusinessCalendarError::DuplicateHolidays);
        }
        if holidays.iter().any(|&day| !supported(day)) {
            return Err(BusinessCalendarError::InvalidHoliday);
        }
        holidays.retain(|&day| working[weekday_index(i64::from(day))]);
        Ok(Self {
            working,
            working_per_week,
            holidays,
        })
    }

    fn count(&self, start: i32, end: i32) -> i64 {
        let lower = start.min(end);
        let upper = start.max(end);
        let len = i64::from(upper) - i64::from(lower);
        let full_weeks = len / DAYS_PER_WEEK;
        let remainder = (0..len % DAYS_PER_WEEK)
            .map(|offset| i64::from(self.working[weekday_index(i64::from(lower) + offset)]))
            .sum::<i64>();
        let first = self.holidays.partition_point(|&day| day < lower);
        let last = self.holidays.partition_point(|&day| day < upper);
        let holidays = i64::try_from(last - first).expect("at most one holiday per supported date");
        let count = full_weeks * self.working_per_week + remainder - holidays;
        if start > end { -count } else { count }
    }

    pub fn apply(
        &self,
        start: &PrimitiveArray<i32>,
        end: &PrimitiveArray<i32>,
    ) -> Result<BusinessDays, DateArithmeticError> {
        if start.dtype() != &ArrowDataType::Date32 || end.dtype() != &ArrowDataType::Date32 {
            return Err(DateArithmeticError::InvalidDtype);
        }
        let len = start.len();
        if end.len() != len {
            return Err(DateArithmeticError::LengthMismatch);
        }
        let mut values = MutablePrimitiveArray::<i64>::with_capacity(len);
        let mut invalid_start = MutableBooleanArray::with_capacity(len);
        let mut invalid_end = MutableBooleanArray::with_capacity(len);
        for (start, end) in start.iter().zip(end.iter()) {
            let (value, bad_start, bad_end) = match start.zip(end) {
                Some((&start, &end)) => {
                    let start_ok = supported(start);
                    let end_ok = supported(end);
                    (
                        (start_ok && end_ok).then(|| self.count(start, end)),
                        !start_ok,
                        !end_ok,
                    )
                }
                None => (None, false, false),
            };
            values.push(value);
            invalid_start.push_value(bad_start);
            invalid_end.push_value(bad_end);
        }
        Ok(BusinessDays {
            values: values.into(),
            invalid_start: invalid_start.into(),
            invalid_end: invalid_end.into(),
        })
    }
}

fn weekday_index(day: i64) -> usize {
    // The Unix epoch was Thursday, index 3 in a Monday-first week.
    (day + 3).rem_euclid(DAYS_PER_WEEK) as usize
}

fn supported(day: i32) -> bool {
    (FIRST_DATE_DAY..=LAST_DATE_DAY).contains(&i64::from(day))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_half_open_intervals_in_both_directions_and_reports_invalid_endpoints() {
        // Dec 29, 1969 was a Monday. The calendar has Fri/Sat weekends,
        // a working-day holiday on Thursday and a weekend holiday on Saturday.
        let calendar = BusinessCalendar::new(&[5, 6], vec![2, 0, 4]).unwrap();
        let starts = PrimitiveArray::from([
            Some(-3_i32),
            Some(4),
            Some(-3),
            Some(0),
            Some(i32::MIN),
            None,
        ])
        .to(ArrowDataType::Date32);
        let ends = PrimitiveArray::from_slice([4_i32, -3, 0, 0, i32::MAX, i32::MAX])
            .to(ArrowDataType::Date32);
        let result = calendar.apply(&starts, &ends).unwrap();
        assert_eq!(
            result.values,
            PrimitiveArray::from([Some(4_i64), Some(-4), Some(3), Some(0), None, None])
        );
        assert_eq!(
            result.invalid_start,
            BooleanArray::from_slice([false, false, false, false, true, false])
        );
        assert_eq!(
            result.invalid_end,
            BooleanArray::from_slice([false, false, false, false, true, false])
        );
    }

    #[test]
    fn validates_weekends_and_holidays_before_counting() {
        for weekend in [&[0][..], &[6, 6], &[1, 2, 3, 4, 5, 6, 7]] {
            assert!(matches!(
                BusinessCalendar::new(weekend, vec![]),
                Err(BusinessCalendarError::InvalidWeekend)
            ));
        }
        assert!(matches!(
            BusinessCalendar::new(&[6, 7], vec![2, 2]),
            Err(BusinessCalendarError::DuplicateHolidays)
        ));
        assert!(matches!(
            BusinessCalendar::new(&[], vec![i32::MIN]),
            Err(BusinessCalendarError::InvalidHoliday)
        ));
        assert_eq!(
            BusinessCalendar::new(&[], vec![]).unwrap().count(-100, 100),
            200
        );
    }
}

//! Native calendar boundaries used by the DataMorph date conversion plugin.

use std::fmt;
use std::num::TryFromIntError;
use std::sync::LazyLock;

use icu_calendar::types::RataDie;
use icu_calendar::{Date, RangeError};
use serde::Deserialize;

use crate::{date_arithmetic::supported_iso, temporal};

pub(crate) const CONVERT_ID: &str = "core.date.convert_calendar";
pub(crate) const INVALID_DATE: (&str, &str) = (
    "DATE_INVALID",
    "Expected a valid source calendar date in YYYY-MM-DD format",
);
pub(crate) const OUTSIDE_RANGE: (&str, &str) = (
    "DATE_OUT_OF_RANGE",
    "Date is outside the verified Gregorian/Persian conversion range",
);
const FIRST_PERSIAN_YEAR: u16 = 1304;
const LAST_PERSIAN_YEAR: u16 = 1498;
const DAYS_BEFORE_MEHR: i32 = 6 * 31;
const DAYS_BEFORE_ESFAND: i32 = DAYS_BEFORE_MEHR + 5 * 30;

#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Calendar {
    Gregorian,
    Persian,
}

pub(crate) enum ConversionError {
    InvalidDate,
    OutsideRange,
}

pub(crate) struct CalendarConverter {
    source: Calendar,
    starts: Vec<i32>,
}

impl CalendarConverter {
    pub(crate) fn new(source: Calendar) -> Result<Self, PersianYearError> {
        let starts = persian_year_starts(FIRST_PERSIAN_YEAR, LAST_PERSIAN_YEAR)?;
        Ok(Self { source, starts })
    }

    pub(crate) fn convert(&self, input: &str) -> Result<String, ConversionError> {
        let parts = temporal::date_components(input).map_err(|_| ConversionError::InvalidDate)?;
        if parts.year == 0 {
            return Err(ConversionError::InvalidDate);
        }
        match self.source {
            Calendar::Gregorian => {
                let days = parts.days().map_err(|_| ConversionError::InvalidDate)?;
                let day = i32::try_from(days).map_err(|_| ConversionError::OutsideRange)?;
                let index = self.starts.partition_point(|&start| start <= day);
                if index == 0 || index == self.starts.len() {
                    return Err(ConversionError::OutsideRange);
                }
                let year = usize::from(FIRST_PERSIAN_YEAR) + index - 1;
                let ordinal = day - self.starts[index - 1];
                let (month, day) = if ordinal < DAYS_BEFORE_MEHR {
                    (1 + ordinal / 31, 1 + ordinal % 31)
                } else {
                    let short_ordinal = ordinal - DAYS_BEFORE_MEHR;
                    (7 + short_ordinal / 30, 1 + short_ordinal % 30)
                };
                Ok(format!("{year:04}-{month:02}-{day:02}"))
            }
            Calendar::Persian => {
                let index = usize::try_from(parts.year - i32::from(FIRST_PERSIAN_YEAR))
                    .ok()
                    .filter(|&index| index < self.starts.len() - 1);
                let month = i32::from(parts.month);
                let day = i32::from(parts.day);
                let limit = match month {
                    1..=6 => 31,
                    7..=11 => 30,
                    12 => index.map_or(30, |i| {
                        self.starts[i + 1] - self.starts[i] - DAYS_BEFORE_ESFAND
                    }),
                    _ => return Err(ConversionError::InvalidDate),
                };
                if !(1..=limit).contains(&day) {
                    return Err(ConversionError::InvalidDate);
                }
                let index = index.ok_or(ConversionError::OutsideRange)?;
                let prior_months = month - 1;
                let offset = prior_months * 30 + prior_months.min(6) + day - 1;
                let date = supported_iso(self.starts[index] + offset)
                    .ok_or(ConversionError::OutsideRange)?;
                let year = date.year().extended_year();
                let month = date.month().ordinal;
                let day = date.day_of_month().0;
                Ok(format!("{year:04}-{month:02}-{day:02}"))
            }
        }
    }
}

pub(crate) static UNIX_EPOCH: LazyLock<RataDie> = LazyLock::new(|| {
    Date::try_new_gregorian(1970, 1, 1)
        .expect("Unix epoch is a valid Gregorian date")
        .to_rata_die()
});

#[derive(Debug)]
pub enum PersianYearError {
    InvalidRange,
    InvalidDate(RangeError),
    DayOverflow(TryFromIntError),
}

impl fmt::Display for PersianYearError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRange => formatter.write_str("invalid Persian year range"),
            Self::InvalidDate(error) => fmt::Display::fmt(error, formatter),
            Self::DayOverflow(error) => fmt::Display::fmt(error, formatter),
        }
    }
}

impl std::error::Error for PersianYearError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidRange => None,
            Self::InvalidDate(error) => Some(error),
            Self::DayOverflow(error) => Some(error),
        }
    }
}

/// Return Persian New Year boundaries as days since 1970-01-01. Include the
/// start of the year after `last_year` so callers can bound the final interval.
pub fn persian_year_starts(first_year: u16, last_year: u16) -> Result<Vec<i32>, PersianYearError> {
    if first_year == 0 || first_year > last_year || last_year > 9_377 {
        return Err(PersianYearError::InvalidRange);
    }
    (i32::from(first_year)..=i32::from(last_year) + 1)
        .map(|year| {
            let day = Date::try_new_persian(year, 1, 1).map_err(PersianYearError::InvalidDate)?;
            i32::try_from(day.to_rata_die() - *UNIX_EPOCH).map_err(PersianYearError::DayOverflow)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persian_year_boundaries_cover_a_leap_year_and_reject_invalid_ranges() {
        // The Iranian calendar reference puts New Year on these Gregorian dates.
        // 1403 started on 2024-03-20 and 1404 started on 2025-03-21.
        assert_eq!(persian_year_starts(1403, 1403).unwrap(), [19_802, 20_168]);
        assert!(matches!(
            persian_year_starts(4, 3),
            Err(PersianYearError::InvalidRange)
        ));
    }
}

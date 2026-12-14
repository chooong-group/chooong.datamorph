//! Native calendar boundaries used by the DataMorph date conversion plugin.

use std::fmt;
use std::num::TryFromIntError;
use std::sync::LazyLock;

use icu_calendar::types::RataDie;
use icu_calendar::{Date, RangeError};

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

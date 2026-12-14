//! Lossless parsing of DataMorph's text time and timestamp formats.

use std::fmt;

use icu_calendar::Date;

use crate::calendar::UNIX_EPOCH;
use crate::dtypes::TimeUnit;

pub const FIRST_SECOND: i64 = -62_135_596_800; // 0001-01-01T00:00:00Z
pub const LAST_SECOND: i64 = 253_402_300_799; // 9999-12-31T23:59:59Z
const SECONDS_PER_DAY: i64 = 86_400;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum OffsetPolicy {
    Required,
    Forbidden,
}

#[derive(Debug, PartialEq, Eq)]
pub enum TemporalError {
    InvalidTime,
    InvalidTimestamp,
    InvalidDateTime,
    OffsetMismatch,
}

impl fmt::Display for TemporalError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidTime => "expected a time in HH:MM:SS with optional nanoseconds",
            Self::InvalidTimestamp => "expected a representable ISO 8601 timestamp",
            Self::InvalidDateTime => "invalid ISO 8601 date or time",
            Self::OffsetMismatch => "timestamp offset must match the declared timezone policy",
        })
    }
}

impl std::error::Error for TemporalError {}

struct Clock {
    hour: u8,
    minute: u8,
    second: u8,
}

impl Clock {
    fn parse(bytes: &[u8]) -> Option<Self> {
        let [h1, h2, b':', m1, m2, b':', s1, s2] = *bytes else {
            return None;
        };
        Some(Self {
            hour: two_digits(h1, h2)?,
            minute: two_digits(m1, m2)?,
            second: two_digits(s1, s2)?,
        })
    }

    fn seconds(self) -> Option<i64> {
        if self.hour > 23 || self.minute > 59 || self.second > 59 {
            return None;
        }
        Some((i64::from(self.hour) * 60 + i64::from(self.minute)) * 60 + i64::from(self.second))
    }
}

fn two_digits(a: u8, b: u8) -> Option<u8> {
    if a.is_ascii_digit() && b.is_ascii_digit() {
        Some((a - b'0') * 10 + b - b'0')
    } else {
        None
    }
}

fn strip_fraction(tail: &[u8]) -> Option<(&[u8], &[u8])> {
    let Some(fraction) = tail.strip_prefix(b".") else {
        return Some((&[], tail));
    };
    let length = fraction
        .iter()
        .take_while(|byte| byte.is_ascii_digit())
        .count();
    (1..=9).contains(&length).then(|| fraction.split_at(length))
}

fn fraction_ticks(fraction: &[u8], unit: TimeUnit) -> Option<i64> {
    let digits = unit.fraction_digits() as usize;
    let (leading, extra) = fraction.split_at(fraction.len().min(digits));
    if extra.iter().any(|byte| *byte != b'0') {
        return None;
    }
    let value = leading
        .iter()
        .fold(0_i64, |value, byte| value * 10 + i64::from(byte - b'0'));
    Some(value * 10_i64.pow((digits - leading.len()) as u32))
}

fn offset_seconds(bytes: &[u8]) -> Option<Option<i64>> {
    match bytes {
        b"" => Some(None),
        b"Z" => Some(Some(0)),
        [sign @ (b'+' | b'-'), h1, h2, b':', m1, m2] => {
            let hour = two_digits(*h1, *h2)?;
            let minute = two_digits(*m1, *m2)?;
            if hour > 23 || minute > 59 {
                return None;
            }
            let seconds = (i64::from(hour) * 60 + i64::from(minute)) * 60;
            Some(Some(if *sign == b'-' { -seconds } else { seconds }))
        }
        _ => None,
    }
}

/// Return nanoseconds since midnight.
pub fn parse_time(value: &str) -> Result<i64, TemporalError> {
    let (clock, tail) = value
        .as_bytes()
        .split_at_checked(8)
        .ok_or(TemporalError::InvalidTime)?;
    let seconds = Clock::parse(clock)
        .and_then(Clock::seconds)
        .ok_or(TemporalError::InvalidTime)?;
    let (fraction, remainder) = strip_fraction(tail).ok_or(TemporalError::InvalidTime)?;
    if !remainder.is_empty() {
        return Err(TemporalError::InvalidTime);
    }
    let unit = TimeUnit::Nanoseconds;
    let fraction = fraction_ticks(fraction, unit).ok_or(TemporalError::InvalidTime)?;
    Ok(seconds * unit.ticks_per_second() + fraction)
}

/// Return epoch ticks at the requested precision, applying an explicit offset when required.
pub fn parse_timestamp(
    value: &str,
    unit: TimeUnit,
    policy: OffsetPolicy,
) -> Result<i64, TemporalError> {
    let (prefix, tail) = value
        .as_bytes()
        .split_at_checked(19)
        .ok_or(TemporalError::InvalidTimestamp)?;
    let [
        y1,
        y2,
        y3,
        y4,
        b'-',
        m1,
        m2,
        b'-',
        d1,
        d2,
        b'T',
        ref clock @ ..,
    ] = *prefix
    else {
        return Err(TemporalError::InvalidTimestamp);
    };
    let century = two_digits(y1, y2).ok_or(TemporalError::InvalidTimestamp)?;
    let year = i32::from(century) * 100
        + i32::from(two_digits(y3, y4).ok_or(TemporalError::InvalidTimestamp)?);
    let month = two_digits(m1, m2).ok_or(TemporalError::InvalidTimestamp)?;
    let day = two_digits(d1, d2).ok_or(TemporalError::InvalidTimestamp)?;
    let clock = Clock::parse(clock).ok_or(TemporalError::InvalidTimestamp)?;
    let (fraction, offset_text) = strip_fraction(tail).ok_or(TemporalError::InvalidTimestamp)?;
    let offset = offset_seconds(offset_text).ok_or(TemporalError::InvalidTimestamp)?;
    if offset.is_some() != (policy == OffsetPolicy::Required) {
        return Err(TemporalError::OffsetMismatch);
    }
    if offset_text == b"-00:00" {
        return Err(TemporalError::InvalidTimestamp);
    }
    let fraction = fraction_ticks(fraction, unit).ok_or(TemporalError::InvalidTimestamp)?;
    if year == 0 {
        return Err(TemporalError::InvalidDateTime);
    }
    let date =
        Date::try_new_gregorian(year, month, day).map_err(|_| TemporalError::InvalidDateTime)?;
    let seconds = (date.to_rata_die() - *UNIX_EPOCH) * SECONDS_PER_DAY
        + clock.seconds().ok_or(TemporalError::InvalidDateTime)?
        - offset.unwrap_or_default();
    if !(FIRST_SECOND..=LAST_SECOND).contains(&seconds) {
        return Err(TemporalError::InvalidTimestamp);
    }
    let ticks = i128::from(seconds) * i128::from(unit.ticks_per_second()) + i128::from(fraction);
    i64::try_from(ticks).map_err(|_| TemporalError::InvalidTimestamp)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_preserves_i64_bounds_and_applies_offsets_before_precision_checks() {
        let unit = TimeUnit::Nanoseconds;
        let policy = OffsetPolicy::Required;
        assert_eq!(
            parse_timestamp("1677-09-21T00:12:43.145224192Z", unit, policy),
            Ok(i64::MIN)
        );
        assert_eq!(
            parse_timestamp("2262-04-11T23:47:16.854775807Z", unit, policy),
            Ok(i64::MAX)
        );
        assert_eq!(
            parse_timestamp("1969-12-31T23:59:59.999999999Z", unit, policy),
            Ok(-1)
        );
        assert_eq!(
            parse_timestamp(
                "1970-01-01T01:00:00.001000000+01:00",
                TimeUnit::Milliseconds,
                policy
            ),
            Ok(1)
        );
        assert_eq!(
            parse_timestamp(
                "1970-01-01T00:00:00.000001Z",
                TimeUnit::Milliseconds,
                policy
            ),
            Err(TemporalError::InvalidTimestamp)
        );
        assert_eq!(
            parse_timestamp("1970-01-01T00:00:00", unit, policy),
            Err(TemporalError::OffsetMismatch)
        );
        assert_eq!(parse_time("23:59:59.999999999"), Ok(86_399_999_999_999));
        assert_eq!(parse_time("12:60:00"), Err(TemporalError::InvalidTime));
    }
}

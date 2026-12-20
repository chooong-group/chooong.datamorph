//! Strict configurable datetime text and IANA time-zone localization.

use chrono::{DateTime, LocalResult, TimeZone};
use chrono_tz::Tz;
use polars_arrow::datatypes::{ArrowDataType, TimeUnit};
use regex::Regex;
use serde::Deserialize;

use crate::{dtypes, temporal};

pub(crate) const PARSE_ID: &str = "core.datetime.parse";
pub(crate) const LOCALIZE_ID: &str = "core.timezone.localize";
pub(crate) const CONVERT_ID: &str = "core.timezone.convert";
pub(crate) const INVALID: (&str, &str) = (
    "DATETIME_INVALID",
    "Expected a datetime matching the configured format",
);
pub(crate) const LOCAL_INVALID: (&str, &str) = (
    "LOCAL_TIME_INVALID",
    "Local time is ambiguous or nonexistent under the configured policy",
);
pub(crate) const OUTSIDE_RANGE: (&str, &str) = (
    "DATETIME_OUT_OF_RANGE",
    "Localized instant is outside the supported datetime range",
);

pub(crate) struct DatetimeParser {
    pattern: Regex,
    with_offset: bool,
}

impl DatetimeParser {
    pub(crate) fn new(mut format: &str) -> Result<Self, &'static str> {
        if format.is_empty() || format.chars().take(129).count() > 128 {
            return Err("expected a nonempty datetime format of at most 128 characters");
        }
        let mut pattern = String::from(r"\A");
        let mut seen = [false; 8];
        let mut previous = None;
        const DIRECTIVES: [(&str, &str); 10] = [
            ("%Y", "(?<year>[0-9]{4})"),
            ("%m", "(?<month>[0-9]{2})"),
            ("%d", "(?<day>[0-9]{2})"),
            ("%H", "(?<hour>[0-9]{2})"),
            ("%M", "(?<minute>[0-9]{2})"),
            ("%S", "(?<second>[0-5][0-9])"),
            ("%.3f", r"(?<fraction>\.[0-9]{3})"),
            ("%.6f", r"(?<fraction>\.[0-9]{6})"),
            ("%:z", "(?<offset>Z|[+-][0-9]{2}:[0-9]{2})"),
            ("%%", "%"),
        ];
        while let Some(index) = format.find('%') {
            if index != 0 {
                pattern.push_str(&regex::escape(&format[..index]));
                previous = None;
            }
            format = &format[index..];
            let Some((index, &(token, capture))) = DIRECTIVES
                .iter()
                .enumerate()
                .find(|(_, (token, _))| format.starts_with(token))
            else {
                return Err("params.format contains an unsupported directive");
            };
            format = &format[token.len()..];
            match index {
                6 | 7 if previous != Some(5) || seen[6] => {
                    return Err("params.format requires fractional seconds immediately after %S");
                }
                8 if !format.is_empty() => {
                    return Err("params.format requires the UTC offset at the end");
                }
                _ => {}
            }
            if index != 9 {
                let slot = if index == 7 {
                    6
                } else if index == 8 {
                    7
                } else {
                    index
                };
                if std::mem::replace(&mut seen[slot], true) {
                    return Err("params.format must contain each required field exactly once");
                }
            }
            pattern.push_str(capture);
            previous = Some(index);
        }
        if !seen[..6].iter().all(|seen| *seen) {
            return Err("params.format must contain each required field exactly once");
        }
        pattern.push_str(&regex::escape(format));
        pattern.push_str(r"\z");
        let pattern = Regex::new(&pattern).map_err(|_| "invalid datetime format")?;
        Ok(Self {
            pattern,
            with_offset: seen[7],
        })
    }

    pub(crate) fn dtype(&self) -> ArrowDataType {
        ArrowDataType::Timestamp(
            TimeUnit::Microsecond,
            self.with_offset.then(|| "UTC".into()),
        )
    }

    pub(crate) fn parse(&self, value: &str) -> Option<i64> {
        let parts = self.pattern.captures(value)?;
        let fraction = parts.name("fraction").map_or("", |part| part.as_str());
        let offset = parts.name("offset").map_or("", |part| part.as_str());
        let canonical = format!(
            "{}-{}-{}T{}:{}:{}{fraction}{offset}",
            &parts["year"],
            &parts["month"],
            &parts["day"],
            &parts["hour"],
            &parts["minute"],
            &parts["second"],
        );
        let policy = if self.with_offset {
            temporal::OffsetPolicy::Required
        } else {
            temporal::OffsetPolicy::Forbidden
        };
        temporal::parse_timestamp(&canonical, dtypes::TimeUnit::Microseconds, policy).ok()
    }
}

pub(crate) fn zone(value: &str) -> Result<Tz, &'static str> {
    let error = "params.timezone is not a known IANA time zone";
    let mut bytes = value.bytes();
    if !bytes.next().is_some_and(|byte| byte.is_ascii_alphabetic())
        || !bytes
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'+' | b'/' | b'-'))
    {
        return Err(error);
    }
    let value = if value == "utc" { "UTC" } else { value };
    value.parse().map_err(|_| error)
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Ambiguous {
    Error,
    Null,
    Earliest,
    Latest,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Nonexistent {
    Error,
    Null,
}

pub(crate) enum Localized {
    Value(i64),
    Invalid,
    OutsideRange,
    Null,
}

pub(crate) fn localize(
    ticks: i64,
    unit: TimeUnit,
    zone: Tz,
    ambiguous: Ambiguous,
    nonexistent: Nonexistent,
) -> Localized {
    let rate = match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    };
    let seconds = ticks.div_euclid(rate);
    if !(temporal::FIRST_SECOND..=temporal::LAST_SECOND).contains(&seconds) {
        return Localized::OutsideRange;
    }
    let fraction = ticks.rem_euclid(rate);
    let nanoseconds =
        u32::try_from(fraction * (1_000_000_000 / rate)).expect("a subsecond fraction fits in u32");
    let local = DateTime::from_timestamp(seconds, nanoseconds)
        .expect("a supported Gregorian second is representable")
        .naive_utc();
    let instant = match zone.from_local_datetime(&local) {
        LocalResult::Single(value) => value,
        LocalResult::Ambiguous(first, last) => match ambiguous {
            Ambiguous::Error => return Localized::Invalid,
            Ambiguous::Null => return Localized::Null,
            Ambiguous::Earliest => first.min(last),
            Ambiguous::Latest => first.max(last),
        },
        LocalResult::None => match nonexistent {
            Nonexistent::Error => return Localized::Invalid,
            Nonexistent::Null => return Localized::Null,
        },
    };
    let seconds = instant.timestamp();
    if !(temporal::FIRST_SECOND..=temporal::LAST_SECOND).contains(&seconds) {
        return Localized::OutsideRange;
    }
    let shifted = i128::from(seconds) * i128::from(rate) + i128::from(fraction);
    i64::try_from(shifted).map_or(Localized::OutsideRange, Localized::Value)
}

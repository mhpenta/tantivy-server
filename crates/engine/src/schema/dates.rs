//! Date and duration parsing shared by document ingestion and query bounds.

use std::time::Duration;

use chrono::{DateTime as ChronoDateTime, NaiveDate, NaiveDateTime, TimeZone, Utc};
use serde_json::Value;
use tantivy::DateTime;

use crate::error::{AppError, Result};
use crate::source_extract::JsonLeaf;

/// Safely convert epoch milliseconds into a Tantivy `DateTime` without i64 nanosecond wraparound.
/// Dates outside the representable range (1677-09-21..2262-04-11), including the zero
/// timestamp sent by some clients (`0001-01-01T00:00:00Z`), saturate at the nearest limit.
pub(crate) fn datetime_from_millis_clamped(ms: i64) -> DateTime {
    const MIN_MS: i64 = i64::MIN / 1_000_000;
    const MAX_MS: i64 = i64::MAX / 1_000_000;
    if ms <= MIN_MS {
        DateTime::MIN
    } else if ms >= MAX_MS {
        DateTime::MAX
    } else {
        DateTime::from_timestamp_millis(ms)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DayBoundary {
    Start,
    End,
}

impl DayBoundary {
    fn at(self, date: NaiveDate) -> Option<DateTime> {
        let dt = match self {
            Self::Start => date.and_hms_opt(0, 0, 0)?,
            Self::End => date.and_hms_milli_opt(23, 59, 59, 999)?,
        };
        Some(datetime_from_millis_clamped(
            dt.and_utc().timestamp_millis(),
        ))
    }
}

/// A bare date at the end of an inclusive range covers the entire UTC day.
pub(crate) fn parse_date_at(val: &Value, boundary: DayBoundary) -> Option<DateTime> {
    parse_date_leaf(JsonLeaf::from_value(val)?, boundary).map(DateValue::resolve)
}

/// Resolving `now` is valid at ingestion or when parsing a query bound.
/// A stored source containing it cannot reconstruct the indexed instant.
pub(crate) enum DateValue {
    Fixed(DateTime),
    Now,
}

impl DateValue {
    pub(super) fn resolve(self) -> DateTime {
        match self {
            Self::Fixed(dt) => dt,
            Self::Now => datetime_from_millis_clamped(Utc::now().timestamp_millis()),
        }
    }
}

pub(crate) fn parse_date_leaf(leaf: JsonLeaf<'_>, boundary: DayBoundary) -> Option<DateValue> {
    let ms = match leaf {
        JsonLeaf::I64(ms) => ms,
        JsonLeaf::U64(ms) => ms.min(i64::MAX as u64) as i64,
        JsonLeaf::F64(ms) if ms.is_finite() => ms as i64,
        JsonLeaf::Str(s) => {
            let s = s.trim();
            if s.eq_ignore_ascii_case("now") {
                return Some(DateValue::Now);
            }
            return parse_fixed_date(s, boundary).map(DateValue::Fixed);
        }
        _ => return None,
    };
    Some(DateValue::Fixed(datetime_from_millis_clamped(ms)))
}

#[inline]
fn parse_2_digits(bytes: &[u8], off: usize) -> Option<u32> {
    let a = bytes[off].wrapping_sub(b'0');
    let b = bytes[off + 1].wrapping_sub(b'0');
    if a <= 9 && b <= 9 {
        Some((a as u32) * 10 + (b as u32))
    } else {
        None
    }
}

#[inline]
fn parse_4_digits(bytes: &[u8], off: usize) -> Option<i32> {
    let hi = parse_2_digits(bytes, off)?;
    let lo = parse_2_digits(bytes, off + 2)?;
    Some((hi * 100 + lo) as i32)
}

/// Fast ASCII parser for `YYYY-MM-DD[T|t]HH:MM:SS(.frac)?(Z|z|[+-]HH:MM)`.
/// Returns `None` on any unusual input so the caller falls back to `chrono`.
fn parse_rfc3339_fast(s: &str) -> Option<DateTime> {
    let b = s.as_bytes();
    if b.len() < 20
        || b[4] != b'-'
        || b[7] != b'-'
        || !matches!(b[10], b'T' | b't')
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let year = parse_4_digits(b, 0)?;
    let month = parse_2_digits(b, 5)?;
    let day = parse_2_digits(b, 8)?;
    let hour = parse_2_digits(b, 11)?;
    let min = parse_2_digits(b, 14)?;
    let sec = parse_2_digits(b, 17)?;
    // Reject leap seconds here so chrono handles them consistently.
    if sec >= 60 {
        return None;
    }

    let mut pos = 19;
    let mut millis = 0u32;
    if pos < b.len() && b[pos] == b'.' {
        pos += 1;
        let frac_start = pos;
        let mut scale = 100u32;
        while pos < b.len() && b[pos].is_ascii_digit() {
            if scale > 0 {
                millis += ((b[pos] - b'0') as u32) * scale;
                scale /= 10;
            }
            pos += 1;
        }
        if pos == frac_start {
            return None;
        }
    }

    let offset_ms: i64 = match *b.get(pos)? {
        b'Z' | b'z' if pos + 1 == b.len() => 0,
        sign @ (b'+' | b'-') if pos + 6 == b.len() && b[pos + 3] == b':' => {
            let oh = parse_2_digits(b, pos + 1)? as i64;
            let om = parse_2_digits(b, pos + 4)? as i64;
            if oh > 23 || om > 59 {
                return None;
            }
            let total = (oh * 3600 + om * 60) * 1000;
            if sign == b'+' {
                total
            } else {
                -total
            }
        }
        _ => return None,
    };

    let date = NaiveDate::from_ymd_opt(year, month, day)?;
    let dt = date.and_hms_milli_opt(hour, min, sec, millis)?;
    let ms = dt.and_utc().timestamp_millis().checked_sub(offset_ms)?;
    Some(datetime_from_millis_clamped(ms))
}

fn parse_fixed_date(s: &str, boundary: DayBoundary) -> Option<DateTime> {
    let b = s.as_bytes();
    // Fast path for bare ISO date `YYYY-MM-DD` (avoids 6 failing chrono format parses).
    if b.len() == 10 && b[4] == b'-' && b[7] == b'-' {
        if let (Some(y), Some(m), Some(d)) = (
            parse_4_digits(b, 0),
            parse_2_digits(b, 5),
            parse_2_digits(b, 8),
        ) {
            return NaiveDate::from_ymd_opt(y, m, d).and_then(|date| boundary.at(date));
        }
    }
    // Fast path for standard RFC 3339 timestamps (`YYYY-MM-DDTHH:MM:SS(.frac)?(Z|±HH:MM)`).
    if let Some(dt) = parse_rfc3339_fast(s) {
        return Some(dt);
    }
    if let Ok(dt) = ChronoDateTime::parse_from_rfc3339(s) {
        return Some(datetime_from_millis_clamped(dt.timestamp_millis()));
    }
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y/%m/%d %H:%M:%S",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(s, fmt) {
            let utc = Utc.from_utc_datetime(&ndt);
            return Some(datetime_from_millis_clamped(utc.timestamp_millis()));
        }
    }
    for fmt in ["%Y-%m-%d", "%Y/%m/%d"] {
        if let Ok(d) = NaiveDate::parse_from_str(s, fmt) {
            return boundary.at(d);
        }
    }
    // YYYY-MM
    if s.len() == 7 && s.as_bytes()[4] == b'-' {
        if let (Ok(y), Ok(m)) = (s[0..4].parse::<i32>(), s[5..7].parse::<u32>()) {
            let first = NaiveDate::from_ymd_opt(y, m, 1)?;
            let date = match boundary {
                DayBoundary::Start => first,
                DayBoundary::End => first
                    .checked_add_months(chrono::Months::new(1))?
                    .pred_opt()?,
            };
            return boundary.at(date);
        }
    }
    // YYYY (4-digit year)
    if s.len() == 4 && s.bytes().all(|b| b.is_ascii_digit()) {
        let year = s.parse().ok()?;
        let date = match boundary {
            DayBoundary::Start => NaiveDate::from_ymd_opt(year, 1, 1)?,
            DayBoundary::End => NaiveDate::from_ymd_opt(year, 12, 31)?,
        };
        return boundary.at(date);
    }
    if let Ok(ms) = s.parse::<i64>() {
        return Some(datetime_from_millis_clamped(ms));
    }
    None
}

/// Parse an Elasticsearch duration string (e.g. `5s`, `30m`, `7d`, `2w`, `100ms`, `500micros`, `1000nanos`)
/// or numeric milliseconds into a `std::time::Duration`.
///
/// # Errors
///
/// Rejects empty, malformed or overflowing durations and unsupported units.
pub fn parse_es_duration(raw: &str) -> Result<Duration> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(AppError::Invalid("duration must not be empty".into()));
    }
    if let Ok(ms) = s.parse::<u64>() {
        return Ok(Duration::from_millis(ms));
    }
    let invalid = || AppError::Invalid(format!("invalid duration '{raw}'"));
    let split_idx = s
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .ok_or_else(invalid)?;
    let (number, suffix) = s.split_at(split_idx);
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    if (whole.is_empty() && fraction.is_empty()) || fraction.contains('.') {
        return Err(invalid());
    }
    let unit: u128 = match suffix.trim() {
        "nanos" | "ns" => 1,
        "micros" | "us" => 1_000,
        "ms" => 1_000_000,
        "s" => 1_000_000_000,
        "m" => 60 * 1_000_000_000,
        "h" => 3_600 * 1_000_000_000,
        "d" => 86_400 * 1_000_000_000,
        "w" => 604_800 * 1_000_000_000,
        unit => {
            return Err(AppError::Invalid(format!(
                "unsupported duration unit '{unit}' in '{raw}'"
            )))
        }
    };
    let whole = if whole.is_empty() {
        0
    } else {
        whole.parse::<u128>().map_err(|_| invalid())?
    };
    // Keep one extra decimal place to round fractional nanoseconds half up.
    let tenths = fraction.bytes().rev().fold(0u128, |carry, digit| {
        u128::from(digit - b'0') * unit + carry / 10
    });
    let nanos = whole
        .checked_mul(unit)
        .and_then(|n| n.checked_add((tenths + 5) / 10))
        .ok_or_else(invalid)?;
    let seconds = u64::try_from(nanos / 1_000_000_000).map_err(|_| invalid())?;
    Ok(Duration::new(seconds, (nanos % 1_000_000_000) as u32))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn durations_preserve_large_units_and_round_fractional_nanoseconds() -> Result<()> {
        for ms in [20_000_000_000_000u64, u64::MAX] {
            assert_eq!(
                parse_es_duration(&format!("{ms}ms"))?,
                parse_es_duration(&ms.to_string())?
            );
        }
        assert_eq!(
            parse_es_duration("18446744073709551615.999999999s")?,
            Duration::MAX
        );
        assert_eq!(parse_es_duration("1.5m")?, Duration::from_secs(90));
        assert_eq!(parse_es_duration(".5ns")?, Duration::from_nanos(1));
        assert_eq!(
            parse_es_duration("0.49999999999999999999ns")?,
            Duration::ZERO
        );
        assert_eq!(parse_es_duration("0.9999999995s")?, Duration::from_secs(1));
        for raw in [
            "18446744073709551616s",
            "18446744073709551615.9999999995s",
            "1.2.3ms",
            ".ns",
            "-1s",
        ] {
            assert!(parse_es_duration(raw).is_err(), "{raw}");
        }
        Ok(())
    }

    #[test]
    fn partial_dates_include_the_complete_utc_period() {
        for (partial, first, last) in [
            ("2024", "2024-01-01", "2024-12-31"),
            ("2024-02", "2024-02-01", "2024-02-29"),
            ("2024-12", "2024-12-01", "2024-12-31"),
            ("2024-02-29", "2024-02-29", "2024-02-29"),
        ] {
            let start = parse_date_at(
                &Value::String(format!("{first}T00:00:00Z")),
                DayBoundary::Start,
            )
            .unwrap();
            let end = parse_date_at(
                &Value::String(format!("{last}T23:59:59.999Z")),
                DayBoundary::Start,
            )
            .unwrap();
            assert_eq!(
                parse_date_at(&json!(partial), DayBoundary::Start),
                Some(start)
            );
            assert_eq!(parse_date_at(&json!(partial), DayBoundary::End), Some(end));
        }
    }

    #[test]
    fn fast_rfc3339_date_parser_matches_chrono() {
        for raw in [
            "2026-11-14T12:37:33.759825-07:00",
            "2026-02-03T17:00:00-07:00",
            "2026-02-04T00:00:00Z",
            "2020-02-29T23:59:59.999Z",
            "1969-12-31T23:59:59.500Z",
            "2020-10-22T05:06:07.1+05:30",
        ] {
            let expected = datetime_from_millis_clamped(
                ChronoDateTime::parse_from_rfc3339(raw)
                    .unwrap()
                    .timestamp_millis(),
            );
            assert_eq!(parse_rfc3339_fast(raw), Some(expected), "mismatch on {raw}");
        }
    }
}

//! Date math is evaluated at query compilation, never while indexing a source.
//! All bounds, filters, and shard plans for one request share the same instant.
use chrono::{Duration, Months};
use serde_json::Value;
use tantivy::DateTime;

use super::agg::dates::CalendarInterval;
use super::schema::{datetime_from_millis_clamped, parse_date_at, DayBoundary};
use super::tz::TimeZone;

pub(super) fn is_math(v: &Value) -> bool {
    v.as_str().is_some_and(|s| {
        let s = s.trim();
        s.starts_with("now") || s.eq_ignore_ascii_case("now") || s.contains("||")
    })
}

pub(super) fn query_date(v: &Value, edge: DayBoundary, now_ms: i64) -> Option<DateTime> {
    if !is_math(v) {
        return parse_date_at(v, edge);
    }
    evaluate(v.as_str()?.trim(), edge, now_ms, &TimeZone::utc()).map(datetime_from_millis_clamped)
}

pub(super) fn aggregation_date(v: &Value, tz: &TimeZone, now_ms: i64) -> Option<i64> {
    if !is_math(v) {
        return tz.parse_agg_date(v);
    }
    evaluate(v.as_str()?.trim(), DayBoundary::Start, now_ms, tz)
}

fn evaluate(input: &str, edge: DayBoundary, now_ms: i64, tz: &TimeZone) -> Option<i64> {
    let (mut ms, expr) = if input.eq_ignore_ascii_case("now") {
        return Some(now_ms);
    } else if let Some(expr) = input.strip_prefix("now") {
        (now_ms, expr)
    } else {
        let (anchor, expr) = input.split_once("||")?;
        if anchor.is_empty() || anchor.trim().eq_ignore_ascii_case("now") {
            return None;
        }
        let value = Value::String(anchor.to_owned());
        let ms = if tz.is_utc() {
            // An explicit anchor is an instant. Only a rounding operation
            // depends on whether this is the upper or lower edge.
            parse_date_at(&value, DayBoundary::Start)?.into_timestamp_millis()
        } else {
            tz.parse_agg_date(&value)?
        };
        (ms, expr)
    };
    if expr.len() > 256 || !expr.is_ascii() {
        return None;
    }
    let mut chars = expr.bytes().peekable();
    while let Some(op) = chars.next() {
        if !matches!(op, b'+' | b'-' | b'/') {
            return None;
        }
        let mut count = 0u32;
        let explicit = chars.peek().is_some_and(u8::is_ascii_digit);
        while let Some(digit) = chars.next_if(u8::is_ascii_digit) {
            count = count
                .checked_mul(10)?
                .checked_add(u32::from(digit - b'0'))?;
        }
        if !explicit {
            count = 1;
        }
        let unit = match chars.next()? {
            b'y' => CalendarInterval::Year,
            b'M' => CalendarInterval::Month,
            b'w' => CalendarInterval::Week,
            b'd' => CalendarInterval::Day,
            b'h' | b'H' => CalendarInterval::Hour,
            b'm' => CalendarInterval::Minute,
            b's' => CalendarInterval::Second,
            _ => return None,
        };
        ms = if op == b'/' {
            if count != 1 {
                return None;
            }
            let start = unit.bucket_start_ms(ms, tz)?;
            match edge {
                DayBoundary::Start => start,
                DayBoundary::End => unit.next_bucket_ms(start, tz)?.checked_sub(1)?,
            }
        } else {
            shift(ms, unit, count, op == b'-', tz)?
        };
        // Reject overflowing math instead of silently wrapping a timestamp.
        ms.checked_mul(1_000_000)?;
    }
    Some(ms)
}

// Calendar arithmetic keeps local time across DST and clamps the day to the
// destination month. Smaller units are elapsed time on the UTC timeline.
fn shift(
    ms: i64,
    unit: CalendarInterval,
    count: u32,
    subtract: bool,
    tz: &TimeZone,
) -> Option<i64> {
    use CalendarInterval::*;
    let signed = if subtract {
        -i64::from(count)
    } else {
        i64::from(count)
    };
    let dt = tz.from_utc_millis(ms)?;
    let local = dt.naive_local();
    let shifted = match unit {
        Year | Month => {
            let n = Months::new(if unit == Year {
                count.checked_mul(12)?
            } else {
                count
            });
            if subtract {
                local.checked_sub_months(n)?
            } else {
                local.checked_add_months(n)?
            }
        }
        Week | Day => local.checked_add_signed(Duration::try_days(
            signed * if unit == Week { 7 } else { 1 },
        )?)?,
        Hour => return ms.checked_add(signed * 3_600_000),
        Minute => return ms.checked_add(signed * 60_000),
        Second => return ms.checked_add(signed * 1_000),
        Quarter => return None,
    };
    Some(tz.local_ms_preferring_offset(shifted, *dt.offset()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use DayBoundary::{End, Start};
    #[test]
    fn anchored_arithmetic_and_rounding() {
        let now = parse_date_at(&json!("2024-03-31T15:01:02.333Z"), Start)
            .unwrap()
            .into_timestamp_millis();
        for (input, edge, want) in [
            ("now-1M", Start, "2024-02-29T15:01:02.333Z"),
            ("now-1M/M", End, "2024-02-29T23:59:59.999Z"),
            ("now-12M/M", Start, "2023-03-01"),
            ("2024-02-29||+1y", Start, "2025-02-28"),
            ("2024-02-29||+1y", End, "2025-02-28"),
            ("2024-02-29||+1y/d", End, "2025-02-28T23:59:59.999Z"),
            ("now/w", Start, "2024-03-25"),
            ("now/d-1s", Start, "2024-03-30T23:59:59Z"),
            ("now/y", End, "2024-12-31T23:59:59.999Z"),
            ("2024-01-01T01:00:00+02:00||/d", Start, "2023-12-31"),
        ] {
            assert_eq!(
                query_date(&json!(input), edge, now),
                parse_date_at(&json!(want), Start),
                "{input}"
            );
        }
        for expr in [
            "now++1d",
            "now+",
            "now||/d",
            "now/2M",
            "now+1q",
            "now-4294967296d",
            "now+500y",
            "2023-02-29||/d",
            "now+1日",
            "now-1M/",
        ] {
            assert!(query_date(&json!(expr), Start, now).is_none(), "{expr}");
        }
    }

    #[test]
    fn rounding_preserves_both_occurrences_of_a_repeated_hour() {
        let tz = TimeZone::parse(Some("America/New_York")).unwrap();
        for offset in ["-04:00", "-05:00"] {
            for (expr, time) in [
                ("/h", "01:00:00"),
                ("/m", "01:20:00"),
                ("/s", "01:20:35"),
                ("+0d", "01:20:35.789"),
            ] {
                let anchor = format!("2024-11-03T01:20:35.789{offset}||{expr}");
                let expected = format!("2024-11-03T{time}{offset}");
                assert_eq!(
                    aggregation_date(&json!(anchor), &tz, 0).unwrap(),
                    tz.parse_agg_date(&json!(expected)).unwrap(),
                    "{anchor}"
                );
            }
        }
    }

    #[test]
    fn local_calendar_day_can_be_23_hours() {
        let tz = TimeZone::parse(Some("America/New_York")).unwrap();
        let start = aggregation_date(&json!("2024-03-10"), &tz, 0).unwrap();
        let next = aggregation_date(&json!("2024-03-10||+1d"), &tz, 0).unwrap();
        assert_eq!(next - start, 23 * 3_600_000);
    }
}

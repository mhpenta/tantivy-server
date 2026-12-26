use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock, RwLock};

use chrono::{DateTime as ChronoDateTime, FixedOffset, NaiveDate, NaiveDateTime, Offset, Utc};
use serde_json::Value;

use crate::error::{AppError, Result};
use crate::schema::{parse_date_at, DayBoundary};

/// A parsed timezone supporting UTC, fixed `±HH:MM` offsets, and IANA named
/// timezones with full historical + future DST transitions from system TZif
/// files or the bundled IANA database when zoneinfo is unavailable.
#[derive(Debug, Clone)]
pub(super) enum TimeZone {
    Fixed(FixedOffset),
    Iana(Arc<tz::TimeZone>),
}

static ZONE_CACHE: OnceLock<RwLock<HashMap<String, Arc<TimeZone>>>> = OnceLock::new();

impl TimeZone {
    pub(super) fn utc() -> Arc<Self> {
        Arc::new(Self::Fixed(Utc.fix()))
    }

    pub(super) fn parse(raw: Option<&str>) -> Result<Arc<Self>> {
        let Some(name) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(Self::utc());
        };
        if matches!(name, "UTC" | "Z" | "utc" | "Etc/UTC" | "Etc/GMT") {
            return Ok(Self::utc());
        }

        // Fixed ±HH:MM offset
        let bytes = name.as_bytes();
        if bytes.len() == 6 && (bytes[0] == b'+' || bytes[0] == b'-') && bytes[3] == b':' {
            let h: i32 = name[1..3]
                .parse()
                .map_err(|_| AppError::Invalid(format!("invalid time_zone '{name}'")))?;
            let m: i32 = name[4..6]
                .parse()
                .map_err(|_| AppError::Invalid(format!("invalid time_zone '{name}'")))?;
            if h > 18 || m > 59 {
                return Err(AppError::Invalid(format!("invalid time_zone '{name}'")));
            }
            let secs = (h * 60 + m) * 60;
            let offset = if bytes[0] == b'-' {
                FixedOffset::west_opt(secs)
            } else {
                FixedOffset::east_opt(secs)
            }
            .ok_or_else(|| AppError::Invalid(format!("invalid time_zone '{name}'")))?;
            return Ok(Arc::new(Self::Fixed(offset)));
        }

        // Reject unsafe or non-IANA names.
        if name == "Local"
            || name.starts_with('/')
            || name.contains('\\')
            || name.contains('.')
            || name.contains('\0')
        {
            return Err(AppError::Invalid(format!("invalid time_zone '{name}'")));
        }

        let cache = ZONE_CACHE.get_or_init(|| RwLock::new(HashMap::new()));
        if let Ok(guard) = cache.read() {
            if let Some(cached) = guard.get(name) {
                return Ok(Arc::clone(cached));
            }
        }

        let system = load_zoneinfo_bytes(name);
        let data = system
            .as_deref()
            .or_else(|| bundled_zoneinfo(name))
            .ok_or_else(|| AppError::Invalid(format!("invalid time_zone '{name}'")))?;
        let tzif = tz::TimeZone::from_tz_data(data)
            .map_err(|_| AppError::Invalid(format!("invalid time_zone '{name}'")))?;
        let tz = Arc::new(Self::Iana(Arc::new(tzif)));

        if let Ok(mut guard) = cache.write() {
            guard.insert(name.to_string(), Arc::clone(&tz));
        }
        Ok(tz)
    }

    pub(super) fn is_utc(&self) -> bool {
        matches!(self, Self::Fixed(f) if f.local_minus_utc() == 0)
    }

    /// Return the exact `FixedOffset` active at UTC Unix timestamp `unix_secs`.
    pub(super) fn offset_at_secs(&self, unix_secs: i64) -> FixedOffset {
        match self {
            Self::Fixed(f) => *f,
            Self::Iana(z) => {
                // Some system files end with an explicit transition and no
                // future rule. Continue the last known offset in that case.
                let zone = z.as_ref().as_ref();
                let local = zone.find_local_time_type(unix_secs).ok().or_else(|| {
                    let last = zone.transitions().last()?;
                    zone.local_time_types().get(last.local_time_type_index())
                });
                local
                    .and_then(|ty| FixedOffset::east_opt(ty.ut_offset()))
                    .unwrap_or_else(|| Utc.fix())
            }
        }
    }

    /// Convert UTC epoch milliseconds to a `DateTime<FixedOffset>` with the local offset active at that instant.
    pub(super) fn at_utc_millis(&self, ts_ms: i64) -> Option<ChronoDateTime<FixedOffset>> {
        let utc = ChronoDateTime::<Utc>::from_timestamp_millis(ts_ms)?;
        let offset = self.offset_at_secs(utc.timestamp());
        Some(utc.with_timezone(&offset))
    }

    /// Convert a local wall-clock `(year, month, day, hour, min, sec)` in this timezone
    /// into UTC epoch milliseconds, advancing nonexistent times by the DST gap.
    pub(super) fn local_ymd_hms_to_utc_ms(
        &self,
        year: i32,
        month: u32,
        day: u32,
        hour: u32,
        min: u32,
        sec: u32,
    ) -> Option<i64> {
        let nd = NaiveDate::from_ymd_opt(year, month, day)?;
        let ndt = nd.and_hms_opt(hour, min, sec)?;
        Some(self.local_naive_to_utc_ms(ndt))
    }

    /// Keep the original occurrence of a repeated wall time when possible.
    /// Crossing a transition can invalidate that offset, including in a DST gap.
    pub(super) fn local_ms_preferring_offset(
        &self,
        ndt: NaiveDateTime,
        preferred: FixedOffset,
    ) -> i64 {
        let candidate =
            ndt.and_utc().timestamp_millis() - i64::from(preferred.local_minus_utc()) * 1000;
        if self.offset_at_secs(candidate.div_euclid(1000)) == preferred {
            candidate
        } else {
            self.local_naive_to_utc_ms(ndt)
        }
    }

    pub(super) fn local_naive_to_utc_ms(&self, ndt: NaiveDateTime) -> i64 {
        let wall = ndt.and_utc();
        let offset = |secs| i64::from(self.offset_at_secs(secs).local_minus_utc());
        let estimate = offset(wall.timestamp());
        let first = wall.timestamp() - estimate;
        let actual = offset(first);
        let utc = if actual == estimate {
            first
        } else {
            let second = wall.timestamp() - actual;
            if offset(second) == actual {
                second
            } else {
                // Neither candidate maps back to this skipped local time.
                // Java resolves it forward by the actual gap, including half hours.
                first.max(second)
            }
        };
        utc * 1000 + i64::from(wall.timestamp_subsec_millis())
    }

    /// Parse an aggregation bound date, applying this timezone when the input string
    /// does not include an explicit offset (`Z` or `±HH:MM`).
    pub(super) fn parse_agg_date(&self, raw: &Value) -> Option<i64> {
        if let Value::String(s) = raw {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return None;
            }
            if !self.is_utc()
                && !has_explicit_tz_offset(trimmed)
                && !trimmed.eq_ignore_ascii_case("now")
            {
                // Parse as wall-clock local time in `self`.
                for fmt in [
                    "%Y-%m-%dT%H:%M:%S%.f",
                    "%Y-%m-%dT%H:%M:%S",
                    "%Y-%m-%d %H:%M:%S%.f",
                    "%Y-%m-%d %H:%M:%S",
                    "%Y/%m/%d %H:%M:%S",
                ] {
                    if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
                        return Some(self.local_naive_to_utc_ms(ndt));
                    }
                }
                for fmt in ["%Y-%m-%d", "%Y/%m/%d"] {
                    if let Ok(d) = NaiveDate::parse_from_str(trimmed, fmt) {
                        return Some(self.local_naive_to_utc_ms(d.and_hms_opt(0, 0, 0)?));
                    }
                }
                if trimmed.len() == 7 && trimmed.as_bytes()[4] == b'-' {
                    if let (Ok(y), Ok(m)) =
                        (trimmed[0..4].parse::<i32>(), trimmed[5..7].parse::<u32>())
                    {
                        let d = NaiveDate::from_ymd_opt(y, m, 1)?;
                        return Some(self.local_naive_to_utc_ms(d.and_hms_opt(0, 0, 0)?));
                    }
                }
                if trimmed.len() == 4 && trimmed.bytes().all(|b| b.is_ascii_digit()) {
                    if let Ok(y) = trimmed.parse::<i32>() {
                        let d = NaiveDate::from_ymd_opt(y, 1, 1)?;
                        return Some(self.local_naive_to_utc_ms(d.and_hms_opt(0, 0, 0)?));
                    }
                }
            }
        }
        parse_date_at(raw, DayBoundary::Start).map(|dt| dt.into_timestamp_millis())
    }
}

fn has_explicit_tz_offset(s: &str) -> bool {
    let Some(idx) = s.find(['T', 't', ' ']) else {
        return false;
    };
    let tail = s[idx + 1..].trim();
    if tail.ends_with('Z') || tail.ends_with('z') {
        return true;
    }
    let bytes = tail.as_bytes();
    let n = bytes.len();
    // ±HH:MM
    if n >= 6
        && (bytes[n - 6] == b'+' || bytes[n - 6] == b'-')
        && bytes[n - 3] == b':'
        && bytes[n - 5].is_ascii_digit()
        && bytes[n - 4].is_ascii_digit()
        && bytes[n - 2].is_ascii_digit()
        && bytes[n - 1].is_ascii_digit()
    {
        return true;
    }
    // ±HHMM
    if n >= 5
        && (bytes[n - 5] == b'+' || bytes[n - 5] == b'-')
        && bytes[n - 4..n].iter().all(|b| b.is_ascii_digit())
    {
        return true;
    }
    false
}

/// Format an epoch-ms timestamp using an ES/Java DateTimeFormatter pattern or built-in name.
pub(super) fn format_es_date(ts_ms: i64, tz: &TimeZone, format: Option<&str>) -> Result<String> {
    let Some(dt) = tz.at_utc_millis(ts_ms) else {
        return Ok(ts_ms.to_string());
    };
    let raw = format.map(str::trim).unwrap_or("");
    let default_rfc = || {
        if dt.offset().local_minus_utc() == 0 {
            dt.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
        } else {
            dt.format("%Y-%m-%dT%H:%M:%S%.3f%:z").to_string()
        }
    };

    match raw {
        ""
        | "strict_date_optional_time"
        | "date_optional_time"
        | "strict_date_time"
        | "date_time" => return Ok(default_rfc()),
        "strict_date_time_no_millis" | "date_time_no_millis" => {
            return Ok(if dt.offset().local_minus_utc() == 0 {
                dt.format("%Y-%m-%dT%H:%M:%SZ").to_string()
            } else {
                dt.format("%Y-%m-%dT%H:%M:%S%:z").to_string()
            });
        }
        "strict_date" | "date" | "strict_year_month_day" | "year_month_day" => {
            return Ok(dt.format("%Y-%m-%d").to_string());
        }
        "strict_year_month" | "year_month" => return Ok(dt.format("%Y-%m").to_string()),
        "strict_year" | "year" => return Ok(dt.format("%Y").to_string()),
        "basic_date" => return Ok(dt.format("%Y%m%d").to_string()),
        "epoch_millis" => return Ok(ts_ms.to_string()),
        "epoch_second" => return Ok((ts_ms / 1000).to_string()),
        _ => {}
    }

    // Translate Java DateTimeFormatter tokens into chrono strftime format string.
    let mut fmt_out = String::with_capacity(raw.len() + 16);
    let mut chars = raw.char_indices().peekable();
    let mut quoted = false;
    while let Some((start, ch)) = chars.next() {
        if ch == '\'' {
            if chars.next_if(|&(_, c)| c == '\'').is_some() {
                fmt_out.push('\'');
            } else {
                quoted = !quoted;
            }
        } else if !quoted && ch.is_ascii_alphabetic() {
            while chars.next_if(|&(_, c)| c == ch).is_some() {}
            let end = chars.peek().map_or(raw.len(), |&(i, _)| i);
            let tok = &raw[start..end];
            match tok {
                "yyyy" | "uuuu" => fmt_out.push_str("%Y"),
                "yy" | "uu" => fmt_out.push_str("%y"),
                "MMMM" => fmt_out.push_str("%B"),
                "MMM" => fmt_out.push_str("%b"),
                "MM" => fmt_out.push_str("%m"),
                "M" => fmt_out.push_str("%-m"),
                "dd" => fmt_out.push_str("%d"),
                "d" => fmt_out.push_str("%-d"),
                "HH" => fmt_out.push_str("%H"),
                "mm" => fmt_out.push_str("%M"),
                "ss" => fmt_out.push_str("%S"),
                "SSS" => fmt_out.push_str("%3f"),
                "XXX" | "ZZZZZ" => {
                    if dt.offset().local_minus_utc() == 0 {
                        fmt_out.push('Z');
                    } else {
                        fmt_out.push_str("%:z");
                    }
                }
                "XX" | "Z" => fmt_out.push_str("%z"),
                "X" => {
                    if dt.offset().local_minus_utc() == 0 {
                        fmt_out.push('Z');
                    } else {
                        let off = dt.offset().local_minus_utc();
                        let sign = if off < 0 { '-' } else { '+' };
                        let hrs = off.abs() / 3600;
                        fmt_out.push_str(&format!("{sign}{hrs:02}"));
                    }
                }
                "EEEE" => fmt_out.push_str("%A"),
                "EEE" => fmt_out.push_str("%a"),
                other => {
                    return Err(AppError::Invalid(format!(
                        "unsupported date format token '{other}' in '{raw}'"
                    )));
                }
            }
        } else if ch == '%' {
            fmt_out.push_str("%%");
        } else {
            fmt_out.push(ch);
        }
    }
    if quoted {
        return Err(AppError::Invalid(format!(
            "invalid date format '{raw}': unterminated literal"
        )));
    }

    Ok(dt.format(&fmt_out).to_string())
}

// Keep case-sensitive IANA names even though tzdb also permits mixed case.
fn bundled_zoneinfo(name: &str) -> Option<&'static [u8]> {
    if tzdb::normalize_name(name)? != name {
        return None;
    }
    tzdb::raw_tz_by_name(name)
}

/// Honor TZDIR before consulting the system timezone database.
fn load_zoneinfo_bytes(name: &str) -> Option<Vec<u8>> {
    let mut dirs = Vec::new();
    if let Ok(tzdir) = std::env::var("TZDIR") {
        if !tzdir.trim().is_empty() {
            dirs.push(PathBuf::from(tzdir));
        }
    }
    dirs.push(PathBuf::from("/usr/share/zoneinfo"));
    dirs.push(PathBuf::from("/usr/share/lib/zoneinfo"));
    dirs.push(PathBuf::from("/etc/zoneinfo"));

    for base in dirs {
        let p = base.join(name);
        if let Ok(bytes) = std::fs::read(&p) {
            return Some(bytes);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iana_dst_transitions_america_new_york() {
        let tz = TimeZone::parse(Some("America/New_York")).expect("load America/New_York");
        // 2024-01-15T12:00:00Z -> EST (-05:00)
        let jan = ChronoDateTime::parse_from_rfc3339("2024-01-15T12:00:00Z").unwrap();
        assert_eq!(
            tz.offset_at_secs(jan.timestamp()).local_minus_utc(),
            -5 * 3600
        );
        // 2024-07-15T12:00:00Z -> EDT (-04:00)
        let jul = ChronoDateTime::parse_from_rfc3339("2024-07-15T12:00:00Z").unwrap();
        assert_eq!(
            tz.offset_at_secs(jul.timestamp()).local_minus_utc(),
            -4 * 3600
        );
        // Far-future 2045-07-15T12:00:00Z via POSIX footer -> EDT (-04:00)
        let fut = ChronoDateTime::parse_from_rfc3339("2045-07-15T12:00:00Z").unwrap();
        assert_eq!(
            tz.offset_at_secs(fut.timestamp()).local_minus_utc(),
            -4 * 3600
        );

        // Midnight local wall-clock on 2024-07-01 in NY is 2024-07-01T04:00:00Z
        let ms = tz.local_ymd_hms_to_utc_ms(2024, 7, 1, 0, 0, 0).unwrap();
        let formatted = format_es_date(ms, &tz, None).unwrap();
        assert_eq!(formatted, "2024-07-01T00:00:00.000-04:00");
    }

    #[test]
    fn bundled_zoneinfo_works_without_system_files() {
        let zone =
            tz::TimeZone::from_tz_data(bundled_zoneinfo("America/New_York").unwrap()).unwrap();
        let ny = TimeZone::Iana(Arc::new(zone));
        assert_eq!(
            ny.offset_at_secs(1_704_067_200).local_minus_utc(),
            -5 * 3600
        );
        assert_eq!(
            ny.offset_at_secs(1_719_792_000).local_minus_utc(),
            -4 * 3600
        );
        assert!(bundled_zoneinfo("america/NEW_YORK").is_none());
    }

    #[test]
    fn rejects_unsafe_timezone_names() {
        assert!(TimeZone::parse(Some("Local")).is_err());
        assert!(TimeZone::parse(Some("../etc/passwd")).is_err());
        assert!(TimeZone::parse(Some("/usr/share/zoneinfo/UTC")).is_err());
        assert!(TimeZone::parse(Some("Mars/Olympus_Mons")).is_err());
    }

    #[test]
    fn java_date_format_patterns() {
        let tz = TimeZone::parse(Some("UTC")).unwrap();
        let ms = ChronoDateTime::parse_from_rfc3339("2024-03-05T09:08:07.123Z")
            .unwrap()
            .timestamp_millis();
        assert_eq!(
            format_es_date(ms, &tz, Some("yyyy/MM/dd")).unwrap(),
            "2024/03/05"
        );
        assert_eq!(
            format_es_date(ms, &tz, Some("yyyy-'Q'MM")).unwrap(),
            "2024-Q03"
        );
        assert_eq!(
            format_es_date(ms, &tz, Some("MMM d, yyyy")).unwrap(),
            "Mar 5, 2024"
        );
    }

    #[test]
    fn preserves_unicode_and_escaped_literals() {
        let utc = TimeZone::utc();
        let pattern = "yyyy年MM月dd日 'café d''été 100%' ''";
        assert_eq!(
            format_es_date(0, &utc, Some(pattern)).unwrap(),
            "1970年01月01日 café d'été 100% '"
        );
        assert!(format_es_date(0, &utc, Some("yyyy'年")).is_err());
    }

    #[test]
    fn skipped_wall_times_advance_by_the_transition_width() {
        for (zone, local, expected) in [
            (
                "Europe/Berlin",
                "2024-03-31T02:30:00.123",
                "2024-03-31T03:30:00.123+02:00",
            ),
            (
                "America/New_York",
                "2024-03-10T02:30:00",
                "2024-03-10T03:30:00.000-04:00",
            ),
            (
                "Australia/Lord_Howe",
                "2024-10-06T02:15:00",
                "2024-10-06T02:45:00.000+11:00",
            ),
        ] {
            let tz = TimeZone::parse(Some(zone)).unwrap();
            let ms = tz.parse_agg_date(&Value::from(local)).unwrap();
            assert_eq!(format_es_date(ms, &tz, None).unwrap(), expected);
        }
    }

    #[test]
    fn posix_footer_rules_are_checked_and_allow_zero_based_day_365() {
        assert!(tz::TimeZone::from_posix_tz("STD0DST,M13.1.0,M10.1.0").is_err());
        let zone = tz::TimeZone::from_posix_tz("STD0DST,90,365").unwrap();
        let tz = TimeZone::Iana(Arc::new(zone));
        for year in [2024, 2025] {
            let day = NaiveDate::from_ymd_opt(year, 7, 1).unwrap();
            let stamp = day.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp();
            assert_eq!(tz.offset_at_secs(stamp).local_minus_utc(), 3600);
        }
    }
}

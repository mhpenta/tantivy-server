use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock, RwLock};

use chrono::{
    DateTime as ChronoDateTime, Datelike, FixedOffset, NaiveDate, NaiveDateTime, Utc, Weekday,
};
use serde_json::Value;

use crate::engine::schema::parse_date_value;
use crate::error::{AppError, Result};

/// A parsed timezone supporting UTC, fixed `±HH:MM` offsets, and IANA named
/// timezones with full historical + future DST transitions loaded from system
/// TZif (RFC 8536) zoneinfo files.
#[derive(Debug, Clone)]
pub enum TimeZone {
    Fixed(FixedOffset),
    Iana(Arc<TzifZone>),
}

#[derive(Debug, Clone)]
pub struct TzifZone {
    /// Sorted UTC transition timestamps in Unix seconds.
    transitions: Vec<i64>,
    /// Index into `types` for each transition.
    type_indices: Vec<usize>,
    /// Local time type records (UTC offset in seconds).
    types: Vec<i32>,
    /// Optional trailing POSIX TZ rule for timestamps after the last transition.
    posix_rule: Option<PosixTz>,
}

#[derive(Debug, Clone)]
struct PosixTz {
    std_offset_secs: i32,
    dst_offset_secs: Option<i32>,
    dst_start: Option<PosixTransition>,
    dst_end: Option<PosixTransition>,
}

#[derive(Debug, Clone)]
enum PosixTransition {
    /// `Mm.w.d` (month 1..=12, week 1..=5 where 5=last, weekday 0=Sun..=6=Sat) + transition time in seconds.
    MonthWeekDay {
        month: u32,
        week: u32,
        weekday: u32,
        time_secs: i32,
    },
    /// `Jn` (1-based Julian day 1..=365, never counting Feb 29) + time in seconds.
    JulianNoLeap { day: u32, time_secs: i32 },
    /// `n` (0-based Julian day 0..=365, counting Feb 29) + time in seconds.
    JulianZero { day: u32, time_secs: i32 },
}

static ZONE_CACHE: OnceLock<RwLock<HashMap<String, Arc<TimeZone>>>> = OnceLock::new();

impl TimeZone {
    pub fn utc() -> Arc<Self> {
        Arc::new(Self::Fixed(FixedOffset::east_opt(0).unwrap()))
    }

    pub fn parse(raw: Option<&str>) -> Result<Arc<Self>> {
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

        let data = load_zoneinfo_bytes(name)
            .ok_or_else(|| AppError::Invalid(format!("invalid time_zone '{name}'")))?;
        let tzif = parse_tzif(&data)
            .ok_or_else(|| AppError::Invalid(format!("invalid time_zone '{name}'")))?;
        let tz = Arc::new(Self::Iana(Arc::new(tzif)));

        if let Ok(mut guard) = cache.write() {
            guard.insert(name.to_string(), Arc::clone(&tz));
        }
        Ok(tz)
    }

    pub fn is_utc(&self) -> bool {
        matches!(self, Self::Fixed(f) if f.local_minus_utc() == 0)
    }

    /// Return the exact `FixedOffset` active at UTC Unix timestamp `unix_secs`.
    pub fn offset_at_secs(&self, unix_secs: i64) -> FixedOffset {
        match self {
            Self::Fixed(f) => *f,
            Self::Iana(z) => {
                let secs = z.offset_secs_at(unix_secs);
                FixedOffset::east_opt(secs).unwrap_or_else(|| FixedOffset::east_opt(0).unwrap())
            }
        }
    }

    /// Convert UTC epoch milliseconds to a `DateTime<FixedOffset>` with the local offset active at that instant.
    pub fn from_utc_millis(&self, ts_ms: i64) -> Option<ChronoDateTime<FixedOffset>> {
        let utc = ChronoDateTime::<Utc>::from_timestamp_millis(ts_ms)?;
        let offset = self.offset_at_secs(utc.timestamp());
        Some(utc.with_timezone(&offset))
    }

    /// Convert a local wall-clock `(year, month, day, hour, min, sec)` in this timezone
    /// into UTC epoch milliseconds (matching Go's `time.Date(..., loc)` across DST transitions).
    pub fn local_ymd_hms_to_utc_ms(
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

    pub fn local_naive_to_utc_ms(&self, ndt: NaiveDateTime) -> i64 {
        let naive_utc_secs = ndt.and_utc().timestamp();
        let subsec_ms = ndt.and_utc().timestamp_subsec_millis() as i64;
        match self {
            Self::Fixed(f) => {
                (naive_utc_secs - f.local_minus_utc() as i64) * 1000 + subsec_ms
            }
            Self::Iana(z) => {
                // Two-pass fixed-point lookup handles DST boundaries cleanly.
                let est_off = z.offset_secs_at(naive_utc_secs) as i64;
                let cand1 = naive_utc_secs - est_off;
                let actual_off = z.offset_secs_at(cand1) as i64;
                let utc_secs = if actual_off == est_off {
                    cand1
                } else {
                    let cand2 = naive_utc_secs - actual_off;
                    if z.offset_secs_at(cand2) as i64 == actual_off {
                        cand2
                    } else {
                        // Inside a spring-forward gap: use the post-gap offset (matching Go/ES).
                        cand1
                    }
                };
                utc_secs * 1000 + subsec_ms
            }
        }
    }

    /// Parse an aggregation bound date, applying this timezone when the input string
    /// does not include an explicit offset (`Z` or `±HH:MM`).
    pub fn parse_agg_date(&self, raw: &Value) -> Option<i64> {
        if let Value::String(s) = raw {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return None;
            }
            if !self.is_utc() && !has_explicit_tz_offset(trimmed) && !trimmed.eq_ignore_ascii_case("now")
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
                    if let (Ok(y), Ok(m)) = (trimmed[0..4].parse::<i32>(), trimmed[5..7].parse::<u32>()) {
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
        parse_date_value(raw, false).map(|dt| dt.into_timestamp_millis())
    }
}

fn has_explicit_tz_offset(s: &str) -> bool {
    let Some(idx) = s.find(|c| c == 'T' || c == 't' || c == ' ') else {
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
pub fn format_es_date(ts_ms: i64, tz: &TimeZone, format: Option<&str>) -> Result<String> {
    let Some(dt) = tz.from_utc_millis(ts_ms) else {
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
        "" | "strict_date_optional_time" | "date_optional_time" | "strict_date_time"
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
    let bytes = raw.as_bytes();
    let mut fmt_out = String::with_capacity(raw.len() + 16);
    let mut i = 0;
    while i < bytes.len() {
        let ch = bytes[i] as char;
        if ch == '\'' {
            i += 1;
            if i < bytes.len() && bytes[i] == b'\'' {
                fmt_out.push('\'');
                i += 1;
                continue;
            }
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        fmt_out.push('\'');
                        i += 2;
                        continue;
                    }
                    i += 1;
                    closed = true;
                    break;
                }
                let lit = bytes[i] as char;
                if lit == '%' {
                    fmt_out.push_str("%%");
                } else {
                    fmt_out.push(lit);
                }
                i += 1;
            }
            if !closed {
                return Err(AppError::Invalid(format!(
                    "invalid date format '{raw}': unterminated literal"
                )));
            }
            continue;
        }
        if ch.is_ascii_alphabetic() {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j] == bytes[i] {
                j += 1;
            }
            let tok = &raw[i..j];
            i = j;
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
            continue;
        }
        if ch == '%' {
            fmt_out.push_str("%%");
        } else {
            fmt_out.push(ch);
        }
        i += 1;
    }

    Ok(dt.format(&fmt_out).to_string())
}

// --- RFC 8536 TZif + POSIX TZ reader ---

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

impl TzifZone {
    fn offset_secs_at(&self, unix_secs: i64) -> i32 {
        if self.transitions.is_empty() {
            if let Some(ref posix) = self.posix_rule {
                return posix.offset_secs_at(unix_secs);
            }
            return self.types.first().copied().unwrap_or(0);
        }

        // If past the last explicit transition and a POSIX TZ footer exists, evaluate it.
        if let Some(&last_t) = self.transitions.last() {
            if unix_secs >= last_t {
                if let Some(ref posix) = self.posix_rule {
                    return posix.offset_secs_at(unix_secs);
                }
                let idx = *self.type_indices.last().unwrap_or(&0);
                return self.types.get(idx).copied().unwrap_or(0);
            }
        }

        let pos = self.transitions.partition_point(|&t| t <= unix_secs);
        if pos == 0 {
            return self.types.first().copied().unwrap_or(0);
        }
        let idx = self.type_indices[pos - 1];
        self.types.get(idx).copied().unwrap_or(0)
    }
}

fn parse_tzif(data: &[u8]) -> Option<TzifZone> {
    if data.len() < 44 || &data[0..4] != b"TZif" {
        return None;
    }
    let version = data[4];
    let v1_end = skip_tzif_block(data, 0, false)?;

    // Prefer TZif v2/v3 64-bit block when present.
    if (version == b'2' || version == b'3') && v1_end + 44 <= data.len() && &data[v1_end..v1_end + 4] == b"TZif" {
        let (mut zone, block_end) = parse_tzif_block(data, v1_end, true)?;
        // Parse trailing `\n<POSIX-TZ>\n` footer if present.
        if block_end < data.len() {
            if let Ok(footer) = std::str::from_utf8(&data[block_end..]) {
                let trimmed = footer.trim();
                if !trimmed.is_empty() {
                    zone.posix_rule = parse_posix_tz(trimmed);
                }
            }
        }
        return Some(zone);
    }

    let (zone, _) = parse_tzif_block(data, 0, false)?;
    Some(zone)
}

fn read_be_u32(data: &[u8], off: usize) -> Option<usize> {
    let b: [u8; 4] = data.get(off..off + 4)?.try_into().ok()?;
    Some(u32::from_be_bytes(b) as usize)
}

fn read_be_i32(data: &[u8], off: usize) -> Option<i32> {
    let b: [u8; 4] = data.get(off..off + 4)?.try_into().ok()?;
    Some(i32::from_be_bytes(b))
}

fn read_be_i64(data: &[u8], off: usize) -> Option<i64> {
    let b: [u8; 8] = data.get(off..off + 8)?.try_into().ok()?;
    Some(i64::from_be_bytes(b))
}

fn skip_tzif_block(data: &[u8], start: usize, is_64: bool) -> Option<usize> {
    let isutcnt = read_be_u32(data, start + 20)?;
    let isstdcnt = read_be_u32(data, start + 24)?;
    let leapcnt = read_be_u32(data, start + 28)?;
    let timecnt = read_be_u32(data, start + 32)?;
    let typecnt = read_be_u32(data, start + 36)?;
    let charcnt = read_be_u32(data, start + 40)?;

    let time_sz = if is_64 { 8 } else { 4 };
    let leap_sz = if is_64 { 12 } else { 8 };
    let total = 44usize
        .checked_add(timecnt.checked_mul(time_sz)?)?
        .checked_add(timecnt)?
        .checked_add(typecnt.checked_mul(6)?)?
        .checked_add(charcnt)?
        .checked_add(leapcnt.checked_mul(leap_sz)?)?
        .checked_add(isstdcnt)?
        .checked_add(isutcnt)?;
    let end = start.checked_add(total)?;
    if end <= data.len() {
        Some(end)
    } else {
        None
    }
}

fn parse_tzif_block(data: &[u8], start: usize, is_64: bool) -> Option<(TzifZone, usize)> {
    let timecnt = read_be_u32(data, start + 32)?;
    let typecnt = read_be_u32(data, start + 36)?;
    let end = skip_tzif_block(data, start, is_64)?;

    let mut cur = start + 44;
    let mut transitions = Vec::with_capacity(timecnt);
    if is_64 {
        for _ in 0..timecnt {
            transitions.push(read_be_i64(data, cur)?);
            cur += 8;
        }
    } else {
        for _ in 0..timecnt {
            transitions.push(read_be_i32(data, cur)? as i64);
            cur += 4;
        }
    }

    let mut type_indices = Vec::with_capacity(timecnt);
    for _ in 0..timecnt {
        type_indices.push(*data.get(cur)? as usize);
        cur += 1;
    }

    let mut types = Vec::with_capacity(typecnt);
    for _ in 0..typecnt {
        let utoff = read_be_i32(data, cur)?;
        types.push(utoff);
        cur += 6;
    }

    Some((
        TzifZone {
            transitions,
            type_indices,
            types,
            posix_rule: None,
        },
        end,
    ))
}

impl PosixTz {
    fn offset_secs_at(&self, unix_secs: i64) -> i32 {
        let (Some(dst_off), Some(start), Some(end)) =
            (self.dst_offset_secs, &self.dst_start, &self.dst_end)
        else {
            return self.std_offset_secs;
        };

        // Determine year using standard offset first.
        let approx_dt = ChronoDateTime::<Utc>::from_timestamp(unix_secs + self.std_offset_secs as i64, 0)
            .unwrap_or_else(|| ChronoDateTime::<Utc>::from_timestamp(0, 0).unwrap());
        let year = approx_dt.year();

        // Transition timestamps in UTC: `start` is given in STD local time, `end` in DST local time.
        let start_utc = start.to_utc_secs(year, self.std_offset_secs);
        let end_utc = end.to_utc_secs(year, dst_off);

        let in_dst = if start_utc < end_utc {
            // Northern hemisphere: DST is [start_utc, end_utc)
            unix_secs >= start_utc && unix_secs < end_utc
        } else {
            // Southern hemisphere: DST wraps around New Year
            unix_secs >= start_utc || unix_secs < end_utc
        };

        if in_dst {
            dst_off
        } else {
            self.std_offset_secs
        }
    }
}

impl PosixTransition {
    fn to_utc_secs(&self, year: i32, active_offset_secs: i32) -> i64 {
        let (date, time_secs) = match *self {
            PosixTransition::MonthWeekDay {
                month,
                week,
                weekday,
                time_secs,
            } => {
                let target_wd = match weekday {
                    0 => Weekday::Sun,
                    1 => Weekday::Mon,
                    2 => Weekday::Tue,
                    3 => Weekday::Wed,
                    4 => Weekday::Thu,
                    5 => Weekday::Fri,
                    _ => Weekday::Sat,
                };
                let first = NaiveDate::from_ymd_opt(year, month, 1).unwrap();
                let first_wd = first.weekday().num_days_from_sunday();
                let delta = (target_wd.num_days_from_sunday() + 7 - first_wd) % 7;
                let mut day = 1 + delta + (week.saturating_sub(1)) * 7;
                let days_in_month = days_in_month(year, month);
                while day > days_in_month {
                    day -= 7;
                }
                (NaiveDate::from_ymd_opt(year, month, day).unwrap(), time_secs)
            }
            PosixTransition::JulianNoLeap { day, time_secs } => {
                // 1..=365 ignoring Feb 29
                let mut ord = day;
                if is_leap_year(year) && day >= 60 {
                    ord += 1;
                }
                let d = NaiveDate::from_yo_opt(year, ord.clamp(1, 366)).unwrap();
                (d, time_secs)
            }
            PosixTransition::JulianZero { day, time_secs } => {
                let d = NaiveDate::from_yo_opt(year, (day + 1).clamp(1, 366)).unwrap();
                (d, time_secs)
            }
        };
        let midnight_utc = date.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp();
        midnight_utc + (time_secs as i64) - (active_offset_secs as i64)
    }
}

fn is_leap_year(y: i32) -> bool {
    (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0)
}

fn days_in_month(y: i32, m: u32) -> u32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(y) {
                29
            } else {
                28
            }
        }
        _ => 30,
    }
}

fn parse_posix_tz(raw: &str) -> Option<PosixTz> {
    let mut rest = raw.trim();
    if rest.is_empty() {
        return None;
    }
    // Skip STD name
    rest = skip_posix_name(rest)?;
    let (std_posix_off, after_std) = parse_posix_offset(rest)?;
    // Note: POSIX offset sign is inverted vs ISO/RFC (+5 means UTC-5)!
    let std_offset_secs = -std_posix_off;
    rest = after_std;

    if rest.is_empty() {
        return Some(PosixTz {
            std_offset_secs,
            dst_offset_secs: None,
            dst_start: None,
            dst_end: None,
        });
    }

    // Optional DST name + offset
    rest = skip_posix_name(rest)?;
    let (dst_offset_secs, after_dst) = if rest.starts_with(',') || rest.is_empty() {
        (std_offset_secs + 3600, rest)
    } else {
        let (off, r) = parse_posix_offset(rest)?;
        (-off, r)
    };
    rest = after_dst;

    let (dst_start, dst_end) = if let Some(rule_part) = rest.strip_prefix(',') {
        let mut parts = rule_part.split(',');
        let s = parse_posix_rule(parts.next()?)?;
        let e = parse_posix_rule(parts.next()?)?;
        (Some(s), Some(e))
    } else {
        (None, None)
    };

    Some(PosixTz {
        std_offset_secs,
        dst_offset_secs: Some(dst_offset_secs),
        dst_start,
        dst_end,
    })
}

fn skip_posix_name(s: &str) -> Option<&str> {
    if let Some(after_lt) = s.strip_prefix('<') {
        let end = after_lt.find('>')?;
        Some(&after_lt[end + 1..])
    } else {
        let end = s
            .find(|c: char| !c.is_ascii_alphabetic())
            .unwrap_or(s.len());
        if end == 0 {
            None
        } else {
            Some(&s[end..])
        }
    }
}

fn parse_posix_offset(s: &str) -> Option<(i32, &str)> {
    let mut idx = 0usize;
    let bytes = s.as_bytes();
    let sign = if bytes.get(idx) == Some(&b'-') {
        idx += 1;
        -1
    } else if bytes.get(idx) == Some(&b'+') {
        idx += 1;
        1
    } else {
        1
    };

    let (hours, next) = read_digits(s, idx)?;
    idx = next;
    let mut mins = 0i32;
    let mut secs = 0i32;
    if bytes.get(idx) == Some(&b':') {
        let (m, n2) = read_digits(s, idx + 1)?;
        mins = m;
        idx = n2;
        if bytes.get(idx) == Some(&b':') {
            let (sc, n3) = read_digits(s, idx + 1)?;
            secs = sc;
            idx = n3;
        }
    }
    Some((sign * (hours * 3600 + mins * 60 + secs), &s[idx..]))
}

fn read_digits(s: &str, start: usize) -> Option<(i32, usize)> {
    let mut end = start;
    let bytes = s.as_bytes();
    while end < bytes.len() && bytes[end].is_ascii_digit() {
        end += 1;
    }
    if end == start {
        return None;
    }
    let val = s[start..end].parse::<i32>().ok()?;
    Some((val, end))
}

fn parse_posix_rule(s: &str) -> Option<PosixTransition> {
    let (date_part, time_secs) = match s.split_once('/') {
        Some((d, t)) => {
            let (off, _) = parse_posix_offset(t)?;
            (d, off)
        }
        None => (s, 2 * 3600), // POSIX default transition time is 02:00:00
    };

    if let Some(m_spec) = date_part.strip_prefix('M') {
        let mut parts = m_spec.split('.');
        let month: u32 = parts.next()?.parse().ok()?;
        let week: u32 = parts.next()?.parse().ok()?;
        let weekday: u32 = parts.next()?.parse().ok()?;
        Some(PosixTransition::MonthWeekDay {
            month,
            week,
            weekday,
            time_secs,
        })
    } else if let Some(j_spec) = date_part.strip_prefix('J') {
        let day: u32 = j_spec.parse().ok()?;
        Some(PosixTransition::JulianNoLeap { day, time_secs })
    } else {
        let day: u32 = date_part.parse().ok()?;
        Some(PosixTransition::JulianZero { day, time_secs })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iana_dst_transitions_america_new_york() {
        let tz = TimeZone::parse(Some("America/New_York")).expect("load America/New_York");
        // 2024-01-15T12:00:00Z -> EST (-05:00)
        let jan = ChronoDateTime::parse_from_rfc3339("2024-01-15T12:00:00Z").unwrap();
        assert_eq!(tz.offset_at_secs(jan.timestamp()).local_minus_utc(), -5 * 3600);
        // 2024-07-15T12:00:00Z -> EDT (-04:00)
        let jul = ChronoDateTime::parse_from_rfc3339("2024-07-15T12:00:00Z").unwrap();
        assert_eq!(tz.offset_at_secs(jul.timestamp()).local_minus_utc(), -4 * 3600);
        // Far-future 2045-07-15T12:00:00Z via POSIX footer -> EDT (-04:00)
        let fut = ChronoDateTime::parse_from_rfc3339("2045-07-15T12:00:00Z").unwrap();
        assert_eq!(tz.offset_at_secs(fut.timestamp()).local_minus_utc(), -4 * 3600);

        // Midnight local wall-clock on 2024-07-01 in NY is 2024-07-01T04:00:00Z
        let ms = tz.local_ymd_hms_to_utc_ms(2024, 7, 1, 0, 0, 0).unwrap();
        let formatted = format_es_date(ms, &tz, None).unwrap();
        assert_eq!(formatted, "2024-07-01T00:00:00.000-04:00");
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
        assert_eq!(format_es_date(ms, &tz, Some("yyyy/MM/dd")).unwrap(), "2024/03/05");
        assert_eq!(format_es_date(ms, &tz, Some("yyyy-'Q'MM")).unwrap(), "2024-Q03");
        assert_eq!(format_es_date(ms, &tz, Some("MMM d, yyyy")).unwrap(), "Mar 5, 2024");
    }
}

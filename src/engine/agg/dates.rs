use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use chrono::{Datelike, Duration, Timelike};
use serde_json::{json, Map, Value};
use tantivy::collector::{Collector, SegmentCollector};
use tantivy::columnar::Column;
use tantivy::query::{Query, RangeQuery};
use tantivy::schema::Field;
use tantivy::{DateTime, DocId, Score, SegmentOrdinal, SegmentReader, Term};

use super::{sub_aggs, AggContext, PartialAggregation};
use crate::engine::fast_field_cache::{FastFieldCache, LazyColumn};
use crate::engine::schema::{datetime_from_millis_clamped, FieldKind};
use crate::engine::tz::{format_es_date, TimeZone};
use crate::error::{AppError, Result};

const MAX_DATE_BUCKETS: usize = 10_000;
const MAX_DATE_RANGES: usize = 100;

// Calendar and explicit date buckets both use half-open UTC intervals.
fn bucket_filter(field: Field, from: Option<i64>, to: Option<i64>) -> Box<dyn Query> {
    let term = |ms| Term::from_field_date_for_search(field, datetime_from_millis_clamped(ms));
    let lower = from.map_or(Bound::Unbounded, |ms| Bound::Included(term(ms)));
    let upper = to.map_or(Bound::Unbounded, |ms| Bound::Excluded(term(ms)));
    Box::new(RangeQuery::new(lower, upper))
}

fn date_field<'a>(
    definition: &'a Map<String, Value>,
    name: &str,
    shards: &[AggContext<'_>],
) -> Result<&'a str> {
    let field = definition
        .get("field")
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::Invalid(format!("{name} requires 'field'")))?;
    if shards
        .iter()
        .find_map(|ctx| ctx.schema.field_spec(field))
        .is_some_and(|spec| spec.kind != FieldKind::Date)
    {
        return Err(AppError::Invalid(format!(
            "{name} field '{field}' must be mapped as date"
        )));
    }
    Ok(field)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CalendarInterval {
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
}

impl CalendarInterval {
    fn parse(raw: &str) -> Result<Self> {
        match raw.trim() {
            "1s" | "second" => Ok(Self::Second),
            "1m" | "minute" => Ok(Self::Minute),
            "1h" | "hour" => Ok(Self::Hour),
            "1d" | "day" => Ok(Self::Day),
            "1w" | "week" => Ok(Self::Week),
            "1M" | "month" => Ok(Self::Month),
            "1q" | "quarter" => Ok(Self::Quarter),
            "1y" | "year" => Ok(Self::Year),
            other => Err(AppError::Invalid(format!(
                "unsupported date_histogram calendar_interval '{other}'"
            ))),
        }
    }

    /// Truncate epoch milliseconds down to the start of its calendar bucket in `tz` (DST-aware).
    fn bucket_start_ms(self, ts_ms: i64, tz: &TimeZone) -> Option<i64> {
        let dt = tz.from_utc_millis(ts_ms)?;
        match self {
            Self::Second => tz.local_ymd_hms_to_utc_ms(
                dt.year(),
                dt.month(),
                dt.day(),
                dt.hour(),
                dt.minute(),
                dt.second(),
            ),
            Self::Minute => tz.local_ymd_hms_to_utc_ms(
                dt.year(),
                dt.month(),
                dt.day(),
                dt.hour(),
                dt.minute(),
                0,
            ),
            Self::Hour => {
                tz.local_ymd_hms_to_utc_ms(dt.year(), dt.month(), dt.day(), dt.hour(), 0, 0)
            }
            Self::Day => tz.local_ymd_hms_to_utc_ms(dt.year(), dt.month(), dt.day(), 0, 0, 0),
            Self::Week => {
                let days_from_mon = dt.weekday().num_days_from_monday() as i64;
                let monday = dt.date_naive() - Duration::days(days_from_mon);
                tz.local_ymd_hms_to_utc_ms(monday.year(), monday.month(), monday.day(), 0, 0, 0)
            }
            Self::Month => tz.local_ymd_hms_to_utc_ms(dt.year(), dt.month(), 1, 0, 0, 0),
            Self::Quarter => {
                let q_month = ((dt.month() - 1) / 3) * 3 + 1;
                tz.local_ymd_hms_to_utc_ms(dt.year(), q_month, 1, 0, 0, 0)
            }
            Self::Year => tz.local_ymd_hms_to_utc_ms(dt.year(), 1, 1, 0, 0, 0),
        }
    }

    /// Advance a bucket start timestamp to the exact start of the next calendar bucket in `tz` (DST-aware).
    fn next_bucket_ms(self, bucket_start_ms: i64, tz: &TimeZone) -> Option<i64> {
        let dt = tz.from_utc_millis(bucket_start_ms)?;
        match self {
            Self::Second => Some(bucket_start_ms + 1_000),
            Self::Minute => Some(bucket_start_ms + 60_000),
            Self::Hour => Some(bucket_start_ms + 3_600_000),
            Self::Day => {
                let next_d = dt.date_naive() + Duration::days(1);
                tz.local_ymd_hms_to_utc_ms(next_d.year(), next_d.month(), next_d.day(), 0, 0, 0)
            }
            Self::Week => {
                let next_w = dt.date_naive() + Duration::days(7);
                tz.local_ymd_hms_to_utc_ms(next_w.year(), next_w.month(), next_w.day(), 0, 0, 0)
            }
            Self::Month => {
                let (y, m) = if dt.month() == 12 {
                    (dt.year() + 1, 1)
                } else {
                    (dt.year(), dt.month() + 1)
                };
                tz.local_ymd_hms_to_utc_ms(y, m, 1, 0, 0, 0)
            }
            Self::Quarter => {
                let total_m = dt.month() + 3;
                let (y, m) = if total_m > 12 {
                    (dt.year() + 1, total_m - 12)
                } else {
                    (dt.year(), total_m)
                };
                tz.local_ymd_hms_to_utc_ms(y, m, 1, 0, 0, 0)
            }
            Self::Year => tz.local_ymd_hms_to_utc_ms(dt.year() + 1, 1, 1, 0, 0, 0),
        }
    }
}

fn date_column(
    reader: &SegmentReader,
    field: &str,
    cache: Option<&FastFieldCache>,
) -> tantivy::Result<Option<Column<DateTime>>> {
    match cache {
        Some(c) => c.get_date(reader, field),
        None => reader.fast_fields().column_opt(field),
    }
}

struct CalendarDateHistogramCollector {
    field: String,
    interval: CalendarInterval,
    tz: Arc<TimeZone>,
    force_scoring: bool,
    fast_field_cache: Option<Arc<FastFieldCache>>,
}

struct CalendarDateHistogramSegmentCollector {
    column: LazyColumn<Column<DateTime>>,
    interval: CalendarInterval,
    tz: Arc<TimeZone>,
    counts: BTreeMap<i64, u64>,
    total_matches: u64,
    doc_seen: Vec<i64>,
}

impl Collector for CalendarDateHistogramCollector {
    type Fruit = (BTreeMap<i64, u64>, u64);
    type Child = CalendarDateHistogramSegmentCollector;

    fn for_segment(
        &self,
        _segment_local_id: SegmentOrdinal,
        segment_reader: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(CalendarDateHistogramSegmentCollector {
            column: LazyColumn::new(segment_reader, &self.field, self.fast_field_cache.clone()),
            interval: self.interval,
            tz: Arc::clone(&self.tz),
            counts: BTreeMap::new(),
            total_matches: 0,
            doc_seen: Vec::with_capacity(4),
        })
    }

    fn requires_scoring(&self) -> bool {
        self.force_scoring
    }

    fn merge_fruits(
        &self,
        segment_fruits: Vec<tantivy::Result<Self::Fruit>>,
    ) -> tantivy::Result<Self::Fruit> {
        let mut merged = BTreeMap::new();
        let mut total = 0u64;
        for partial in segment_fruits {
            let (fruit, seg_total) = partial?;
            total += seg_total;
            for (k, v) in fruit {
                *merged.entry(k).or_insert(0) += v;
            }
        }
        Ok((merged, total))
    }
}

impl SegmentCollector for CalendarDateHistogramSegmentCollector {
    type Fruit = tantivy::Result<(BTreeMap<i64, u64>, u64)>;

    fn collect(&mut self, doc: DocId, _score: Score) {
        self.total_matches += 1;
        let Some(col) = self.column.get(date_column) else {
            return;
        };
        self.doc_seen.clear();
        for dt in col.values_for_doc(doc) {
            if let Some(bucket) = self
                .interval
                .bucket_start_ms(dt.into_timestamp_millis(), &self.tz)
            {
                if !self.doc_seen.contains(&bucket) {
                    self.doc_seen.push(bucket);
                    *self.counts.entry(bucket).or_insert(0) += 1;
                }
            }
        }
    }

    fn harvest(self) -> Self::Fruit {
        self.column.finish()?;
        Ok((self.counts, self.total_matches))
    }
}

pub(super) fn histogram(
    dh: &Map<String, Value>,
    outer: &Map<String, Value>,
    shards: &[AggContext<'_>],
) -> Result<PartialAggregation<Value>> {
    let ctx = shards[0];
    let field = date_field(dh, "date_histogram", shards)?;
    let raw_interval = dh
        .get("calendar_interval")
        .and_then(|v| v.as_str())
        .ok_or_else(|| AppError::Invalid("date_histogram requires 'calendar_interval'".into()))?;
    let interval = CalendarInterval::parse(raw_interval)?;
    let tz = TimeZone::parse(dh.get("time_zone").and_then(|v| v.as_str()))?;
    let min_doc_count = dh
        .get("min_doc_count")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let format = dh.get("format").and_then(|v| v.as_str());
    // Validate format string upfront even if 0 buckets match.
    let _ = format_es_date(0, &tz, format)?;

    let extended_bounds: Option<(i64, i64)> = if let Some(eb) =
        dh.get("extended_bounds").and_then(|v| v.as_object())
    {
        let min_ms = eb
            .get("min")
            .and_then(|v| tz.parse_agg_date(v))
            .ok_or_else(|| AppError::Invalid("extended_bounds.min must be a valid date".into()))?;
        let max_ms = eb
            .get("max")
            .and_then(|v| tz.parse_agg_date(v))
            .ok_or_else(|| AppError::Invalid("extended_bounds.max must be a valid date".into()))?;
        if min_ms > max_ms {
            return Err(AppError::Invalid(
                "extended_bounds.min cannot be after extended_bounds.max".into(),
            ));
        }
        if min_doc_count == 0 {
            let lo = interval.bucket_start_ms(min_ms, &tz).unwrap_or(min_ms);
            let hi = interval.bucket_start_ms(max_ms, &tz).unwrap_or(max_ms);
            Some((lo, hi))
        } else {
            None
        }
    } else {
        None
    };

    let mut partials = Vec::with_capacity(shards.len());
    let mut collector = CalendarDateHistogramCollector {
        field: field.to_string(),
        interval,
        tz: Arc::clone(&tz),
        force_scoring: ctx.force_scoring,
        fast_field_cache: ctx.fast_field_cache.cloned(),
    };
    for ctx in shards {
        collector.fast_field_cache = ctx.fast_field_cache.cloned();
        collector.force_scoring = ctx.force_scoring;
        partials.push(ctx.searcher.search(ctx.query, &collector)?);
    }
    let (counts, total_matches) = if partials.len() == 1 {
        partials.pop().unwrap_or_default()
    } else {
        collector.merge_fruits(partials.into_iter().map(Ok).collect())?
    };

    let mut bucket_entries: Vec<(i64, u64)> = Vec::new();
    if min_doc_count == 0 {
        let mut range_lo = counts.keys().next().copied();
        let mut range_hi = counts.keys().next_back().copied();
        if let Some((eb_lo, eb_hi)) = extended_bounds {
            range_lo = Some(range_lo.map_or(eb_lo, |k| k.min(eb_lo)));
            range_hi = Some(range_hi.map_or(eb_hi, |k| k.max(eb_hi)));
        }
        if let (Some(first_key), Some(last_key)) = (range_lo, range_hi) {
            let mut cur = first_key;
            while cur <= last_key {
                if bucket_entries.len() >= MAX_DATE_BUCKETS {
                    return Err(AppError::Invalid(format!(
                        "date_histogram would return more than {MAX_DATE_BUCKETS} buckets"
                    )));
                }
                let doc_count = counts.get(&cur).copied().unwrap_or(0);
                bucket_entries.push((cur, doc_count));
                match interval.next_bucket_ms(cur, &tz) {
                    Some(next) if next > cur => cur = next,
                    _ => break,
                }
            }
        }
    } else {
        for (k, c) in counts {
            if c >= min_doc_count {
                if bucket_entries.len() >= MAX_DATE_BUCKETS {
                    return Err(AppError::Invalid(format!(
                        "date_histogram would return more than {MAX_DATE_BUCKETS} buckets"
                    )));
                }
                bucket_entries.push((k, c));
            }
        }
    }

    if let Some(order_obj) = dh.get("order").and_then(|v| v.as_object()) {
        if let Some((k, dir_val)) = order_obj.iter().next() {
            let desc = dir_val
                .as_str()
                .map(|s| s.eq_ignore_ascii_case("desc"))
                .unwrap_or(false);
            match k.as_str() {
                "_key" => {
                    if desc {
                        bucket_entries.sort_by(|a, b| b.0.cmp(&a.0));
                    } else {
                        bucket_entries.sort_by(|a, b| a.0.cmp(&b.0));
                    }
                }
                "_count" => {
                    if desc {
                        bucket_entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                    } else {
                        bucket_entries.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
                    }
                }
                _ => {}
            }
        }
    }

    let children = sub_aggs(outer);

    let mut out_buckets = Vec::with_capacity(bucket_entries.len());
    for (key_ms, doc_count) in bucket_entries {
        let mut b = Map::new();
        b.insert(
            "key_as_string".into(),
            Value::String(format_es_date(key_ms, &tz, format)?),
        );
        b.insert("key".into(), json!(key_ms));
        b.insert("doc_count".into(), json!(doc_count));

        if let Some(subs) = children.filter(|_| doc_count > 0) {
            if let Some(next_ms) = interval.next_bucket_ms(key_ms, &tz) {
                b.extend(date_children(
                    shards,
                    subs,
                    field,
                    Some(key_ms),
                    Some(next_ms),
                )?);
            }
        }
        out_buckets.push(Value::Object(b));
    }

    Ok(PartialAggregation {
        value: super::bucket_response(out_buckets),
        total: Some(total_matches),
    })
}

// --- Custom date_range ---

#[derive(Debug, Clone)]
struct DateRangeBound {
    key: String,
    from_ms: Option<i64>,
    to_ms: Option<i64>,
}

struct DateRangeCollector {
    field: String,
    ranges: Vec<DateRangeBound>,
    force_scoring: bool,
    fast_field_cache: Option<Arc<FastFieldCache>>,
}

struct DateRangeSegmentCollector {
    column: LazyColumn<Column<DateTime>>,
    ranges: Vec<DateRangeBound>,
    counts: Vec<u64>,
    total_matches: u64,
    last_match: Vec<u64>,
}

impl Collector for DateRangeCollector {
    type Fruit = (Vec<u64>, u64);
    type Child = DateRangeSegmentCollector;

    fn for_segment(
        &self,
        _segment_local_id: SegmentOrdinal,
        segment_reader: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        let n = self.ranges.len();
        Ok(DateRangeSegmentCollector {
            column: LazyColumn::new(segment_reader, &self.field, self.fast_field_cache.clone()),
            ranges: self.ranges.clone(),
            counts: vec![0; n],
            total_matches: 0,
            last_match: vec![0; n],
        })
    }

    fn requires_scoring(&self) -> bool {
        self.force_scoring
    }

    fn merge_fruits(
        &self,
        segment_fruits: Vec<tantivy::Result<Self::Fruit>>,
    ) -> tantivy::Result<Self::Fruit> {
        let mut merged = vec![0u64; self.ranges.len()];
        let mut total = 0u64;
        for partial in segment_fruits {
            let (fruit, seg_total) = partial?;
            total += seg_total;
            for (i, c) in fruit.into_iter().enumerate() {
                merged[i] += c;
            }
        }
        Ok((merged, total))
    }
}

impl SegmentCollector for DateRangeSegmentCollector {
    type Fruit = tantivy::Result<(Vec<u64>, u64)>;

    fn collect(&mut self, doc: DocId, _score: Score) {
        self.total_matches += 1;
        let Some(col) = self.column.get(date_column) else {
            return;
        };
        // The match ordinal starts at one. Repeated dates in a document count once per range.
        for dt in col.values_for_doc(doc) {
            let ms = dt.into_timestamp_millis();
            for (i, r) in self.ranges.iter().enumerate() {
                if self.last_match[i] != self.total_matches
                    && r.from_ms.is_none_or(|f| ms >= f)
                    && r.to_ms.is_none_or(|t| ms < t)
                {
                    self.last_match[i] = self.total_matches;
                    self.counts[i] += 1;
                }
            }
        }
    }

    fn harvest(self) -> Self::Fruit {
        self.column.finish()?;
        Ok((self.counts, self.total_matches))
    }
}

pub(super) fn range(
    dr: &Map<String, Value>,
    outer: &Map<String, Value>,
    shards: &[AggContext<'_>],
) -> Result<PartialAggregation<Value>> {
    let ctx = shards[0];
    let field = date_field(dr, "date_range", shards)?;
    let tz = TimeZone::parse(dr.get("time_zone").and_then(|v| v.as_str()))?;
    let format = dr.get("format").and_then(|v| v.as_str());
    let _ = format_es_date(0, &tz, format)?;
    let raw_ranges = dr
        .get("ranges")
        .and_then(|v| v.as_array())
        .ok_or_else(|| AppError::Invalid("date_range requires 'ranges' array".into()))?;
    if raw_ranges.is_empty() || raw_ranges.len() > MAX_DATE_RANGES {
        return Err(AppError::Invalid(format!(
            "date_range ranges must contain 1-{MAX_DATE_RANGES} entries"
        )));
    }

    let mut ranges = Vec::with_capacity(raw_ranges.len());
    for (i, r) in raw_ranges.iter().enumerate() {
        let obj = r.as_object().ok_or_else(|| {
            AppError::Invalid(format!("date_range ranges[{i}] must be an object"))
        })?;
        let from_ms = match obj.get("from").filter(|v| !v.is_null()) {
            Some(v) => Some(tz.parse_agg_date(v).ok_or_else(|| {
                AppError::Invalid(format!("date_range ranges[{i}].from invalid date"))
            })?),
            None => None,
        };
        let to_ms = match obj.get("to").filter(|v| !v.is_null()) {
            Some(v) => Some(tz.parse_agg_date(v).ok_or_else(|| {
                AppError::Invalid(format!("date_range ranges[{i}].to invalid date"))
            })?),
            None => None,
        };
        if from_ms.is_none() && to_ms.is_none() {
            return Err(AppError::Invalid(format!(
                "date_range ranges[{i}] requires from or to"
            )));
        }
        let key = match obj
            .get("key")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
        {
            Some(k) => k.to_string(),
            None => {
                let fs = match from_ms {
                    Some(ms) => format_es_date(ms, &tz, format)?,
                    None => "*".into(),
                };
                let ts = match to_ms {
                    Some(ms) => format_es_date(ms, &tz, format)?,
                    None => "*".into(),
                };
                format!("{fs}-{ts}")
            }
        };
        ranges.push(DateRangeBound {
            key,
            from_ms,
            to_ms,
        });
    }

    // Sort by lower bound, then upper bound. Unbounded starts come first and unbounded ends last.
    ranges.sort_by(|a, b| {
        let cmp_from = match (a.from_ms, b.from_ms) {
            (None, None) => std::cmp::Ordering::Equal,
            (None, Some(_)) => std::cmp::Ordering::Less,
            (Some(_), None) => std::cmp::Ordering::Greater,
            (Some(x), Some(y)) => x.cmp(&y),
        };
        cmp_from.then_with(|| match (a.to_ms, b.to_ms) {
            (None, None) => std::cmp::Ordering::Equal,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (Some(_), None) => std::cmp::Ordering::Less,
            (Some(x), Some(y)) => x.cmp(&y),
        })
    });

    let mut partials = Vec::with_capacity(shards.len());
    let mut collector = DateRangeCollector {
        field: field.to_string(),
        ranges: ranges.clone(),
        force_scoring: ctx.force_scoring,
        fast_field_cache: ctx.fast_field_cache.cloned(),
    };
    for ctx in shards {
        collector.fast_field_cache = ctx.fast_field_cache.cloned();
        collector.force_scoring = ctx.force_scoring;
        partials.push(ctx.searcher.search(ctx.query, &collector)?);
    }
    let (counts, total_matches) = if partials.len() == 1 {
        partials.pop().unwrap_or_default()
    } else {
        collector.merge_fruits(partials.into_iter().map(Ok).collect())?
    };

    let children = sub_aggs(outer);

    let mut out_buckets = Vec::with_capacity(ranges.len());
    for (r, doc_count) in ranges.into_iter().zip(counts.into_iter()) {
        let mut b = Map::new();
        b.insert("key".into(), Value::String(r.key));
        if let Some(f) = r.from_ms {
            b.insert("from".into(), json!(f as f64));
            b.insert(
                "from_as_string".into(),
                Value::String(format_es_date(f, &tz, format)?),
            );
        }
        if let Some(t) = r.to_ms {
            b.insert("to".into(), json!(t as f64));
            b.insert(
                "to_as_string".into(),
                Value::String(format_es_date(t, &tz, format)?),
            );
        }
        b.insert("doc_count".into(), json!(doc_count));

        if let Some(subs) = children.filter(|_| doc_count > 0) {
            b.extend(date_children(shards, subs, field, r.from_ms, r.to_ms)?);
        }
        out_buckets.push(Value::Object(b));
    }

    Ok(PartialAggregation {
        value: super::bucket_response(out_buckets),
        total: Some(total_matches),
    })
}

fn date_children(
    shards: &[AggContext<'_>],
    subs: &Map<String, Value>,
    field: &str,
    from: Option<i64>,
    to: Option<i64>,
) -> Result<Map<String, Value>> {
    super::children(shards, subs, |ctx| {
        Ok(match ctx.schema.field_handle(field) {
            Some(handle) => bucket_filter(handle, from, to),
            None => Box::new(tantivy::query::EmptyQuery),
        })
    })
}

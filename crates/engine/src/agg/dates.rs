mod options;

use std::collections::BTreeMap;
use std::ops::Bound;
use std::str::FromStr;
use std::sync::Arc;

use chrono::{Datelike, Duration, Timelike};
use serde_json::{json, Map, Value};
use tantivy::collector::{Collector, SegmentCollector};
use tantivy::columnar::Column;
use tantivy::query::{Query, RangeQuery};
use tantivy::schema::Field;
use tantivy::{DateTime, DocId, Score, SegmentOrdinal, SegmentReader, Term};

use self::options::{DateOptions, DateRangeBound, DateRangeOptions, HistogramOptions};
use super::options::BucketOrder;
use super::{AggContext, PartialAggregation};
use crate::error::{AppError, Result};
use crate::fast_field_cache::{FastFieldCache, LazyColumn};
use crate::schema::datetime_from_millis_clamped;
use crate::tz::{format_es_date, TimeZone};

const MAX_DATE_BUCKETS: usize = 10_000;

// Calendar and explicit date buckets both use half-open UTC intervals.
fn bucket_filter(field: Field, from: Option<i64>, to: Option<i64>) -> Box<dyn Query> {
    let term = |ms| Term::from_field_date_for_search(field, datetime_from_millis_clamped(ms));
    let lower = from.map_or(Bound::Unbounded, |ms| Bound::Included(term(ms)));
    let upper = to.map_or(Bound::Unbounded, |ms| Bound::Excluded(term(ms)));
    Box::new(RangeQuery::new(lower, upper))
}

/// Calendar unit used to group timestamps in a date histogram.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CalendarInterval {
    /// One calendar second.
    Second,
    /// One calendar minute.
    Minute,
    /// One calendar hour.
    Hour,
    /// One calendar day.
    Day,
    /// One calendar week.
    Week,
    /// One calendar month.
    Month,
    /// One calendar quarter.
    Quarter,
    /// One calendar year.
    Year,
}

impl FromStr for CalendarInterval {
    type Err = AppError;

    fn from_str(raw: &str) -> Result<Self> {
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
}

impl CalendarInterval {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Second => "second",
            Self::Minute => "minute",
            Self::Hour => "hour",
            Self::Day => "day",
            Self::Week => "week",
            Self::Month => "month",
            Self::Quarter => "quarter",
            Self::Year => "year",
        }
    }

    // Tantivy only supports fixed intervals inside a native aggregation.
    pub(super) fn fixed_interval(self) -> &'static str {
        match self {
            Self::Second => "1s",
            Self::Minute => "1m",
            Self::Hour => "1h",
            Self::Day => "1d",
            Self::Week => "7d",
            Self::Month => "30d",
            Self::Quarter => "90d",
            Self::Year => "365d",
        }
    }

    /// Truncate epoch milliseconds down to the start of its calendar bucket in `tz` (DST-aware).
    pub(crate) fn bucket_start_ms(self, ts_ms: i64, tz: &TimeZone) -> Option<i64> {
        let dt = tz.at_utc_millis(ts_ms)?;
        match self {
            Self::Second | Self::Minute | Self::Hour => {
                let minute = if self == Self::Hour { 0 } else { dt.minute() };
                let second = if self == Self::Second { dt.second() } else { 0 };
                let start = dt.date_naive().and_hms_opt(dt.hour(), minute, second)?;
                Some(tz.local_ms_preferring_offset(start, *dt.offset()))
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
    pub(crate) fn next_bucket_ms(self, bucket_start_ms: i64, tz: &TimeZone) -> Option<i64> {
        let dt = tz.at_utc_millis(bucket_start_ms)?;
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
    // Adjacent passages often share the same timestamp. The time zone and
    // interval are fixed for this segment, so the bucket can be reused.
    last_bucket: Option<(i64, i64)>,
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
            last_bucket: None,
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
            let ms = dt.into_timestamp_millis();
            let bucket = match self.last_bucket {
                Some((previous, bucket)) if previous == ms => bucket,
                _ => {
                    let Some(bucket) = self.interval.bucket_start_ms(ms, &self.tz) else {
                        continue;
                    };
                    self.last_bucket = Some((ms, bucket));
                    bucket
                }
            };
            if !self.doc_seen.contains(&bucket) {
                self.doc_seen.push(bucket);
                *self.counts.entry(bucket).or_default() += 1;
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
    children: Option<&Map<String, Value>>,
    shards: &[AggContext<'_>],
) -> Result<PartialAggregation<Value>> {
    let ctx = shards[0];
    let HistogramOptions {
        date: DateOptions { field, tz, format },
        interval,
        min_doc_count,
        extended_bounds,
        order,
    } = HistogramOptions::parse(dh, shards)?;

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
        if let Some(bounds) = extended_bounds {
            let (eb_lo, eb_hi) = bounds.bucket_limits(interval, &tz);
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

    // Both the calendar walk and the BTreeMap already yield ascending keys.
    match order {
        BucketOrder::KeyAsc => {}
        BucketOrder::KeyDesc => bucket_entries.reverse(),
        BucketOrder::CountAsc | BucketOrder::CountDesc => {
            bucket_entries.sort_by(|(a, ac), (b, bc)| order.compare(ac.cmp(bc), || a.cmp(b)));
        }
    }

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

struct DateRangeCollector {
    field: String,
    ranges: Arc<Vec<DateRangeBound>>,
    force_scoring: bool,
    fast_field_cache: Option<Arc<FastFieldCache>>,
}

struct DateRangeSegmentCollector {
    column: LazyColumn<Column<DateTime>>,
    ranges: Arc<Vec<DateRangeBound>>,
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
            ranges: Arc::clone(&self.ranges),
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
    children: Option<&Map<String, Value>>,
    shards: &[AggContext<'_>],
) -> Result<PartialAggregation<Value>> {
    let ctx = shards[0];
    let DateRangeOptions {
        date: DateOptions { field, tz, format },
        ranges,
    } = DateRangeOptions::parse(dr, shards)?;

    let mut partials = Vec::with_capacity(shards.len());
    let mut collector = DateRangeCollector {
        field: field.to_string(),
        ranges: Arc::new(ranges),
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

    // The segment collectors have finished, so we can move the keys into the response.
    let ranges = Arc::unwrap_or_clone(collector.ranges);
    let mut out_buckets = Vec::with_capacity(ranges.len());
    for (r, doc_count) in ranges.into_iter().zip(counts) {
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

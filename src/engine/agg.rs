use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use std::sync::Arc;

use chrono::{Datelike, Duration, Timelike};
use serde_json::{json, Map, Value};
use tantivy::aggregation::agg_req::Aggregations;
use tantivy::aggregation::agg_result::{
    AggregationResult, BucketEntries, BucketResult, MetricResult,
};
use tantivy::aggregation::AggregationCollector;
use tantivy::collector::{Collector, Count, SegmentCollector};
use tantivy::columnar::Column;
use tantivy::query::{BooleanQuery, Occur, Query, RangeQuery};
use tantivy::{
    DateTime, DocId, Index, Score, Searcher, SegmentOrdinal, SegmentReader, TantivyError,
};

use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::highlight::HighlightRequest;
use crate::engine::query::{compile_es_query_with_cache, HighlightSpec};
use crate::engine::schema::{datetime_from_millis_clamped, CompiledSchema, FieldKind};
use crate::engine::search::{
    execute_single_index_hits, ScoringCollector, SortSpec, SourceFilter,
};
use crate::engine::tz::{format_es_date, TimeZone};
use crate::error::{AppError, Result};

const MAX_DATE_BUCKETS: usize = 10_000;
const MAX_DATE_RANGES: usize = 100;

/// Execute ES-style `aggs` / `aggregations` on a single index and return ES-formatted JSON map.
#[allow(clippy::too_many_arguments)]
pub fn execute_aggregations(
    aggs_raw: &Map<String, Value>,
    base_query: &dyn Query,
    searcher: &Searcher,
    schema: &CompiledSchema,
    index: &Index,
    index_name: &str,
    hl_spec: Option<&HighlightSpec>,
    force_scoring: bool,
    fast_field_cache: Option<&Arc<FastFieldCache>>,
) -> Result<Map<String, Value>> {
    let mut native_aggs_json = Map::new();
    let mut custom_aggs: Vec<(&String, &Value)> = Vec::new();

    for (name, def) in aggs_raw {
        let obj = def
            .as_object()
            .ok_or_else(|| AppError::Invalid(format!("aggregation '{name}' must be an object")))?;
        if obj.contains_key("filter")
            || obj.contains_key("top_hits")
            || obj.contains_key("date_range")
            || is_calendar_date_histogram(obj)
        {
            custom_aggs.push((name, def));
        } else if is_native_agg_object(obj) {
            native_aggs_json.insert(name.clone(), normalize_native_agg(def)?);
        } else {
            return Err(AppError::Invalid(format!(
                "unsupported aggregation '{name}'"
            )));
        }
    }

    let mut out = Map::new();

    // 1. Run native Tantivy aggregations in a single fast-field pass!
    if !native_aggs_json.is_empty() {
        let tantivy_aggs: Aggregations =
            serde_json::from_value(Value::Object(native_aggs_json)).map_err(|e| {
                AppError::Invalid(format!("invalid aggregation definition: {e}"))
            })?;
        let collector = AggregationCollector::from_aggs(tantivy_aggs, Default::default());
        let agg_res = if force_scoring {
            searcher.search(base_query, &ScoringCollector(collector))
        } else {
            searcher.search(base_query, &collector)
        }
        .map_err(|e| match e {
            TantivyError::InvalidArgument(msg) => AppError::Invalid(msg),
            other => AppError::from(other),
        })?;
        for (name, res) in agg_res.0 {
            out.insert(name, format_tantivy_agg_result(res));
        }
    }

    // 2. Run custom aggregations (`filter`, `top_hits`, calendar `date_histogram`, `date_range`).
    for (name, def) in custom_aggs {
        let val = execute_custom_agg(
            def,
            base_query,
            searcher,
            schema,
            index,
            index_name,
            hl_spec,
            force_scoring,
            fast_field_cache,
        )?;
        out.insert(name.clone(), val);
    }

    Ok(out)
}

fn is_native_agg_object(obj: &Map<String, Value>) -> bool {
    obj.contains_key("terms")
        || obj.contains_key("cardinality")
        || obj.contains_key("range")
        || obj.contains_key("date_histogram")
        || obj.contains_key("histogram")
        || obj.contains_key("min")
        || obj.contains_key("max")
        || obj.contains_key("avg")
        || obj.contains_key("sum")
        || obj.contains_key("stats")
        || obj.contains_key("extended_stats")
        || obj.contains_key("percentiles")
        || obj.contains_key("value_count")
}

fn is_calendar_date_histogram(obj: &Map<String, Value>) -> bool {
    obj.get("date_histogram")
        .and_then(|v| v.as_object())
        .map(|dh| dh.contains_key("calendar_interval"))
        .unwrap_or(false)
}

#[allow(clippy::too_many_arguments)]
fn execute_custom_agg(
    def: &Value,
    base_query: &dyn Query,
    searcher: &Searcher,
    schema: &CompiledSchema,
    index: &Index,
    index_name: &str,
    hl_spec: Option<&HighlightSpec>,
    force_scoring: bool,
    fast_field_cache: Option<&Arc<FastFieldCache>>,
) -> Result<Value> {
    let obj = def
        .as_object()
        .ok_or_else(|| AppError::Invalid("aggregation must be an object".into()))?;

    if let Some(dh_obj) = obj.get("date_histogram").and_then(|v| v.as_object()) {
        return execute_calendar_date_histogram(
            dh_obj,
            obj,
            base_query,
            searcher,
            schema,
            index,
            index_name,
            hl_spec,
            force_scoring,
            fast_field_cache,
        );
    }

    if let Some(dr_obj) = obj.get("date_range").and_then(|v| v.as_object()) {
        return execute_date_range(
            dr_obj,
            obj,
            base_query,
            searcher,
            schema,
            index,
            index_name,
            hl_spec,
            force_scoring,
            fast_field_cache,
        );
    }

    if let Some(filter_q_raw) = obj.get("filter") {
        let compiled_filter =
            compile_es_query_with_cache(filter_q_raw, schema, index, fast_field_cache.cloned())?;
        let combined = BooleanQuery::new(vec![
            (Occur::Must, base_query.box_clone()),
            (Occur::Must, compiled_filter.query),
        ]);
        let doc_count = if force_scoring {
            searcher.search(&combined, &ScoringCollector(Count))?
        } else {
            searcher.search(&combined, &Count)?
        };
        let mut bucket = Map::new();
        bucket.insert("doc_count".into(), json!(doc_count));

        if let Some(sub_aggs) = obj
            .get("aggs")
            .or_else(|| obj.get("aggregations"))
            .and_then(|v| v.as_object())
        {
            let sub_out = execute_aggregations(
                sub_aggs,
                &combined,
                searcher,
                schema,
                index,
                index_name,
                hl_spec,
                force_scoring,
                fast_field_cache,
            )?;
            for (k, v) in sub_out {
                bucket.insert(k, v);
            }
        }
        return Ok(Value::Object(bucket));
    }

    if let Some(th) = obj.get("top_hits").and_then(|v| v.as_object()) {
        let size = th
            .get("size")
            .and_then(|v| v.as_u64())
            .unwrap_or(3)
            .min(100) as usize;
        let from = th.get("from").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
        let (sort_specs, has_explicit_sort) = match th.get("sort") {
            Some(s) => (SortSpec::parse_es_sort(s, schema)?, true),
            None => (vec![SortSpec::Score { desc: true }], false),
        };
        let source_filter = SourceFilter::from_es(th.get("_source"))?;
        let th_hl_req = match th.get("highlight") {
            Some(h) if !h.is_null() => Some(HighlightRequest::from_es_value(h)?),
            _ => None,
        };

        let (hits, total, max_score) = execute_single_index_hits(
            searcher,
            schema,
            index_name,
            base_query,
            from,
            size,
            true,
            false,
            force_scoring,
            &sort_specs,
            has_explicit_sort,
            None,
            &source_filter,
            th_hl_req.as_ref(),
            hl_spec,
            None,
            fast_field_cache,
        )?;

        let hits_json: Vec<Value> = hits.into_iter().map(|h| h.to_es_json()).collect();
        return Ok(json!({
            "hits": {
                "total": { "value": total, "relation": "eq" },
                "max_score": max_score,
                "hits": hits_json
            }
        }));
    }

    Err(AppError::Invalid("unsupported custom aggregation".into()))
}

// --- Calendar date_histogram & date_range ---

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
            Self::Hour => tz.local_ymd_hms_to_utc_ms(dt.year(), dt.month(), dt.day(), dt.hour(), 0, 0),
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

struct CalendarDateHistogramCollector {
    field: String,
    interval: CalendarInterval,
    tz: Arc<TimeZone>,
    force_scoring: bool,
    fast_field_cache: Option<Arc<FastFieldCache>>,
}

struct CalendarDateHistogramSegmentCollector {
    seg_reader: SegmentReader,
    field: String,
    fast_field_cache: Option<Arc<FastFieldCache>>,
    col: Option<Option<Column<DateTime>>>,
    interval: CalendarInterval,
    tz: Arc<TimeZone>,
    counts: BTreeMap<i64, u64>,
    doc_seen: Vec<i64>,
}

impl Collector for CalendarDateHistogramCollector {
    type Fruit = BTreeMap<i64, u64>;
    type Child = CalendarDateHistogramSegmentCollector;

    fn for_segment(
        &self,
        _segment_local_id: SegmentOrdinal,
        segment_reader: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(CalendarDateHistogramSegmentCollector {
            seg_reader: segment_reader.clone(),
            field: self.field.clone(),
            fast_field_cache: self.fast_field_cache.clone(),
            col: None,
            interval: self.interval,
            tz: Arc::clone(&self.tz),
            counts: BTreeMap::new(),
            doc_seen: Vec::with_capacity(4),
        })
    }

    fn requires_scoring(&self) -> bool {
        self.force_scoring
    }

    fn merge_fruits(&self, segment_fruits: Vec<Self::Fruit>) -> tantivy::Result<Self::Fruit> {
        let mut merged = BTreeMap::new();
        for fruit in segment_fruits {
            for (k, v) in fruit {
                *merged.entry(k).or_insert(0) += v;
            }
        }
        Ok(merged)
    }
}

impl SegmentCollector for CalendarDateHistogramSegmentCollector {
    type Fruit = BTreeMap<i64, u64>;

    fn collect(&mut self, doc: DocId, _score: Score) {
        let col_opt = self.col.get_or_insert_with(|| match &self.fast_field_cache {
            Some(c) => c.get_date(&self.seg_reader, &self.field),
            None => self.seg_reader.fast_fields().date(&self.field).ok(),
        });
        let Some(col) = col_opt.as_ref() else {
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
        self.counts
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_calendar_date_histogram(
    dh: &Map<String, Value>,
    outer: &Map<String, Value>,
    base_query: &dyn Query,
    searcher: &Searcher,
    schema: &CompiledSchema,
    index: &Index,
    index_name: &str,
    hl_spec: Option<&HighlightSpec>,
    force_scoring: bool,
    fast_field_cache: Option<&Arc<FastFieldCache>>,
) -> Result<Value> {
    let field = dh
        .get("field")
        .and_then(|v| v.as_str())
        .ok_or_else(|| AppError::Invalid("date_histogram requires 'field'".into()))?;
    if let Some(spec) = schema.field_spec(field) {
        if spec.kind != FieldKind::Date {
            return Err(AppError::Invalid(format!(
                "date_histogram field '{field}' must be mapped as date"
            )));
        }
    }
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

    let extended_bounds: Option<(i64, i64)> =
        if let Some(eb) = dh.get("extended_bounds").and_then(|v| v.as_object()) {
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

    let collector = CalendarDateHistogramCollector {
        field: field.to_string(),
        interval,
        tz: Arc::clone(&tz),
        force_scoring,
        fast_field_cache: fast_field_cache.cloned(),
    };
    let counts = searcher.search(base_query, &collector)?;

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

    let sub_aggs = outer
        .get("aggs")
        .or_else(|| outer.get("aggregations"))
        .and_then(|v| v.as_object());

    let mut out_buckets = Vec::with_capacity(bucket_entries.len());
    for (key_ms, doc_count) in bucket_entries {
        let mut b = Map::new();
        b.insert(
            "key_as_string".into(),
            Value::String(format_es_date(key_ms, &tz, format)?),
        );
        b.insert("key".into(), json!(key_ms));
        b.insert("doc_count".into(), json!(doc_count));

        if let Some(subs) = sub_aggs {
            if doc_count > 0 {
                if let Some(next_ms) = interval.next_bucket_ms(key_ms, &tz) {
                    let handle = schema
                        .field_handles
                        .get(field)
                        .copied()
                        .ok_or_else(|| AppError::Invalid(format!("unknown field '{field}'")))?;
                    let range_q = RangeQuery::new(
                        Bound::Included(tantivy::Term::from_field_date_for_search(
                            handle,
                            datetime_from_millis_clamped(key_ms),
                        )),
                        Bound::Excluded(tantivy::Term::from_field_date_for_search(
                            handle,
                            datetime_from_millis_clamped(next_ms),
                        )),
                    );
                    let combined = BooleanQuery::new(vec![
                        (Occur::Must, base_query.box_clone()),
                        (Occur::Must, Box::new(range_q)),
                    ]);
                    let sub_out = execute_aggregations(
                        subs,
                        &combined,
                        searcher,
                        schema,
                        index,
                        index_name,
                        hl_spec,
                        force_scoring,
                        fast_field_cache,
                    )?;
                    for (sk, sv) in sub_out {
                        b.insert(sk, sv);
                    }
                }
            }
        }
        out_buckets.push(Value::Object(b));
    }

    Ok(json!({ "buckets": out_buckets }))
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
    seg_reader: SegmentReader,
    field: String,
    fast_field_cache: Option<Arc<FastFieldCache>>,
    col: Option<Option<Column<DateTime>>>,
    ranges: Vec<DateRangeBound>,
    counts: Vec<u64>,
    matched: Vec<bool>,
}

impl Collector for DateRangeCollector {
    type Fruit = Vec<u64>;
    type Child = DateRangeSegmentCollector;

    fn for_segment(
        &self,
        _segment_local_id: SegmentOrdinal,
        segment_reader: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        let n = self.ranges.len();
        Ok(DateRangeSegmentCollector {
            seg_reader: segment_reader.clone(),
            field: self.field.clone(),
            fast_field_cache: self.fast_field_cache.clone(),
            col: None,
            ranges: self.ranges.clone(),
            counts: vec![0; n],
            matched: vec![false; n],
        })
    }

    fn requires_scoring(&self) -> bool {
        self.force_scoring
    }

    fn merge_fruits(&self, segment_fruits: Vec<Self::Fruit>) -> tantivy::Result<Self::Fruit> {
        let mut merged = vec![0u64; self.ranges.len()];
        for fruit in segment_fruits {
            for (i, c) in fruit.into_iter().enumerate() {
                merged[i] += c;
            }
        }
        Ok(merged)
    }
}

impl SegmentCollector for DateRangeSegmentCollector {
    type Fruit = Vec<u64>;

    fn collect(&mut self, doc: DocId, _score: Score) {
        let col_opt = self.col.get_or_insert_with(|| match &self.fast_field_cache {
            Some(c) => c.get_date(&self.seg_reader, &self.field),
            None => self.seg_reader.fast_fields().date(&self.field).ok(),
        });
        let Some(col) = col_opt.as_ref() else {
            return;
        };
        self.matched.fill(false);
        for dt in col.values_for_doc(doc) {
            let ms = dt.into_timestamp_millis();
            for (i, r) in self.ranges.iter().enumerate() {
                if !self.matched[i]
                    && r.from_ms.map_or(true, |f| ms >= f)
                    && r.to_ms.map_or(true, |t| ms < t)
                {
                    self.matched[i] = true;
                }
            }
        }
        for (i, &m) in self.matched.iter().enumerate() {
            if m {
                self.counts[i] += 1;
            }
        }
    }

    fn harvest(self) -> Self::Fruit {
        self.counts
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_date_range(
    dr: &Map<String, Value>,
    outer: &Map<String, Value>,
    base_query: &dyn Query,
    searcher: &Searcher,
    schema: &CompiledSchema,
    index: &Index,
    index_name: &str,
    hl_spec: Option<&HighlightSpec>,
    force_scoring: bool,
    fast_field_cache: Option<&Arc<FastFieldCache>>,
) -> Result<Value> {
    let field = dr
        .get("field")
        .and_then(|v| v.as_str())
        .ok_or_else(|| AppError::Invalid("date_range requires 'field'".into()))?;
    if let Some(spec) = schema.field_spec(field) {
        if spec.kind != FieldKind::Date {
            return Err(AppError::Invalid(format!(
                "date_range field '{field}' must be mapped as date"
            )));
        }
    }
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
        let obj = r
            .as_object()
            .ok_or_else(|| AppError::Invalid(format!("date_range ranges[{i}] must be an object")))?;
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
        let key = match obj.get("key").and_then(|v| v.as_str()).filter(|s| !s.is_empty()) {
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

    // Sort ranges like ES: by `from` (None = -inf first), then `to` (None = +inf last).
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

    let collector = DateRangeCollector {
        field: field.to_string(),
        ranges: ranges.clone(),
        force_scoring,
        fast_field_cache: fast_field_cache.cloned(),
    };
    let counts = searcher.search(base_query, &collector)?;

    let sub_aggs = outer
        .get("aggs")
        .or_else(|| outer.get("aggregations"))
        .and_then(|v| v.as_object());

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

        if let Some(subs) = sub_aggs {
            if doc_count > 0 {
                if let Some(&handle) = schema.field_handles.get(field) {
                    let lower = match r.from_ms {
                        Some(ms) => Bound::Included(tantivy::Term::from_field_date_for_search(
                            handle,
                            datetime_from_millis_clamped(ms),
                        )),
                        None => Bound::Unbounded,
                    };
                    let upper = match r.to_ms {
                        Some(ms) => Bound::Excluded(tantivy::Term::from_field_date_for_search(
                            handle,
                            datetime_from_millis_clamped(ms),
                        )),
                        None => Bound::Unbounded,
                    };
                    let range_q = RangeQuery::new(lower, upper);
                    let combined = BooleanQuery::new(vec![
                        (Occur::Must, base_query.box_clone()),
                        (Occur::Must, Box::new(range_q)),
                    ]);
                    let sub_out = execute_aggregations(
                        subs,
                        &combined,
                        searcher,
                        schema,
                        index,
                        index_name,
                        hl_spec,
                        force_scoring,
                        fast_field_cache,
                    )?;
                    for (sk, sv) in sub_out {
                        b.insert(sk, sv);
                    }
                }
            }
        }
        out_buckets.push(Value::Object(b));
    }

    Ok(json!({ "buckets": out_buckets }))
}

fn normalize_native_agg(def: &Value) -> Result<Value> {
    let mut obj = def
        .as_object()
        .cloned()
        .ok_or_else(|| AppError::Invalid("aggregation must be an object".into()))?;

    // For nested date_histogram inside a native agg (e.g. terms -> date_histogram),
    // translate calendar_interval values to fixed_interval.
    if let Some(dh) = obj.get_mut("date_histogram").and_then(|v| v.as_object_mut()) {
        if let Some(cal) = dh
            .get("calendar_interval")
            .and_then(|v| v.as_str())
            .map(str::to_string)
        {
            let fixed = match cal.trim() {
                "1s" | "second" => Some("1s"),
                "1m" | "minute" => Some("1m"),
                "1h" | "hour" => Some("1h"),
                "1d" | "day" => Some("1d"),
                "1w" | "week" => Some("7d"),
                "1M" | "month" => Some("30d"),
                "1q" | "quarter" => Some("90d"),
                "1y" | "year" => Some("365d"),
                _ => None,
            };
            if let Some(f) = fixed {
                dh.remove("calendar_interval");
                dh.insert("fixed_interval".into(), Value::String(f.to_string()));
            }
        }
    }

    for key in ["aggs", "aggregations"] {
        if let Some(subs) = obj.get(key).and_then(|v| v.as_object()).cloned() {
            let mut normalized_subs = Map::new();
            for (sub_name, sub_def) in subs {
                normalized_subs.insert(sub_name, normalize_native_agg(&sub_def)?);
            }
            obj.insert(key.into(), Value::Object(normalized_subs));
        }
    }

    Ok(Value::Object(obj))
}

fn format_tantivy_agg_result(res: AggregationResult) -> Value {
    match res {
        AggregationResult::MetricResult(metric) => match metric {
            MetricResult::Count(m) => json!({ "value": m.value.unwrap_or(0.0) as u64 }),
            MetricResult::Average(m) => json!({ "value": m.value }),
            MetricResult::Sum(m) => json!({ "value": m.value }),
            MetricResult::Min(m) => json!({ "value": m.value }),
            MetricResult::Max(m) => json!({ "value": m.value }),
            MetricResult::Stats(s) => json!({
                "count": s.count,
                "min": s.min,
                "max": s.max,
                "avg": s.avg,
                "sum": s.sum
            }),
            MetricResult::ExtendedStats(s) => serde_json::to_value(s).unwrap_or(Value::Null),
            MetricResult::Percentiles(p) => serde_json::to_value(p).unwrap_or(Value::Null),
            MetricResult::Cardinality(c) => json!({ "value": c.value.unwrap_or(0.0) as u64 }),
            MetricResult::TopHits(t) => serde_json::to_value(t).unwrap_or(Value::Null),
        },
        AggregationResult::BucketResult(bucket) => match bucket {
            BucketResult::Terms {
                buckets,
                sum_other_doc_count,
                doc_count_error_upper_bound,
            } => {
                let items: Vec<Value> = buckets
                    .into_iter()
                    .map(|b| {
                        let mut m = Map::new();
                        m.insert("key".into(), key_to_json(b.key));
                        m.insert("doc_count".into(), json!(b.doc_count));
                        for (sub_k, sub_v) in b.sub_aggregation.0 {
                            m.insert(sub_k, format_tantivy_agg_result(sub_v));
                        }
                        Value::Object(m)
                    })
                    .collect();
                json!({
                    "doc_count_error_upper_bound": doc_count_error_upper_bound.unwrap_or(0),
                    "sum_other_doc_count": sum_other_doc_count,
                    "buckets": items
                })
            }
            BucketResult::Range { buckets } => format_range_buckets(buckets),
            BucketResult::Histogram { buckets } => format_range_buckets(buckets),
            BucketResult::Composite {
                buckets,
                after_key,
            } => {
                let mut m = Map::new();
                if !after_key.is_empty() {
                    m.insert(
                        "after_key".into(),
                        serde_json::to_value(after_key).unwrap_or(Value::Null),
                    );
                }
                let items: Vec<Value> = buckets
                    .into_iter()
                    .map(|b| serde_json::to_value(b).unwrap_or(Value::Null))
                    .collect();
                m.insert("buckets".into(), Value::Array(items));
                Value::Object(m)
            }
            other => serde_json::to_value(other).unwrap_or(Value::Null),
        },
    }
}

fn format_range_buckets<T: serde::Serialize>(buckets: BucketEntries<T>) -> Value {
    match buckets {
        BucketEntries::Vec(v) => json!({ "buckets": v }),
        BucketEntries::HashMap(m) => {
            let ordered: BTreeMap<_, _> = m.into_iter().collect();
            json!({ "buckets": ordered })
        }
    }
}

fn key_to_json(key: tantivy::aggregation::Key) -> Value {
    match key {
        tantivy::aggregation::Key::Str(s) => Value::String(s),
        tantivy::aggregation::Key::I64(n) => json!(n),
        tantivy::aggregation::Key::U64(n) => json!(n),
        tantivy::aggregation::Key::F64(f) => json!(f),
    }
}

// --- Multi-Index Aggregation Merging ---

/// Merge ES-formatted aggregation maps produced across multiple indexes/aliases.
pub fn merge_multi_index_aggs(
    per_index: Vec<Map<String, Value>>,
    aggs_raw: &Map<String, Value>,
) -> Map<String, Value> {
    if per_index.is_empty() {
        return Map::new();
    }
    if per_index.len() == 1 {
        return per_index.into_iter().next().unwrap();
    }

    let mut out = Map::new();
    for (name, def) in aggs_raw {
        let Some(def_obj) = def.as_object() else {
            continue;
        };
        let vals: Vec<&Value> = per_index.iter().filter_map(|m| m.get(name)).collect();
        if vals.is_empty() {
            continue;
        }
        let merged = merge_single_agg(def_obj, &vals);
        out.insert(name.clone(), merged);
    }
    out
}

fn merge_single_agg(def_obj: &Map<String, Value>, vals: &[&Value]) -> Value {
    if def_obj.contains_key("terms") {
        let size = def_obj
            .get("terms")
            .and_then(|v| v.get("size"))
            .and_then(|v| v.as_u64())
            .unwrap_or(10) as usize;
        let mut counts: HashMap<String, (Value, u64)> = HashMap::new();
        let mut sum_other = 0u64;
        for v in vals {
            sum_other += v
                .get("sum_other_doc_count")
                .and_then(|x| x.as_u64())
                .unwrap_or(0);
            if let Some(buckets) = v.get("buckets").and_then(|x| x.as_array()) {
                for b in buckets {
                    if let (Some(k), Some(c)) = (b.get("key"), b.get("doc_count").and_then(|x| x.as_u64())) {
                        let ks = k.to_string();
                        counts
                            .entry(ks)
                            .and_modify(|e| e.1 += c)
                            .or_insert_with(|| (k.clone(), c));
                    }
                }
            }
        }
        let mut sorted: Vec<(Value, u64)> = counts.into_values().collect();
        sorted.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.to_string().cmp(&b.0.to_string())));
        if sorted.len() > size {
            for (_, c) in &sorted[size..] {
                sum_other += *c;
            }
            sorted.truncate(size);
        }
        let buckets: Vec<Value> = sorted
            .into_iter()
            .map(|(k, c)| json!({ "key": k, "doc_count": c }))
            .collect();
        return json!({
            "doc_count_error_upper_bound": 0,
            "sum_other_doc_count": sum_other,
            "buckets": buckets
        });
    }

    if def_obj.contains_key("date_histogram") {
        let mut by_key: BTreeMap<i64, (String, u64)> = BTreeMap::new();
        for v in vals {
            if let Some(buckets) = v.get("buckets").and_then(|x| x.as_array()) {
                for b in buckets {
                    if let (Some(k), Some(c)) = (
                        b.get("key").and_then(|x| x.as_i64()),
                        b.get("doc_count").and_then(|x| x.as_u64()),
                    ) {
                        let ks = b
                            .get("key_as_string")
                            .and_then(|x| x.as_str())
                            .unwrap_or("")
                            .to_string();
                        by_key
                            .entry(k)
                            .and_modify(|e| e.1 += c)
                            .or_insert((ks, c));
                    }
                }
            }
        }
        let buckets: Vec<Value> = by_key
            .into_iter()
            .map(|(k, (ks, c))| {
                json!({ "key_as_string": ks, "key": k, "doc_count": c })
            })
            .collect();
        return json!({ "buckets": buckets });
    }

    if def_obj.contains_key("date_range") {
        let mut merged_buckets: Vec<Map<String, Value>> = Vec::new();
        for (idx, v) in vals.iter().enumerate() {
            if let Some(buckets) = v.get("buckets").and_then(|x| x.as_array()) {
                if idx == 0 {
                    for b in buckets {
                        if let Some(m) = b.as_object() {
                            merged_buckets.push(m.clone());
                        }
                    }
                } else {
                    for (bi, b) in buckets.iter().enumerate() {
                        if let (Some(dst), Some(c)) = (
                            merged_buckets.get_mut(bi),
                            b.get("doc_count").and_then(|x| x.as_u64()),
                        ) {
                            let prev = dst.get("doc_count").and_then(|x| x.as_u64()).unwrap_or(0);
                            dst.insert("doc_count".into(), json!(prev + c));
                        }
                    }
                }
            }
        }
        return json!({
            "buckets": merged_buckets.into_iter().map(Value::Object).collect::<Vec<_>>()
        });
    }

    if def_obj.contains_key("value_count") || def_obj.contains_key("cardinality") {
        let total: u64 = vals
            .iter()
            .filter_map(|v| v.get("value").and_then(|x| x.as_u64()))
            .sum();
        return json!({ "value": total });
    }

    if def_obj.contains_key("sum") {
        let total: f64 = vals
            .iter()
            .filter_map(|v| v.get("value").and_then(|x| x.as_f64()))
            .sum();
        return json!({ "value": total });
    }

    if def_obj.contains_key("min") {
        let min_v = vals
            .iter()
            .filter_map(|v| v.get("value").and_then(|x| x.as_f64()))
            .reduce(f64::min);
        return json!({ "value": min_v });
    }

    if def_obj.contains_key("max") {
        let max_v = vals
            .iter()
            .filter_map(|v| v.get("value").and_then(|x| x.as_f64()))
            .reduce(f64::max);
        return json!({ "value": max_v });
    }

    if def_obj.contains_key("filter") {
        let doc_count: u64 = vals
            .iter()
            .filter_map(|v| v.get("doc_count").and_then(|x| x.as_u64()))
            .sum();
        let mut out = Map::new();
        out.insert("doc_count".into(), json!(doc_count));
        if let Some(subs) = def_obj
            .get("aggs")
            .or_else(|| def_obj.get("aggregations"))
            .and_then(|v| v.as_object())
        {
            let sub_maps: Vec<Map<String, Value>> = vals
                .iter()
                .filter_map(|v| v.as_object().cloned())
                .collect();
            let merged_subs = merge_multi_index_aggs(sub_maps, subs);
            for (k, v) in merged_subs {
                out.insert(k, v);
            }
        }
        return Value::Object(out);
    }

    vals[0].clone()
}

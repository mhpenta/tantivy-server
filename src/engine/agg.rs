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
use tantivy::columnar::{Cardinality, Column, StrColumn};
use tantivy::query::{BooleanQuery, Occur, Query, RangeQuery, TermQuery};
use tantivy::schema::IndexRecordOption;
use tantivy::{
    DateTime, DocAddress, DocId, Index, Score, Searcher, SegmentOrdinal, SegmentReader,
    TantivyDocument, TantivyError, Term,
};

use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::highlight::HighlightRequest;
use crate::engine::query::{compile_es_query_with_cache, HighlightSpec};
use crate::engine::schema::{
    datetime_from_millis_clamped, value_as_f64, CompiledSchema, FieldKind,
};
use crate::engine::search::{
    execute_single_index_hits, ScoringCollector, SortSpec, SourceFilter,
};
use crate::engine::tz::{format_es_date, TimeZone};
use crate::error::{AppError, Result};

const MAX_DATE_BUCKETS: usize = 10_000;
const MAX_DATE_RANGES: usize = 100;
const MAX_STORED_AGG_DOCS: usize = 500_000;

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
    let (out, _) = execute_aggregations_inner(
        aggs_raw,
        base_query,
        searcher,
        schema,
        index,
        index_name,
        hl_spec,
        force_scoring,
        fast_field_cache,
        false,
    )?;
    Ok(out)
}

/// Execute aggregations AND return the total document count for `base_query` in a single
/// search pass whenever possible (used when `size == 0` and `track_total_hits == true`).
#[allow(clippy::too_many_arguments)]
pub fn execute_aggregations_with_count(
    aggs_raw: &Map<String, Value>,
    base_query: &dyn Query,
    searcher: &Searcher,
    schema: &CompiledSchema,
    index: &Index,
    index_name: &str,
    hl_spec: Option<&HighlightSpec>,
    force_scoring: bool,
    fast_field_cache: Option<&Arc<FastFieldCache>>,
    track_total_hits: bool,
) -> Result<(Map<String, Value>, u64)> {
    let (out, counted) = execute_aggregations_inner(
        aggs_raw,
        base_query,
        searcher,
        schema,
        index,
        index_name,
        hl_spec,
        force_scoring,
        fast_field_cache,
        track_total_hits,
    )?;
    let total = if !track_total_hits {
        0
    } else if let Some(c) = counted {
        c
    } else if force_scoring {
        searcher.search(base_query, &ScoringCollector(Count))? as u64
    } else {
        searcher.search(base_query, &Count)? as u64
    };
    Ok((out, total))
}

#[allow(clippy::too_many_arguments)]
fn execute_aggregations_inner(
    aggs_raw: &Map<String, Value>,
    base_query: &dyn Query,
    searcher: &Searcher,
    schema: &CompiledSchema,
    index: &Index,
    index_name: &str,
    hl_spec: Option<&HighlightSpec>,
    force_scoring: bool,
    fast_field_cache: Option<&Arc<FastFieldCache>>,
    need_count: bool,
) -> Result<(Map<String, Value>, Option<u64>)> {
    let mut fast_terms_aggs: Vec<(&String, &Value)> = Vec::new();
    let mut stored_fallback_aggs: Vec<(&String, &Value)> = Vec::new();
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
        } else if can_use_fast_terms_collector(obj, schema) {
            fast_terms_aggs.push((name, def));
        } else if needs_stored_fallback(obj, schema) {
            stored_fallback_aggs.push((name, def));
        } else if is_native_agg_object(obj) {
            native_aggs_json.insert(name.clone(), normalize_native_agg(def)?);
        } else {
            return Err(AppError::Invalid(format!(
                "unsupported aggregation '{name}'"
            )));
        }
    }

    let mut out = Map::new();
    let mut counted_total: Option<u64> = None;

    // 1. Run cached fast-field `terms` aggregations (avoids Tantivy's uncached column opens
    //    and counts `total_matches` in the same pass).
    for (name, def) in fast_terms_aggs {
        let (val, total) = execute_fast_terms_agg(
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
        counted_total.get_or_insert(total);
        out.insert(name.clone(), val);
    }

    // 2. Run native Tantivy aggregations in a single fast-field pass (combined with Count if needed).
    if !native_aggs_json.is_empty() {
        let tantivy_aggs: Aggregations =
            serde_json::from_value(Value::Object(native_aggs_json)).map_err(|e| {
                AppError::Invalid(format!("invalid aggregation definition: {e}"))
            })?;
        let collector = AggregationCollector::from_aggs(tantivy_aggs, Default::default());
        let agg_res = if need_count && counted_total.is_none() {
            let (cnt, res) = if force_scoring {
                searcher.search(base_query, &ScoringCollector((Count, collector)))
            } else {
                searcher.search(base_query, &(Count, collector))
            }
            .map_err(|e| match e {
                TantivyError::InvalidArgument(msg) => AppError::Invalid(msg),
                other => AppError::from(other),
            })?;
            counted_total = Some(cnt as u64);
            res
        } else {
            if force_scoring {
                searcher.search(base_query, &ScoringCollector(collector))
            } else {
                searcher.search(base_query, &collector)
            }
            .map_err(|e| match e {
                TantivyError::InvalidArgument(msg) => AppError::Invalid(msg),
                other => AppError::from(other),
            })?
        };
        for (name, res) in agg_res.0 {
            out.insert(name, format_tantivy_agg_result(res));
        }
    }

    // 3. Run stored-`_source` fallback aggregations for fields without fast fields (e.g. `fid`
    //    with `doc_values: false`) in a single stored-doc pass.
    if !stored_fallback_aggs.is_empty() {
        let (fallback_out, total) = execute_stored_fallback_aggs(
            &stored_fallback_aggs,
            base_query,
            searcher,
            schema,
            index,
            index_name,
            hl_spec,
            force_scoring,
            fast_field_cache,
        )?;
        counted_total.get_or_insert(total);
        for (k, v) in fallback_out {
            out.insert(k, v);
        }
    }

    // 4. Run custom aggregations (`filter`, `top_hits`, calendar `date_histogram`, `date_range`).
    for (name, def) in custom_aggs {
        let (val, maybe_total) = execute_custom_agg(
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
        if let Some(t) = maybe_total {
            counted_total.get_or_insert(t);
        }
        out.insert(name.clone(), val);
    }

    Ok((out, counted_total))
}

fn is_tantivy_fast_field(schema: &CompiledSchema, field: &str) -> bool {
    let Some(handle) = schema.field_handle(field) else {
        return false;
    };
    schema.tantivy_schema.get_field_entry(handle).is_fast()
}

fn agg_target_field(obj: &Map<String, Value>) -> Option<(&'static str, &str)> {
    for kind in [
        "terms",
        "cardinality",
        "value_count",
        "min",
        "max",
        "avg",
        "sum",
        "stats",
        "extended_stats",
        "percentiles",
        "range",
        "histogram",
    ] {
        if let Some(f) = obj
            .get(kind)
            .and_then(|v| v.as_object())
            .and_then(|o| o.get("field"))
            .and_then(|v| v.as_str())
        {
            return Some((kind, f));
        }
    }
    None
}

fn sub_aggs_require_custom_execution(obj: &Map<String, Value>, schema: &CompiledSchema) -> bool {
    let Some(subs) = obj
        .get("aggs")
        .or_else(|| obj.get("aggregations"))
        .and_then(|v| v.as_object())
    else {
        return false;
    };
    for def in subs.values() {
        let Some(sub_obj) = def.as_object() else {
            continue;
        };
        if sub_obj.contains_key("filter")
            || sub_obj.contains_key("top_hits")
            || sub_obj.contains_key("date_range")
            || is_calendar_date_histogram(sub_obj)
            || needs_stored_fallback(sub_obj, schema)
            || sub_aggs_require_custom_execution(sub_obj, schema)
        {
            return true;
        }
    }
    false
}

fn can_use_fast_terms_collector(obj: &Map<String, Value>, schema: &CompiledSchema) -> bool {
    let Some(terms_obj) = obj.get("terms").and_then(|v| v.as_object()) else {
        return false;
    };
    let Some(field) = terms_obj.get("field").and_then(|v| v.as_str()) else {
        return false;
    };
    if !is_tantivy_fast_field(schema, field) {
        return false;
    }
    let Some(spec) = schema.field_spec(field) else {
        return false;
    };
    if !matches!(spec.kind, FieldKind::I64 | FieldKind::Keyword) {
        return false;
    }
    // Defer exotic ES terms options to Tantivy's native collector unless sub-aggs require custom execution.
    for k in terms_obj.keys() {
        if !matches!(k.as_str(), "field" | "size" | "min_doc_count" | "order") {
            return false;
        }
    }
    if let Some(order_obj) = terms_obj.get("order").and_then(|v| v.as_object()) {
        if order_obj.len() != 1
            || !order_obj
                .keys()
                .all(|k| k == "_count" || k == "_key")
        {
            return false;
        }
    }
    // If there are sub-aggs that are ALL pure native fast-field aggs, Tantivy's native
    // collector handles them in one pass; if there are NO sub-aggs OR sub-aggs need
    // custom/non-fast execution, our FastTermsCollector is both faster and more capable.
    let has_subs = obj
        .get("aggs")
        .or_else(|| obj.get("aggregations"))
        .and_then(|v| v.as_object())
        .map_or(false, |m| !m.is_empty());
    !has_subs || sub_aggs_require_custom_execution(obj, schema)
}

fn needs_stored_fallback(obj: &Map<String, Value>, schema: &CompiledSchema) -> bool {
    let Some((kind, field)) = agg_target_field(obj) else {
        return false;
    };
    if !matches!(
        kind,
        "terms" | "cardinality" | "value_count" | "min" | "max" | "avg" | "sum" | "stats"
    ) {
        return false;
    }
    !is_tantivy_fast_field(schema, field)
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
) -> Result<(Value, Option<u64>)> {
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
        return Ok((Value::Object(bucket), None));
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
        return Ok((
            json!({
                "hits": {
                    "total": { "value": total, "relation": "eq" },
                    "max_score": max_score,
                    "hits": hits_json
                }
            }),
            Some(total),
        ));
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
            seg_reader: segment_reader.clone(),
            field: self.field.clone(),
            fast_field_cache: self.fast_field_cache.clone(),
            col: None,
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

    fn merge_fruits(&self, segment_fruits: Vec<Self::Fruit>) -> tantivy::Result<Self::Fruit> {
        let mut merged = BTreeMap::new();
        let mut total = 0u64;
        for (fruit, seg_total) in segment_fruits {
            total += seg_total;
            for (k, v) in fruit {
                *merged.entry(k).or_insert(0) += v;
            }
        }
        Ok((merged, total))
    }
}

impl SegmentCollector for CalendarDateHistogramSegmentCollector {
    type Fruit = (BTreeMap<i64, u64>, u64);

    fn collect(&mut self, doc: DocId, _score: Score) {
        self.total_matches += 1;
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
        (self.counts, self.total_matches)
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
) -> Result<(Value, Option<u64>)> {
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
    let (counts, total_matches) = searcher.search(base_query, &collector)?;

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

    Ok((json!({ "buckets": out_buckets }), Some(total_matches)))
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
    total_matches: u64,
    matched: Vec<bool>,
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
            seg_reader: segment_reader.clone(),
            field: self.field.clone(),
            fast_field_cache: self.fast_field_cache.clone(),
            col: None,
            ranges: self.ranges.clone(),
            counts: vec![0; n],
            total_matches: 0,
            matched: vec![false; n],
        })
    }

    fn requires_scoring(&self) -> bool {
        self.force_scoring
    }

    fn merge_fruits(&self, segment_fruits: Vec<Self::Fruit>) -> tantivy::Result<Self::Fruit> {
        let mut merged = vec![0u64; self.ranges.len()];
        let mut total = 0u64;
        for (fruit, seg_total) in segment_fruits {
            total += seg_total;
            for (i, c) in fruit.into_iter().enumerate() {
                merged[i] += c;
            }
        }
        Ok((merged, total))
    }
}

impl SegmentCollector for DateRangeSegmentCollector {
    type Fruit = (Vec<u64>, u64);

    fn collect(&mut self, doc: DocId, _score: Score) {
        self.total_matches += 1;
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
        (self.counts, self.total_matches)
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
) -> Result<(Value, Option<u64>)> {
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

    // Sort ranges like ES/blevecloud: by `from` (None = -inf first), then `to` (None = +inf last).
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
    let (counts, total_matches) = searcher.search(base_query, &collector)?;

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

    Ok((json!({ "buckets": out_buckets }), Some(total_matches)))
}

// --- Cached Fast-Field `terms` Collectors (`I64` & `Keyword`) ---

struct FastTermsI64Collector {
    field: String,
    force_scoring: bool,
    fast_field_cache: Option<Arc<FastFieldCache>>,
}

struct FastTermsI64SegmentCollector {
    seg_reader: SegmentReader,
    field: String,
    fast_field_cache: Option<Arc<FastFieldCache>>,
    col: Option<Option<Column<i64>>>,
    is_full: bool,
    counts: HashMap<i64, u64>,
    total_matches: u64,
    val_buf: Vec<Option<i64>>,
    doc_seen: Vec<i64>,
}

impl FastTermsI64SegmentCollector {
    #[inline]
    fn ensure_col(&mut self) -> Option<&Column<i64>> {
        if self.col.is_none() {
            let opened = match &self.fast_field_cache {
                Some(c) => c.get_i64(&self.seg_reader, &self.field),
                None => self.seg_reader.fast_fields().i64(&self.field).ok(),
            };
            self.is_full = opened
                .as_ref()
                .map_or(false, |c| c.get_cardinality() == Cardinality::Full);
            self.col = Some(opened);
        }
        self.col.as_ref().unwrap().as_ref()
    }
}

impl Collector for FastTermsI64Collector {
    type Fruit = (HashMap<i64, u64>, u64);
    type Child = FastTermsI64SegmentCollector;

    fn for_segment(
        &self,
        _segment_local_id: SegmentOrdinal,
        segment_reader: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(FastTermsI64SegmentCollector {
            seg_reader: segment_reader.clone(),
            field: self.field.clone(),
            fast_field_cache: self.fast_field_cache.clone(),
            col: None,
            is_full: false,
            counts: HashMap::new(),
            total_matches: 0,
            val_buf: Vec::with_capacity(64),
            doc_seen: Vec::with_capacity(4),
        })
    }

    fn requires_scoring(&self) -> bool {
        self.force_scoring
    }

    fn merge_fruits(&self, segment_fruits: Vec<Self::Fruit>) -> tantivy::Result<Self::Fruit> {
        let mut merged: HashMap<i64, u64> = HashMap::new();
        let mut total = 0u64;
        for (seg_counts, seg_total) in segment_fruits {
            total += seg_total;
            for (k, c) in seg_counts {
                *merged.entry(k).or_insert(0) += c;
            }
        }
        Ok((merged, total))
    }
}

impl SegmentCollector for FastTermsI64SegmentCollector {
    type Fruit = (HashMap<i64, u64>, u64);

    #[inline]
    fn collect(&mut self, doc: DocId, _score: Score) {
        self.total_matches += 1;
        if self.col.is_none() {
            let _ = self.ensure_col();
        }
        let Some(col) = self.col.as_ref().and_then(|o| o.as_ref()) else {
            return;
        };
        if self.is_full {
            if let Some(v) = col.first(doc) {
                *self.counts.entry(v).or_insert(0) += 1;
            }
            return;
        }
        self.doc_seen.clear();
        for v in col.values_for_doc(doc) {
            if !self.doc_seen.contains(&v) {
                self.doc_seen.push(v);
                *self.counts.entry(v).or_insert(0) += 1;
            }
        }
    }

    fn collect_block(&mut self, docs: &[DocId]) {
        if docs.is_empty() {
            return;
        }
        self.total_matches += docs.len() as u64;
        if self.col.is_none() {
            let _ = self.ensure_col();
        }
        let Some(col) = self.col.as_ref().and_then(|o| o.as_ref()) else {
            return;
        };
        if self.is_full {
            self.val_buf.resize(docs.len(), None);
            col.first_vals(docs, &mut self.val_buf);
            for opt in &self.val_buf {
                if let Some(v) = *opt {
                    *self.counts.entry(v).or_insert(0) += 1;
                }
            }
            return;
        }
        for &doc in docs {
            self.doc_seen.clear();
            for v in col.values_for_doc(doc) {
                if !self.doc_seen.contains(&v) {
                    self.doc_seen.push(v);
                    *self.counts.entry(v).or_insert(0) += 1;
                }
            }
        }
    }

    fn harvest(self) -> Self::Fruit {
        (self.counts, self.total_matches)
    }
}

struct FastTermsStrCollector {
    field: String,
    force_scoring: bool,
    fast_field_cache: Option<Arc<FastFieldCache>>,
}

struct FastTermsStrSegmentCollector {
    seg_reader: SegmentReader,
    field: String,
    fast_field_cache: Option<Arc<FastFieldCache>>,
    col: Option<Option<StrColumn>>,
    ord_counts: HashMap<u64, u64>,
    total_matches: u64,
    doc_seen: Vec<u64>,
}

impl FastTermsStrSegmentCollector {
    #[inline]
    fn ensure_col(&mut self) -> Option<&StrColumn> {
        if self.col.is_none() {
            let opened = match &self.fast_field_cache {
                Some(c) => c.get_str(&self.seg_reader, &self.field).ok().flatten(),
                None => self.seg_reader.fast_fields().str(&self.field).ok().flatten(),
            };
            self.col = Some(opened);
        }
        self.col.as_ref().unwrap().as_ref()
    }
}

impl Collector for FastTermsStrCollector {
    type Fruit = (HashMap<String, u64>, u64);
    type Child = FastTermsStrSegmentCollector;

    fn for_segment(
        &self,
        _segment_local_id: SegmentOrdinal,
        segment_reader: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(FastTermsStrSegmentCollector {
            seg_reader: segment_reader.clone(),
            field: self.field.clone(),
            fast_field_cache: self.fast_field_cache.clone(),
            col: None,
            ord_counts: HashMap::new(),
            total_matches: 0,
            doc_seen: Vec::with_capacity(4),
        })
    }

    fn requires_scoring(&self) -> bool {
        self.force_scoring
    }

    fn merge_fruits(&self, segment_fruits: Vec<Self::Fruit>) -> tantivy::Result<Self::Fruit> {
        let mut merged: HashMap<String, u64> = HashMap::new();
        let mut total = 0u64;
        for (seg_counts, seg_total) in segment_fruits {
            total += seg_total;
            for (k, c) in seg_counts {
                *merged.entry(k).or_insert(0) += c;
            }
        }
        Ok((merged, total))
    }
}

impl SegmentCollector for FastTermsStrSegmentCollector {
    type Fruit = (HashMap<String, u64>, u64);

    #[inline]
    fn collect(&mut self, doc: DocId, _score: Score) {
        self.total_matches += 1;
        if self.col.is_none() {
            let _ = self.ensure_col();
        }
        let Some(col) = self.col.as_ref().and_then(|o| o.as_ref()) else {
            return;
        };
        self.doc_seen.clear();
        for ord in col.term_ords(doc) {
            if !self.doc_seen.contains(&ord) {
                self.doc_seen.push(ord);
                *self.ord_counts.entry(ord).or_insert(0) += 1;
            }
        }
    }

    fn collect_block(&mut self, docs: &[DocId]) {
        if docs.is_empty() {
            return;
        }
        self.total_matches += docs.len() as u64;
        if self.col.is_none() {
            let _ = self.ensure_col();
        }
        let Some(col) = self.col.as_ref().and_then(|o| o.as_ref()) else {
            return;
        };
        for &doc in docs {
            self.doc_seen.clear();
            for ord in col.term_ords(doc) {
                if !self.doc_seen.contains(&ord) {
                    self.doc_seen.push(ord);
                    *self.ord_counts.entry(ord).or_insert(0) += 1;
                }
            }
        }
    }

    fn harvest(self) -> Self::Fruit {
        let mut str_counts = HashMap::with_capacity(self.ord_counts.len());
        if let Some(Some(col)) = self.col {
            let mut buf = String::new();
            for (ord, cnt) in self.ord_counts {
                buf.clear();
                if col.ord_to_str(ord, &mut buf).is_ok() {
                    str_counts.insert(buf.clone(), cnt);
                }
            }
        }
        (str_counts, self.total_matches)
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_fast_terms_agg(
    def: &Value,
    base_query: &dyn Query,
    searcher: &Searcher,
    schema: &CompiledSchema,
    index: &Index,
    index_name: &str,
    hl_spec: Option<&HighlightSpec>,
    force_scoring: bool,
    fast_field_cache: Option<&Arc<FastFieldCache>>,
) -> Result<(Value, u64)> {
    let obj = def
        .as_object()
        .ok_or_else(|| AppError::Invalid("terms aggregation must be an object".into()))?;
    let terms_obj = obj
        .get("terms")
        .and_then(|v| v.as_object())
        .ok_or_else(|| AppError::Invalid("terms definition must be an object".into()))?;
    let field = terms_obj
        .get("field")
        .and_then(|v| v.as_str())
        .ok_or_else(|| AppError::Invalid("terms requires 'field'".into()))?;
    let size = terms_obj
        .get("size")
        .and_then(|v| v.as_u64())
        .unwrap_or(10) as usize;
    let min_doc_count = terms_obj
        .get("min_doc_count")
        .and_then(|v| v.as_u64())
        .unwrap_or(1);
    let (order_by_key, order_desc) = parse_terms_order(terms_obj.get("order"));
    let spec = schema
        .field_spec(field)
        .ok_or_else(|| AppError::Invalid(format!("unknown field '{field}'")))?;
    let sub_aggs = obj
        .get("aggs")
        .or_else(|| obj.get("aggregations"))
        .and_then(|v| v.as_object())
        .filter(|m| !m.is_empty());

    match spec.kind {
        FieldKind::I64 => {
            let collector = FastTermsI64Collector {
                field: field.to_string(),
                force_scoring,
                fast_field_cache: fast_field_cache.cloned(),
            };
            let (counts, total_matches) = searcher.search(base_query, &collector)?;
            let mut entries: Vec<(i64, u64)> = counts
                .into_iter()
                .filter(|(_, c)| *c >= min_doc_count)
                .collect();
            entries.sort_by(|a, b| {
                if order_by_key {
                    let ord = a.0.cmp(&b.0);
                    if order_desc { ord.reverse() } else { ord }
                } else {
                    let ord = a.1.cmp(&b.1);
                    let ord = if order_desc { ord.reverse() } else { ord };
                    ord.then_with(|| a.0.cmp(&b.0))
                }
            });
            let mut sum_other = 0u64;
            if entries.len() > size {
                for (_, c) in &entries[size..] {
                    sum_other += *c;
                }
                entries.truncate(size);
            }
            let handle = schema.field_handle(field);
            let mut buckets = Vec::with_capacity(entries.len());
            for (k, c) in entries {
                let mut b = Map::new();
                b.insert("key".into(), json!(k));
                b.insert("doc_count".into(), json!(c));
                if let (Some(subs), Some(h)) = (sub_aggs, handle) {
                    let term_q = TermQuery::new(Term::from_field_i64(h, k), IndexRecordOption::Basic);
                    let combined = BooleanQuery::new(vec![
                        (Occur::Must, base_query.box_clone()),
                        (Occur::Must, Box::new(term_q)),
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
                buckets.push(Value::Object(b));
            }
            Ok((
                json!({
                    "doc_count_error_upper_bound": 0,
                    "sum_other_doc_count": sum_other,
                    "buckets": buckets
                }),
                total_matches,
            ))
        }
        FieldKind::Keyword => {
            let collector = FastTermsStrCollector {
                field: field.to_string(),
                force_scoring,
                fast_field_cache: fast_field_cache.cloned(),
            };
            let (counts, total_matches) = searcher.search(base_query, &collector)?;
            let mut entries: Vec<(String, u64)> = counts
                .into_iter()
                .filter(|(_, c)| *c >= min_doc_count)
                .collect();
            entries.sort_by(|a, b| {
                if order_by_key {
                    let ord = a.0.cmp(&b.0);
                    if order_desc { ord.reverse() } else { ord }
                } else {
                    let ord = a.1.cmp(&b.1);
                    let ord = if order_desc { ord.reverse() } else { ord };
                    ord.then_with(|| a.0.cmp(&b.0))
                }
            });
            let mut sum_other = 0u64;
            if entries.len() > size {
                for (_, c) in &entries[size..] {
                    sum_other += *c;
                }
                entries.truncate(size);
            }
            let handle = schema.field_handle(field);
            let mut buckets = Vec::with_capacity(entries.len());
            for (k, c) in entries {
                let mut b = Map::new();
                b.insert("key".into(), Value::String(k.clone()));
                b.insert("doc_count".into(), json!(c));
                if let (Some(subs), Some(h)) = (sub_aggs, handle) {
                    let term_q =
                        TermQuery::new(Term::from_field_text(h, &k), IndexRecordOption::Basic);
                    let combined = BooleanQuery::new(vec![
                        (Occur::Must, base_query.box_clone()),
                        (Occur::Must, Box::new(term_q)),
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
                buckets.push(Value::Object(b));
            }
            Ok((
                json!({
                    "doc_count_error_upper_bound": 0,
                    "sum_other_doc_count": sum_other,
                    "buckets": buckets
                }),
                total_matches,
            ))
        }
        _ => Err(AppError::Invalid(format!(
            "fast terms collector does not support field '{field}'"
        ))),
    }
}

fn parse_terms_order(raw: Option<&Value>) -> (bool, bool) {
    let Some(obj) = raw.and_then(|v| v.as_object()) else {
        return (false, true);
    };
    let Some((k, v)) = obj.iter().next() else {
        return (false, true);
    };
    let by_key = k == "_key";
    let desc = v
        .as_str()
        .map(|s| s.eq_ignore_ascii_case("desc"))
        .unwrap_or(!by_key);
    (by_key, desc)
}

// --- Stored `_source` fallback for non-fast fields (e.g. `fid` with `doc_values: false`) ---

struct DocAddressCollector {
    force_scoring: bool,
    max_docs: usize,
}

struct DocAddressSegmentCollector {
    seg_ord: SegmentOrdinal,
    addrs: Vec<DocAddress>,
    total: u64,
    max_docs: usize,
}

impl Collector for DocAddressCollector {
    type Fruit = (Vec<DocAddress>, u64);
    type Child = DocAddressSegmentCollector;

    fn for_segment(
        &self,
        segment_local_id: SegmentOrdinal,
        _segment_reader: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(DocAddressSegmentCollector {
            seg_ord: segment_local_id,
            addrs: Vec::new(),
            total: 0,
            max_docs: self.max_docs,
        })
    }

    fn requires_scoring(&self) -> bool {
        self.force_scoring
    }

    fn merge_fruits(&self, segment_fruits: Vec<Self::Fruit>) -> tantivy::Result<Self::Fruit> {
        let mut all = Vec::new();
        let mut total = 0u64;
        for (seg_addrs, seg_total) in segment_fruits {
            total += seg_total;
            if all.len() + seg_addrs.len() <= self.max_docs {
                all.extend(seg_addrs);
            }
        }
        Ok((all, total))
    }
}

impl SegmentCollector for DocAddressSegmentCollector {
    type Fruit = (Vec<DocAddress>, u64);

    fn collect(&mut self, doc: DocId, _score: Score) {
        self.total += 1;
        if self.addrs.len() < self.max_docs {
            self.addrs.push(DocAddress::new(self.seg_ord, doc));
        }
    }

    fn collect_block(&mut self, docs: &[DocId]) {
        self.total += docs.len() as u64;
        let rem = self.max_docs.saturating_sub(self.addrs.len());
        if rem > 0 {
            for &doc in docs.iter().take(rem) {
                self.addrs.push(DocAddress::new(self.seg_ord, doc));
            }
        }
    }

    fn harvest(self) -> Self::Fruit {
        (self.addrs, self.total)
    }
}

// Borrow strings and integers on a hit. Float bits preserve the distinction
// between -0.0 and 0.0 made by the previous formatted keys, unlike Value::eq.
#[derive(Default)]
struct StoredBuckets<T> {
    values: HashMap<Value, T>,
    floats: HashMap<u64, T>,
}

impl<T: Default> StoredBuckets<T> {
    fn visit(&mut self, value: &Value, update: impl FnOnce(&mut T)) {
        if value.is_f64() {
            let bits = value.as_f64().expect("float").to_bits();
            update(self.floats.entry(bits).or_default());
        } else if value.is_string() || value.is_boolean() || value.is_number() {
            if let Some(slot) = self.values.get_mut(value) {
                update(slot);
            } else {
                let mut slot = T::default();
                update(&mut slot);
                self.values.insert(value.clone(), slot);
            }
        }
    }

    fn len(&self) -> usize {
        self.values.len() + self.floats.len()
    }

    fn into_entries(self) -> impl Iterator<Item = (Value, T)> {
        self.values.into_iter().chain(
            self.floats
                .into_iter()
                .map(|(bits, slot)| (Value::from(f64::from_bits(bits)), slot)),
        )
    }
}

enum StoredAggAcc<'a> {
    Cardinality {
        source_path: Vec<&'a str>,
        seen: StoredBuckets<()>,
    },
    ValueCount {
        source_path: Vec<&'a str>,
        count: u64,
    },
    Terms {
        field: String,
        source_path: Vec<&'a str>,
        size: usize,
        min_doc_count: u64,
        order_by_key: bool,
        order_desc: bool,
        // Count and last document ordinal avoid a fresh set of keys per document.
        counts: StoredBuckets<(u64, usize)>,
        sub_aggs: Option<&'a Map<String, Value>>,
    },
    NumericMetric {
        kind: &'static str,
        source_path: Vec<&'a str>,
        count: u64,
        sum: f64,
        min: Option<f64>,
        max: Option<f64>,
    },
}

#[allow(clippy::too_many_arguments)]
fn execute_stored_fallback_aggs(
    aggs: &[(&String, &Value)],
    base_query: &dyn Query,
    searcher: &Searcher,
    schema: &CompiledSchema,
    index: &Index,
    index_name: &str,
    hl_spec: Option<&HighlightSpec>,
    force_scoring: bool,
    fast_field_cache: Option<&Arc<FastFieldCache>>,
) -> Result<(Map<String, Value>, u64)> {
    let collector = DocAddressCollector {
        force_scoring,
        max_docs: MAX_STORED_AGG_DOCS,
    };
    let (addrs, total_matches) = searcher.search(base_query, &collector)?;
    if total_matches as usize > MAX_STORED_AGG_DOCS {
        return Err(AppError::Invalid(format!(
            "stored-field aggregation exceeded {MAX_STORED_AGG_DOCS} matching documents; enable doc_values on the target field"
        )));
    }

    let mut accs: Vec<(&String, StoredAggAcc<'_>)> = Vec::with_capacity(aggs.len());
    for (name, def) in aggs {
        let obj = def.as_object().unwrap();
        let (kind, field) = agg_target_field(obj).unwrap();
        let source_path = schema
            .field_spec(field)
            .map(|s| s.source_path.as_str())
            .unwrap_or_else(|| field.strip_suffix(".keyword").unwrap_or(field))
            .split('.')
            .collect();
        let acc = match kind {
            "cardinality" => StoredAggAcc::Cardinality {
                source_path,
                seen: StoredBuckets::default(),
            },
            "value_count" => StoredAggAcc::ValueCount {
                source_path,
                count: 0,
            },
            "terms" => {
                let tobj = obj.get("terms").and_then(|v| v.as_object()).unwrap();
                let size = tobj.get("size").and_then(|v| v.as_u64()).unwrap_or(10) as usize;
                let min_doc_count = tobj.get("min_doc_count").and_then(|v| v.as_u64()).unwrap_or(1);
                let (order_by_key, order_desc) = parse_terms_order(tobj.get("order"));
                let sub_aggs = obj
                    .get("aggs")
                    .or_else(|| obj.get("aggregations"))
                    .and_then(|v| v.as_object())
                    .filter(|m| !m.is_empty());
                StoredAggAcc::Terms {
                    field: field.to_string(),
                    source_path,
                    size,
                    min_doc_count,
                    order_by_key,
                    order_desc,
                    counts: StoredBuckets::default(),
                    sub_aggs,
                }
            }
            num_kind => StoredAggAcc::NumericMetric {
                kind: num_kind,
                source_path,
                count: 0,
                sum: 0.0,
                min: None,
                max: None,
            },
        };
        accs.push((name, acc));
    }

    for (ordinal, addr) in addrs.into_iter().enumerate() {
        let doc: TantivyDocument = searcher.doc(addr)?;
        let Some(raw) = doc
            .get_first(schema.source_field)
            .and_then(|v| tantivy::schema::Value::as_str(&v))
        else {
            continue;
        };
        let Ok(source) = serde_json::from_str::<Value>(raw) else {
            continue;
        };
        for (_, acc) in &mut accs {
            match acc {
                StoredAggAcc::Cardinality { source_path, seen } => {
                    visit_json_leaves(&source, source_path, &mut |v| seen.visit(v, |_| {}));
                }
                StoredAggAcc::ValueCount { source_path, count } => {
                    visit_json_leaves(&source, source_path, &mut |_| *count += 1);
                }
                StoredAggAcc::Terms {
                    source_path,
                    counts,
                    ..
                } => {
                    visit_json_leaves(&source, source_path, &mut |v| {
                        counts.visit(v, |(count, last)| {
                            if *count == 0 || *last != ordinal {
                                *count += 1;
                                *last = ordinal;
                            }
                        });
                    });
                }
                StoredAggAcc::NumericMetric {
                    source_path,
                    count,
                    sum,
                    min,
                    max,
                    ..
                } => {
                    visit_json_leaves(&source, source_path, &mut |v| {
                        if let Some(f) = value_as_f64(v) {
                            *count += 1;
                            *sum += f;
                            *min = Some(min.map_or(f, |m| m.min(f)));
                            *max = Some(max.map_or(f, |m| m.max(f)));
                        }
                    });
                }
            }
        }
    }

    let mut out = Map::new();
    for (name, acc) in accs {
        let val = match acc {
            StoredAggAcc::Cardinality { seen, .. } => json!({ "value": seen.len() as u64 }),
            StoredAggAcc::ValueCount { count, .. } => json!({ "value": count }),
            StoredAggAcc::Terms {
                field,
                size,
                min_doc_count,
                order_by_key,
                order_desc,
                counts,
                sub_aggs,
                ..
            } => {
                // Preserve the existing JSON-escaped ordering for strings.
                // Serialize only once per distinct key, never in the comparator.
                let mut entries: Vec<_> = counts
                    .into_entries()
                    .filter(|(_, (n, _))| *n >= min_doc_count)
                    .map(|(key, (n, _))| {
                        let text = (!key.is_number()).then(|| key.to_string());
                        (key, n, text)
                    })
                    .collect();
                entries.sort_by(|a, b| {
                    let by_key = || match (a.0.as_f64(), b.0.as_f64()) {
                        (Some(x), Some(y)) => x.total_cmp(&y),
                        (None, None) => a.2.cmp(&b.2),
                        // JSON strings precede numbers, booleans follow them.
                        (Some(_), None) => {
                            if b.0.is_string() {
                                std::cmp::Ordering::Greater
                            } else {
                                std::cmp::Ordering::Less
                            }
                        }
                        (None, Some(_)) => {
                            if a.0.is_string() {
                                std::cmp::Ordering::Less
                            } else {
                                std::cmp::Ordering::Greater
                            }
                        }
                    };
                    if order_by_key {
                        let ord = by_key();
                        if order_desc {
                            ord.reverse()
                        } else {
                            ord
                        }
                    } else {
                        let ord = a.1.cmp(&b.1);
                        let ord = if order_desc { ord.reverse() } else { ord };
                        ord.then_with(by_key)
                    }
                });
                let mut sum_other = 0u64;
                if entries.len() > size {
                    for (_, c, _) in &entries[size..] {
                        sum_other += *c;
                    }
                    entries.truncate(size);
                }
                let mut buckets = Vec::with_capacity(entries.len());
                for (k, c, _) in entries {
                    let mut b = Map::new();
                    b.insert("key".into(), k);
                    b.insert("doc_count".into(), json!(c));
                    if let Some(subs) = sub_aggs {
                        let filter_val = json!({ "term": { field.as_str(): b["key"] } });
                        let compiled = compile_es_query_with_cache(
                            &filter_val,
                            schema,
                            index,
                            fast_field_cache.cloned(),
                        )?;
                        let combined = BooleanQuery::new(vec![
                            (Occur::Must, base_query.box_clone()),
                            (Occur::Must, compiled.query),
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
                    buckets.push(Value::Object(b));
                }
                json!({
                    "doc_count_error_upper_bound": 0,
                    "sum_other_doc_count": sum_other,
                    "buckets": buckets
                })
            }
            StoredAggAcc::NumericMetric {
                kind,
                count,
                sum,
                min,
                max,
                ..
            } => {
                let avg = if count > 0 { Some(sum / (count as f64)) } else { None };
                match kind {
                    "min" => json!({ "value": min }),
                    "max" => json!({ "value": max }),
                    "avg" => json!({ "value": avg }),
                    "sum" => json!({ "value": sum }),
                    "stats" => json!({
                        "count": count,
                        "min": min,
                        "max": max,
                        "avg": avg,
                        "sum": sum
                    }),
                    _ => json!({ "value": Value::Null }),
                }
            }
        };
        out.insert(name.clone(), val);
    }

    Ok((out, total_matches))
}

fn visit_json_leaves(val: &Value, parts: &[&str], visit: &mut impl FnMut(&Value)) {
    match val {
        Value::Null => {}
        Value::Array(arr) => {
            for item in arr {
                visit_json_leaves(item, parts, visit);
            }
        }
        _ if parts.is_empty() => visit(val),
        Value::Object(map) => {
            if let Some(child) = map.get(parts[0]) {
                visit_json_leaves(child, &parts[1..], visit);
            }
        }
        _ => {}
    }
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
        let mut sorted: Vec<_> = counts.into_iter().collect();
        sorted.sort_by(|(ka, (_, a)), (kb, (_, b))| b.cmp(a).then_with(|| ka.cmp(kb)));
        if sorted.len() > size {
            for (_, (_, c)) in &sorted[size..] {
                sum_other += *c;
            }
            sorted.truncate(size);
        }
        let buckets: Vec<Value> = sorted
            .into_iter()
            .map(|(_, (k, c))| json!({ "key": k, "doc_count": c }))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_keys_preserve_types_and_signed_zero_in_nested_arrays() {
        let source = json!({"a":[{"b":[0, -0.0, 0.0, null, false, "0"]},{"b":[["0"], 0]}]});
        let mut buckets = StoredBuckets::<usize>::default();
        visit_json_leaves(&source, &["a", "b"], &mut |v| buckets.visit(v, |n| *n += 1));
        assert_eq!(buckets.len(), 5);
        let counts: BTreeMap<_, _> = buckets
            .into_entries()
            .map(|(k, n)| (k.to_string(), n))
            .collect();
        assert_eq!(counts["0"], 2);
        assert_eq!(counts["\"0\""], 2);
        for key in ["-0.0", "0.0", "false"] {
            assert_eq!(counts[key], 1);
        }
    }
}

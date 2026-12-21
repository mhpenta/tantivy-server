use std::cmp::Ordering;
use std::collections::{hash_map::Entry, BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use chrono::{DateTime as ChronoDateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tantivy::collector::{Collector, Count, SegmentCollector, TopDocs};
use tantivy::columnar::{Cardinality, StrColumn, TermOrdHit};
use tantivy::query::{EnableScoring, Query};
use tantivy::schema::Value as TantivyValue;
use tantivy::{
    DocAddress, DocId, Executor, Score, Searcher, SegmentOrdinal, SegmentReader, TantivyDocument,
    TantivyError,
};

use crate::engine::fast_field_cache::{decode_ordinal, FastFieldCache};
use crate::engine::highlight::HighlightRequest;
use crate::engine::query::HighlightSpec;
use crate::engine::schema::{CompiledSchema, FieldKind, FIELD_ID};
use crate::error::{AppError, Result};

/// Wrapper around any Tantivy `Collector` that forces `requires_scoring() == true`
/// so queries that filter by score (`min_score`, `function_score`) always receive
/// real BM25 scores even during `Count` or `AggregationCollector` execution.
pub struct ScoringCollector<C>(pub C);

impl<C: Collector> Collector for ScoringCollector<C> {
    type Fruit = C::Fruit;
    type Child = C::Child;

    fn for_segment(
        &self,
        segment_local_id: SegmentOrdinal,
        segment: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        self.0.for_segment(segment_local_id, segment)
    }

    fn requires_scoring(&self) -> bool {
        true
    }

    fn merge_fruits(
        &self,
        segment_fruits: Vec<<Self::Child as SegmentCollector>::Fruit>,
    ) -> tantivy::Result<Self::Fruit> {
        self.0.merge_fruits(segment_fruits)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortMissing {
    First,
    Last,
}

#[derive(Debug, Clone)]
pub enum SortSpec {
    Score {
        desc: bool,
    },
    Id {
        desc: bool,
    },
    Doc {
        desc: bool,
    },
    Field {
        name: String,
        kind: FieldKind,
        desc: bool,
        missing: SortMissing,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum SortValue {
    F64(f64),
    I64(i64),
    Str(String),
    Missing,
}

impl From<SortValue> for Value {
    fn from(value: SortValue) -> Self {
        match value {
            SortValue::F64(f) => f.into(),
            SortValue::I64(i) => i.into(),
            SortValue::Str(s) => Self::String(s),
            SortValue::Missing => Self::Null,
        }
    }
}

impl SortValue {
    pub fn to_json(&self) -> Value {
        self.clone().into()
    }

    pub fn from_json(v: &Value, spec: &SortSpec) -> Result<Self> {
        if v.is_null() {
            return Ok(SortValue::Missing);
        }
        match spec {
            SortSpec::Score { .. } => v
                .as_f64()
                .map(SortValue::F64)
                .ok_or_else(|| AppError::Invalid("search_after score must be numeric".into())),
            SortSpec::Id { .. } => v
                .as_str()
                .map(|s| SortValue::Str(s.to_string()))
                .ok_or_else(|| AppError::Invalid("search_after _id must be string".into())),
            SortSpec::Doc { .. } => v
                .as_i64()
                .map(SortValue::I64)
                .ok_or_else(|| AppError::Invalid("search_after _doc must be integer".into())),
            SortSpec::Field { kind, .. } => match kind {
                // The cursor may have come from an index with a different
                // numeric mapping. Preserve its original precision.
                FieldKind::I64 | FieldKind::F64 => v
                    .as_i64()
                    .map(Self::I64)
                    .or_else(|| v.as_f64().map(Self::F64))
                    .ok_or_else(|| AppError::Invalid("search_after value must be numeric".into())),
                FieldKind::Date | FieldKind::Bool => v.as_i64().map(Self::I64).ok_or_else(|| {
                    AppError::Invalid("search_after value must be an integer".into())
                }),
                FieldKind::Keyword | FieldKind::Text => v
                    .as_str()
                    .map(|s| SortValue::Str(s.to_string()))
                    .ok_or_else(|| AppError::Invalid("search_after keyword must be string".into())),
            },
        }
    }

    fn cmp_with_order(&self, other: &Self, desc: bool, missing: SortMissing) -> Ordering {
        match (self, other) {
            (SortValue::Missing, SortValue::Missing) => Ordering::Equal,
            (SortValue::Missing, _) => match missing {
                SortMissing::First => Ordering::Less,
                SortMissing::Last => Ordering::Greater,
            },
            (_, SortValue::Missing) => match missing {
                SortMissing::First => Ordering::Greater,
                SortMissing::Last => Ordering::Less,
            },
            (a, b) => {
                let ord = match (a, b) {
                    (SortValue::F64(x), SortValue::F64(y)) => x.total_cmp(y),
                    (SortValue::I64(x), SortValue::F64(y)) => compare_integer_float(*x, *y),
                    (SortValue::F64(x), SortValue::I64(y)) => {
                        compare_integer_float(*y, *x).reverse()
                    }
                    (SortValue::I64(x), SortValue::I64(y)) => x.cmp(y),
                    (SortValue::Str(x), SortValue::Str(y)) => x.cmp(y),
                    _ => Ordering::Equal,
                };
                if desc {
                    ord.reverse()
                } else {
                    ord
                }
            }
        }
    }
}

// Casting both operands to f64 would equate adjacent integers above 2^53.
fn compare_integer_float(integer: i64, float: f64) -> Ordering {
    if float >= -(i64::MIN as f64) {
        return Ordering::Less;
    }
    if float < i64::MIN as f64 {
        return Ordering::Greater;
    }
    integer
        .cmp(&(float as i64))
        .then_with(|| (integer as f64).total_cmp(&float))
}

impl SortSpec {
    pub(super) fn includes_score(specs: &[Self]) -> bool {
        specs.iter().any(|spec| matches!(spec, Self::Score { .. }))
    }

    pub(super) fn check_compatible(left: &[Self], right: &[Self]) -> Result<()> {
        for (a, b) in left.iter().zip(right) {
            if let (Self::Field { kind: x, name, .. }, Self::Field { kind: y, .. }) = (a, b) {
                if x != y
                    && !matches!(
                        (x, y),
                        (FieldKind::I64, FieldKind::F64) | (FieldKind::F64, FieldKind::I64)
                    )
                {
                    return Err(AppError::Invalid(format!(
                        "incompatible sort mappings for '{name}'"
                    )));
                }
            }
        }
        Ok(())
    }

    pub fn is_desc(&self) -> bool {
        match self {
            SortSpec::Score { desc }
            | SortSpec::Id { desc }
            | SortSpec::Doc { desc }
            | SortSpec::Field { desc, .. } => *desc,
        }
    }

    pub fn missing(&self) -> SortMissing {
        match self {
            SortSpec::Field { missing, .. } => *missing,
            _ => SortMissing::Last,
        }
    }

    pub fn parse_es_sort(raw: &Value, schema: &CompiledSchema) -> Result<Vec<Self>> {
        let items: Vec<&Value> = match raw {
            Value::Array(arr) => arr.iter().collect(),
            other => vec![other],
        };
        let mut specs = Vec::with_capacity(items.len());
        for item in items {
            match item {
                Value::String(field) => {
                    if let Some(stripped) = field.strip_prefix('-') {
                        specs.push(Self::from_field_and_opts(
                            stripped,
                            Some("desc"),
                            SortMissing::Last,
                            schema,
                        )?);
                    } else {
                        specs.push(Self::from_field_and_opts(
                            field,
                            None,
                            SortMissing::Last,
                            schema,
                        )?);
                    }
                }
                Value::Object(obj) => {
                    if obj.len() != 1 {
                        return Err(AppError::Invalid("sort entry must have one field".into()));
                    }
                    let (field, v) = obj.iter().next().unwrap();
                    let (order_str, missing) = match v {
                        Value::String(s) => (Some(s.as_str()), SortMissing::Last),
                        Value::Object(o) => {
                            let ord = o.get("order").and_then(|x| x.as_str());
                            let miss = match o.get("missing") {
                                None | Some(Value::Null) => SortMissing::Last,
                                Some(Value::String(s)) if s == "_first" => SortMissing::First,
                                Some(Value::String(s)) if s == "_last" => SortMissing::Last,
                                Some(other) => {
                                    return Err(AppError::Invalid(format!(
                                        "sort missing must be '_first' or '_last', got {other}"
                                    )));
                                }
                            };
                            (ord, miss)
                        }
                        _ => return Err(AppError::Invalid("invalid sort field options".into())),
                    };
                    specs.push(Self::from_field_and_opts(
                        field, order_str, missing, schema,
                    )?);
                }
                _ => return Err(AppError::Invalid("invalid sort clause".into())),
            }
        }
        if specs.is_empty() {
            specs.push(SortSpec::Score { desc: true });
        }
        Ok(specs)
    }

    fn from_field_and_opts(
        field: &str,
        order: Option<&str>,
        missing: SortMissing,
        schema: &CompiledSchema,
    ) -> Result<Self> {
        let parse_order = |default_desc: bool| -> Result<bool> {
            match order {
                None => Ok(default_desc),
                Some(s) if s.eq_ignore_ascii_case("desc") => Ok(true),
                Some(s) if s.eq_ignore_ascii_case("asc") => Ok(false),
                Some(other) => Err(AppError::Invalid(format!("invalid sort order '{other}'"))),
            }
        };

        match field {
            "_score" => Ok(SortSpec::Score {
                desc: parse_order(true)?,
            }),
            "_id" => Ok(SortSpec::Id {
                desc: parse_order(false)?,
            }),
            "_doc" => Ok(SortSpec::Doc {
                desc: parse_order(false)?,
            }),
            other => {
                let spec = schema.field_spec(other).ok_or_else(|| {
                    AppError::Invalid(format!("cannot sort on unmapped field '{other}'"))
                })?;
                if !spec.fast {
                    return Err(AppError::Invalid(format!(
                        "cannot sort on field '{other}' with doc_values: false"
                    )));
                }
                Ok(SortSpec::Field {
                    name: other.to_string(),
                    kind: spec.kind,
                    desc: parse_order(false)?,
                    missing,
                })
            }
        }
    }
}

#[derive(Debug, Clone)]
pub enum SourceFilter {
    All,
    None,
    Filter {
        includes: Vec<String>,
        excludes: Vec<String>,
    },
}

impl SourceFilter {
    pub fn from_es(raw: Option<&Value>) -> Result<Self> {
        let Some(v) = raw else {
            return Ok(SourceFilter::All);
        };
        match v {
            Value::Bool(true) => Ok(SourceFilter::All),
            Value::Bool(false) => Ok(SourceFilter::None),
            Value::String(s) => Ok(SourceFilter::Filter {
                includes: vec![s.clone()],
                excludes: Vec::new(),
            }),
            Value::Array(arr) => Ok(SourceFilter::Filter {
                includes: arr
                    .iter()
                    .filter_map(|x| x.as_str().map(|s| s.to_string()))
                    .collect(),
                excludes: Vec::new(),
            }),
            Value::Object(_) => {
                #[derive(Deserialize)]
                #[serde(untagged)]
                enum PatternList {
                    One(String),
                    Many(Vec<String>),
                }

                impl PatternList {
                    fn into_vec(self) -> Vec<String> {
                        match self {
                            Self::One(pattern) => vec![pattern],
                            Self::Many(patterns) => patterns,
                        }
                    }
                }

                #[derive(Deserialize)]
                struct Patterns {
                    includes: Option<PatternList>,
                    excludes: Option<PatternList>,
                }
                let Patterns { includes, excludes } = Patterns::deserialize(v)?;
                Ok(SourceFilter::Filter {
                    includes: includes.map(PatternList::into_vec).unwrap_or_default(),
                    excludes: excludes.map(PatternList::into_vec).unwrap_or_default(),
                })
            }
            _ => Err(AppError::Invalid("invalid _source parameter".into())),
        }
    }

    fn keeps(&self, key: &str) -> bool {
        match self {
            Self::All => true,
            Self::None => false,
            Self::Filter { includes, excludes } => {
                let included = includes.is_empty()
                    || includes.iter().any(|pattern| {
                        pattern
                            .strip_prefix(key)
                            .is_some_and(|suffix| suffix.is_empty() || suffix.starts_with('.'))
                    });
                included && !excludes.iter().any(|pattern| pattern == key)
            }
        }
    }

    pub fn apply(&self, mut source: Value) -> Option<Value> {
        match self {
            Self::None => return None,
            Self::Filter { .. } => {
                if let Some(obj) = source.as_object_mut() {
                    obj.retain(|key, _| self.keeps(key));
                }
            }
            Self::All => {}
        }
        Some(source)
    }

    // Without highlighting, skip excluded values while reading the stored JSON.
    fn read_source(&self, raw: &str) -> serde_json::Result<Option<Value>> {
        match self {
            Self::None => Ok(None),
            Self::All => serde_json::from_str(raw).map(Some),
            Self::Filter { .. } => {
                let mut de = serde_json::Deserializer::from_str(raw);
                let filtered = serde::Deserializer::deserialize_map(&mut de, FilteredSource(self))?;
                de.end()?;
                Ok(Some(filtered))
            }
        }
    }
}

struct FilteredSource<'a>(&'a SourceFilter);

impl<'de> serde::de::Visitor<'de> for FilteredSource<'_> {
    type Value = Value;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a stored JSON document")
    }

    fn visit_map<M: serde::de::MapAccess<'de>>(
        self,
        mut map: M,
    ) -> std::result::Result<Value, M::Error> {
        let mut out = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            if self.0.keeps(&key) {
                out.insert(key, map.next_value()?);
            } else {
                map.next_value::<serde::de::IgnoredAny>()?;
            }
        }
        Ok(Value::Object(out))
    }
}

// --- Collapse & inner_hits ---

#[derive(Debug, Clone)]
pub struct InnerHitsSpec {
    pub name: String,
    pub size: usize,
    pub from: usize,
    pub sort: Vec<SortSpec>,
    pub has_explicit_sort: bool,
    pub source_filter: SourceFilter,
    pub highlight: Option<HighlightRequest>,
}

#[derive(Debug, Clone)]
pub struct CollapseSpec {
    pub field: String,
    pub kind: FieldKind,
    pub inner_hits: Vec<InnerHitsSpec>,
}

impl CollapseSpec {
    pub fn from_es(raw: &Value, outer_size: usize, schema: &CompiledSchema) -> Result<Self> {
        let obj = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid("collapse must be an object".into()))?;
        for k in obj.keys() {
            if !matches!(
                k.as_str(),
                "field" | "inner_hits" | "max_concurrent_group_searches"
            ) {
                return Err(AppError::Invalid(format!(
                    "collapse: unsupported option '{k}'"
                )));
            }
        }
        let field = obj
            .get("field")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AppError::Invalid("collapse.field must be a nonempty string".into()))?;
        if let Some(v) = obj.get("max_concurrent_group_searches") {
            if !v.is_null() {
                let n = v.as_i64().ok_or_else(|| {
                    AppError::Invalid(
                        "collapse.max_concurrent_group_searches must be an integer in [1,16]"
                            .into(),
                    )
                })?;
                if !(1..=16).contains(&n) {
                    return Err(AppError::Invalid(
                        "collapse.max_concurrent_group_searches must be an integer in [1,16]"
                            .into(),
                    ));
                }
            }
        }

        let fspec = schema
            .field_spec(field)
            .ok_or_else(|| AppError::Invalid(format!("collapse field '{field}' is not mapped")))?;
        if !matches!(
            fspec.kind,
            FieldKind::Keyword | FieldKind::I64 | FieldKind::F64 | FieldKind::Date
        ) {
            return Err(AppError::Invalid(format!(
                "collapse field '{field}' must be keyword, numeric, or date"
            )));
        }
        if !fspec.fast {
            return Err(AppError::Invalid(format!(
                "collapse field '{field}' requires doc_values: true"
            )));
        }

        let mut inner_hits = Vec::new();
        if let Some(raw_inner) = obj.get("inner_hits").filter(|v| !v.is_null()) {
            let items: Vec<&Value> = match raw_inner {
                Value::Object(_) => vec![raw_inner],
                Value::Array(arr) => {
                    if arr.is_empty() {
                        return Err(AppError::Invalid(
                            "collapse.inner_hits array must not be empty".into(),
                        ));
                    }
                    arr.iter().collect()
                }
                _ => {
                    return Err(AppError::Invalid(
                        "collapse.inner_hits must be an object or array of objects".into(),
                    ));
                }
            };
            let require_name = items.len() > 1;
            let mut seen_names = HashSet::new();
            let mut total_inner_size = 0usize;
            for item in items {
                let ih_obj = item.as_object().ok_or_else(|| {
                    AppError::Invalid("collapse.inner_hits entry must be an object".into())
                })?;
                if ih_obj.contains_key("collapse") {
                    return Err(AppError::Invalid(
                        "collapse.inner_hits: nested collapse is not supported".into(),
                    ));
                }
                for k in ih_obj.keys() {
                    if !matches!(
                        k.as_str(),
                        "name" | "size" | "from" | "sort" | "_source" | "highlight"
                    ) {
                        return Err(AppError::Invalid(format!(
                            "collapse.inner_hits: unsupported option '{k}'"
                        )));
                    }
                }
                let name = match ih_obj.get("name").filter(|v| !v.is_null()) {
                    Some(v) => v
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| {
                            AppError::Invalid(
                                "collapse.inner_hits.name must be a nonempty string".into(),
                            )
                        })?
                        .to_string(),
                    None if require_name => {
                        return Err(AppError::Invalid(
                            "collapse.inner_hits.name is required when multiple inner_hits are specified"
                                .into(),
                        ));
                    }
                    None => field.to_string(),
                };
                if !seen_names.insert(name.clone()) {
                    return Err(AppError::Invalid(format!(
                        "collapse.inner_hits: duplicate name '{name}'"
                    )));
                }
                let size = match ih_obj.get("size").filter(|v| !v.is_null()) {
                    Some(v) => {
                        let n = v.as_i64().ok_or_else(|| {
                            AppError::Invalid(
                                "collapse.inner_hits.size must be an integer in [0,100]".into(),
                            )
                        })?;
                        if !(0..=100).contains(&n) {
                            return Err(AppError::Invalid(
                                "collapse.inner_hits.size must be an integer in [0,100]".into(),
                            ));
                        }
                        n as usize
                    }
                    None => 3,
                };
                let from = match ih_obj.get("from").filter(|v| !v.is_null()) {
                    Some(v) => {
                        let n = v.as_i64().ok_or_else(|| {
                            AppError::Invalid(
                                "collapse.inner_hits.from must be an integer in [0,10000]".into(),
                            )
                        })?;
                        if !(0..=10_000).contains(&n) {
                            return Err(AppError::Invalid(
                                "collapse.inner_hits.from must be an integer in [0,10000]".into(),
                            ));
                        }
                        n as usize
                    }
                    None => 0,
                };
                if from.saturating_add(size) > 10_000 {
                    return Err(AppError::Invalid(
                        "collapse.inner_hits from + size must be <= 10000".into(),
                    ));
                }
                total_inner_size += size;
                let (sort, has_explicit_sort) = match ih_obj.get("sort").filter(|v| !v.is_null()) {
                    Some(s) => (SortSpec::parse_es_sort(s, schema)?, true),
                    None => (vec![SortSpec::Score { desc: true }], false),
                };
                let source_filter = SourceFilter::from_es(ih_obj.get("_source"))?;
                let highlight = match ih_obj.get("highlight").filter(|v| !v.is_null()) {
                    Some(h) => Some(HighlightRequest::from_es_value(h)?),
                    None => None,
                };
                inner_hits.push(InnerHitsSpec {
                    name,
                    size,
                    from,
                    sort,
                    has_explicit_sort,
                    source_filter,
                    highlight,
                });
            }
            if outer_size.saturating_mul(total_inner_size) > 1_000 {
                return Err(AppError::Invalid(format!(
                    "collapse size * inner_hits.size ({}) exceeds maximum of 1000",
                    outer_size.saturating_mul(total_inner_size)
                )));
            }
        }

        Ok(CollapseSpec {
            field: field.to_string(),
            kind: fspec.kind,
            inner_hits,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CollapseKey {
    Missing,
    Str(String),
    I64(i64),
    F64Bits(u64),
    DateNs(i64),
}

impl CollapseKey {
    pub fn to_es_field_value(&self) -> Option<Value> {
        self.clone().into_es_field_value()
    }

    pub fn into_es_field_value(self) -> Option<Value> {
        match self {
            CollapseKey::Missing => None,
            CollapseKey::Str(s) => Some(Value::String(s)),
            CollapseKey::I64(n) => Some(n.into()),
            CollapseKey::F64Bits(b) => Some(f64::from_bits(b).into()),
            CollapseKey::DateNs(ns) => {
                let dt = ChronoDateTime::<Utc>::from_timestamp_nanos(ns);
                Some(Value::String(dt.to_rfc3339()))
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct CollapsedField {
    pub name: String,
    pub key: CollapseKey,
}

#[derive(Debug, Clone)]
pub struct InnerHits {
    pub total: u64,
    pub max_score: Option<f64>,
    pub hits: Vec<SearchHit>,
}

#[derive(Debug, Clone)]
pub struct SearchHit {
    pub index: String,
    pub id: String,
    pub score: Option<f64>,
    pub source: Option<Value>,
    pub sort: Option<Vec<SortValue>>,
    pub highlight: Option<BTreeMap<String, Vec<String>>>,
    pub collapse: Option<CollapsedField>,
    pub inner_hits: Option<BTreeMap<String, InnerHits>>,
}

/// Per-phase execution timings captured during single-index hit execution.
#[derive(Debug, Clone, Copy, Default)]
pub struct HitPhaseTimings {
    pub search_ms: u64,
    pub hydrate_ms: u64,
}

/// Runs a Tantivy collector using `executor` when provided (multi-threaded segment fan-out)
/// or falls back to the index's default single-threaded executor.
pub fn run_search_with_executor<C: Collector>(
    searcher: &Searcher,
    query: &dyn Query,
    collector: &C,
    executor: Option<&Executor>,
) -> tantivy::Result<C::Fruit> {
    match executor {
        Some(exec) => {
            let enabled_scoring = if collector.requires_scoring() {
                EnableScoring::enabled_from_searcher(searcher)
            } else {
                EnableScoring::disabled_from_searcher(searcher)
            };
            searcher.search_with_executor(query, collector, exec, enabled_scoring)
        }
        None => searcher.search(query, collector),
    }
}

#[derive(Clone, Copy)]
pub(super) struct HitContext<'a> {
    pub(super) searcher: &'a Searcher,
    pub(super) schema: &'a CompiledSchema,
    pub(super) index_name: &'a str,
    pub(super) source_filter: &'a SourceFilter,
    pub(super) hl_req: Option<&'a HighlightRequest>,
    pub(super) hl_spec: Option<&'a HighlightSpec>,
}

/// Local cursor bound. For equal local keys, only indexes ordered after
/// the cursor's index may emit the matching document.
#[derive(Clone)]
pub(super) struct SearchAfter {
    pub(super) keys: Arc<[SortValue]>,
    pub(super) include_equal: bool,
}

impl SearchAfter {
    pub(super) fn parse(values: &[Value], specs: &[SortSpec], index: Option<&str>) -> Result<Self> {
        let expected = specs.len() + usize::from(index.is_some());
        if values.len() != expected {
            return Err(AppError::Invalid(format!(
                "search_after requires {expected} values including any tie-breakers"
            )));
        }
        let include_equal = if let Some(index) = index {
            let cursor_index = values[specs.len()]
                .as_str()
                .ok_or_else(|| AppError::Invalid("search_after index must be a string".into()))?;
            index > cursor_index
        } else {
            false
        };
        let keys = values
            .iter()
            .zip(specs)
            .map(|(value, spec)| SortValue::from_json(value, spec))
            .collect::<Result<Arc<[_]>>>()?;
        Ok(Self {
            keys,
            include_equal,
        })
    }

    fn accepts(&self, order: Ordering) -> bool {
        order.is_gt() || (self.include_equal && order.is_eq())
    }
}

#[derive(Clone, Copy)]
pub(super) struct SearchContext<'a> {
    pub(super) hit: HitContext<'a>,
    pub(super) query: &'a dyn Query,
    pub(super) from: usize,
    pub(super) size: usize,
    pub(super) track_total_hits: bool,
    pub(super) track_scores: bool,
    pub(super) force_scoring_for_filter: bool,
    pub(super) sort_specs: &'a [SortSpec],
    pub(super) has_explicit_sort: bool,
    pub(super) search_after: Option<&'a SearchAfter>,
    pub(super) collapse: Option<&'a CollapseSpec>,
    pub(super) fast_field_cache: Option<&'a Arc<FastFieldCache>>,
}

#[derive(Default)]
pub(super) struct HitResult {
    pub(super) hits: Vec<SearchHit>,
    pub(super) total: u64,
    pub(super) max_score: Option<f64>,
    pub(super) timings: HitPhaseTimings,
}

pub(super) fn execute_single_index_hits(
    ctx: SearchContext<'_>,
    executor: Option<&Executor>,
) -> Result<HitResult> {
    let HitContext { searcher, .. } = ctx.hit;
    let SearchContext {
        query,
        from,
        size,
        track_total_hits,
        track_scores,
        force_scoring_for_filter,
        sort_specs,
        has_explicit_sort,
        search_after,
        collapse,
        fast_field_cache,
        ..
    } = ctx;
    if let Some(col_spec) = collapse {
        return execute_collapsed(&[ctx], col_spec);
    }

    if size == 0 {
        let t_search = Instant::now();
        let total = if track_total_hits {
            if force_scoring_for_filter {
                run_search_with_executor(searcher, query, &ScoringCollector(Count), executor)?
                    as u64
            } else {
                run_search_with_executor(searcher, query, &Count, executor)? as u64
            }
        } else {
            0
        };
        let timings = HitPhaseTimings {
            search_ms: t_search.elapsed().as_millis() as u64,
            hydrate_ms: 0,
        };
        return Ok(HitResult {
            total,
            timings,
            ..Default::default()
        });
    }

    let is_pure_score_desc = sort_specs.len() == 1
        && matches!(sort_specs[0], SortSpec::Score { desc: true })
        && search_after.is_none();

    // Fast path: pure BM25 score descending (both default and explicit `sort: [{"_score": "desc"}]`).
    // When track_total_hits == false, TopDocs runs WITHOUT Count, enabling Tantivy Block-Max WAND!
    if is_pure_score_desc {
        let limit = from + size;
        let t_search = Instant::now();
        let (top_docs, total): (Vec<(Score, DocAddress)>, u64) = if track_total_hits {
            let (td, cnt) = run_search_with_executor(
                searcher,
                query,
                &(TopDocs::with_limit(limit).order_by_score(), Count),
                executor,
            )?;
            (td, cnt as u64)
        } else {
            let td = run_search_with_executor(
                searcher,
                query,
                &TopDocs::with_limit(limit).order_by_score(),
                executor,
            )?;
            let cnt = td.len() as u64;
            (td, cnt)
        };
        let search_ms = t_search.elapsed().as_millis() as u64;

        let t_hydrate = Instant::now();
        let max_score = top_docs.first().map(|(s, _)| *s as f64);
        let mut hits = Vec::with_capacity(size.min(top_docs.len()));
        for (score, addr) in top_docs.into_iter().skip(from).take(size) {
            let sort_out = if has_explicit_sort {
                Some(vec![SortValue::F64(score as f64)])
            } else {
                None
            };
            hits.push(hydrate_hit(
                ctx.hit,
                addr,
                Some(score as f64),
                sort_out,
                None,
                None,
            )?);
        }
        let hydrate_ms = t_hydrate.elapsed().as_millis() as u64;
        return Ok(HitResult {
            hits,
            total,
            max_score,
            timings: HitPhaseTimings {
                search_ms,
                hydrate_ms,
            },
        });
    }

    // General path: explicit sort, multi-field sort, `track_scores`, and/or `search_after`.
    // Uses a Tantivy `Collector` with lazy cached fast-field opening, SIMD block-at-a-time
    // `for_each_no_score` when scoring is disabled, and a bounded per-segment top-K heap.
    let expose_score = track_scores || SortSpec::includes_score(sort_specs);
    let compute_score = expose_score || force_scoring_for_filter;
    let limit = from + size;

    let collector = SortedTopDocsCollector {
        limit,
        sort_specs: Arc::from(sort_specs),
        search_after: search_after.cloned(),
        expose_score,
        compute_score,
        fast_field_cache: fast_field_cache.cloned(),
    };
    let t_search = Instant::now();
    let (candidates, total_matches, max_score) =
        run_search_with_executor(searcher, query, &collector, executor)?;
    let search_ms = t_search.elapsed().as_millis() as u64;

    let t_hydrate = Instant::now();
    let mut hits = Vec::with_capacity(size.min(candidates.len()));
    for cand in candidates.into_iter().skip(from).take(size) {
        let hit_score = if expose_score {
            Some(cand.score as f64)
        } else {
            None
        };
        let sort_out = if has_explicit_sort || search_after.is_some() {
            Some(cand.keys.into_vec())
        } else {
            None
        };
        hits.push(hydrate_hit(
            ctx.hit, cand.addr, hit_score, sort_out, None, None,
        )?);
    }
    let hydrate_ms = t_hydrate.elapsed().as_millis() as u64;

    Ok(HitResult {
        hits,
        total: total_matches,
        max_score,
        timings: HitPhaseTimings {
            search_ms,
            hydrate_ms,
        },
    })
}

#[derive(Clone, Copy)]
struct GroupMember {
    shard: usize,
    addr: DocAddress,
    score: Score,
}

impl GroupMember {
    fn key(&self) -> (usize, DocAddress) {
        (self.shard, self.addr)
    }
}

struct GroupState {
    head: GroupMember,
    head_keys: Vec<SortValue>,
    members: Vec<GroupMember>,
}

/// Collect members across all pinned readers before choosing group heads or
/// paging inner hits. A group outside one reader's local top K can still win.
pub(super) fn execute_collapsed(
    contexts: &[SearchContext<'_>],
    collapse: &CollapseSpec,
) -> Result<HitResult> {
    let started = Instant::now();
    let SearchContext {
        from,
        size,
        track_scores,
        force_scoring_for_filter,
        sort_specs,
        has_explicit_sort,
        ..
    } = contexts[0];
    let any_inner_needs_score = collapse
        .inner_hits
        .iter()
        .any(|ih| SortSpec::includes_score(&ih.sort));
    let expose_score = track_scores || SortSpec::includes_score(sort_specs);
    let compute_score = expose_score || force_scoring_for_filter || any_inner_needs_score;

    let collect_members = !collapse.inner_hits.is_empty();
    let mut groups: HashMap<CollapseKey, GroupState> = HashMap::new();
    let mut total_matches = 0u64;
    let mut max_score: Option<f64> = None;
    for (shard, ctx) in contexts.iter().enumerate() {
        let searcher = ctx.hit.searcher;
        let cache_ref = ctx.fast_field_cache.map(Arc::as_ref);
        let weight = ctx.query.weight(if compute_score {
            EnableScoring::enabled_from_searcher(searcher)
        } else {
            EnableScoring::disabled_from_searcher(searcher)
        })?;
        for (seg_ord, seg_reader) in searcher.segment_readers().iter().enumerate() {
            let alive = seg_reader.alive_bitset();
            let mut scorer = weight.scorer(seg_reader, 1.0)?;
            let mut doc = scorer.doc();
            if doc == tantivy::TERMINATED {
                continue;
            }
            let mut readers: Option<(SegmentOrder, SegmentCollapseReader)> = None;
            let mut local_groups = HashMap::new();

            while doc != tantivy::TERMINATED {
                if alive.is_none_or(|b| b.is_alive(doc)) {
                    let (sort_readers, col_reader) = match readers.as_ref() {
                        Some(pair) => pair,
                        None => readers.insert((
                            SegmentOrder::open(seg_reader, ctx.sort_specs, cache_ref, None)?,
                            SegmentCollapseReader::open_cached(
                                seg_reader,
                                &collapse.field,
                                collapse.kind,
                                cache_ref,
                            )?,
                        )),
                    };
                    total_matches += 1;
                    let score = if compute_score { scorer.score() } else { 0.0 };
                    if expose_score {
                        let s64 = score as f64;
                        max_score = Some(max_score.map_or(s64, |m| m.max(s64)));
                    }
                    let addr = DocAddress::new(seg_ord as u32, doc);
                    let keys = sort_readers.keys.extract_keys(doc, score)?;
                    let ckey = col_reader.extract_key(doc)?;

                    let member = GroupMember { shard, addr, score };
                    let target = if sort_readers.ids.is_some() {
                        &mut local_groups
                    } else {
                        &mut groups
                    };
                    let group = match target.entry(ckey) {
                        Entry::Vacant(entry) => entry.insert(GroupState {
                            head: member,
                            head_keys: keys,
                            members: Vec::new(),
                        }),
                        Entry::Occupied(entry) => {
                            let group = entry.into_mut();
                            if cmp_sort_keys(&keys, &group.head_keys, sort_specs)
                                .then_with(|| sort_readers.cmp_id(doc, group.head.addr.doc_id))
                                .then_with(|| member.key().cmp(&group.head.key()))
                                .is_lt()
                            {
                                group.head = member;
                                group.head_keys = keys;
                            }
                            group
                        }
                    };
                    if collect_members {
                        group.members.push(member);
                    }
                }
                doc = scorer.advance();
            }
            if let Some((SegmentOrder { ids: Some(ids), .. }, _)) = readers {
                for (key, mut local) in local_groups {
                    local
                        .head_keys
                        .push(SegmentOrder::id_key(&ids, local.head.addr.doc_id)?);
                    match groups.entry(key) {
                        Entry::Vacant(e) => {
                            e.insert(local);
                        }
                        Entry::Occupied(mut e) => {
                            let global = e.get_mut();
                            if cmp_sort_keys(&local.head_keys, &global.head_keys, sort_specs)
                                .is_lt()
                            {
                                global.head = local.head;
                                global.head_keys = local.head_keys;
                            }
                            global.members.append(&mut local.members);
                        }
                    }
                }
            }
        }
    }
    let finish = |hits| HitResult {
        hits,
        total: total_matches,
        max_score,
        timings: HitPhaseTimings {
            search_ms: started.elapsed().as_millis() as u64,
            hydrate_ms: 0,
        },
    };
    if size == 0 {
        return Ok(finish(Vec::new()));
    }

    let mut ordered: Vec<_> = groups
        .into_iter()
        .filter(|(_, g)| {
            contexts[g.head.shard].search_after.is_none_or(|after| {
                after.accepts(cmp_sort_keys(&g.head_keys, &after.keys, sort_specs))
            })
        })
        .collect();
    ordered.sort_by(|a, b| {
        cmp_sort_keys(&a.1.head_keys, &b.1.head_keys, sort_specs)
            .then_with(|| a.1.head.key().cmp(&b.1.head.key()))
    });

    let mut hits = Vec::with_capacity(size.min(ordered.len()));
    for (ckey, group) in ordered.into_iter().skip(from).take(size) {
        let field = CollapsedField {
            name: collapse.field.clone(),
            key: ckey,
        };
        let inner_hits_map = if !collapse.inner_hits.is_empty() {
            let mut ih_out = BTreeMap::new();
            for (i, ih) in collapse.inner_hits.iter().enumerate() {
                let ih_val = build_inner_hits_for_group(contexts, &group.members, i, ih)?;
                ih_out.insert(ih.name.clone(), ih_val);
            }
            Some(ih_out)
        } else {
            None
        };

        let hit_score = if expose_score {
            Some(group.head.score as f64)
        } else {
            None
        };
        let sort_out = if has_explicit_sort {
            Some(group.head_keys)
        } else {
            None
        };

        hits.push(hydrate_hit(
            contexts[group.head.shard].hit,
            group.head.addr,
            hit_score,
            sort_out,
            Some(field),
            inner_hits_map,
        )?);
    }

    Ok(finish(hits))
}

fn build_inner_hits_for_group(
    contexts: &[SearchContext<'_>],
    members: &[GroupMember],
    inner_index: usize,
    ih: &InnerHitsSpec,
) -> Result<InnerHits> {
    let expose_score = SortSpec::includes_score(&ih.sort);
    let total = members.len() as u64;
    let mut max_score: Option<f64> = None;

    let mut readers = HashMap::new();
    let mut ranked = Vec::with_capacity(members.len());
    for &member in members {
        let GroupMember { shard, addr, score } = member;
        let ctx = contexts[shard];
        if expose_score {
            let s64 = score as f64;
            max_score = Some(max_score.map_or(s64, |m| m.max(s64)));
        }
        let reader = match readers.entry((shard, addr.segment_ord)) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(e) => {
                let sort = ctx
                    .collapse
                    .map(|c| &c.inner_hits[inner_index].sort)
                    .unwrap_or(&ih.sort);
                e.insert(SegmentSortReaders::open_cached(
                    ctx.hit.searcher.segment_reader(addr.segment_ord),
                    sort,
                    ctx.fast_field_cache.map(Arc::as_ref),
                )?)
            }
        };
        ranked.push((member, reader.extract_keys(addr.doc_id, score)?));
    }
    ranked.sort_by(|a, b| {
        cmp_sort_keys(&a.1, &b.1, &ih.sort).then_with(|| a.0.key().cmp(&b.0.key()))
    });
    let mut hits = Vec::with_capacity(ih.size.min(ranked.len()));
    for (member, keys) in ranked.into_iter().skip(ih.from).take(ih.size) {
        let GroupMember { shard, addr, score } = member;
        let hit_score = if expose_score {
            Some(score as f64)
        } else {
            None
        };
        let sort_out = if ih.has_explicit_sort {
            Some(keys)
        } else {
            None
        };
        let h = hydrate_hit(
            HitContext {
                source_filter: &ih.source_filter,
                hl_req: ih.highlight.as_ref(),
                ..contexts[shard].hit
            },
            addr,
            hit_score,
            sort_out,
            None,
            None,
        )?;
        hits.push(h);
    }
    Ok(InnerHits {
        total,
        max_score,
        hits,
    })
}

#[derive(Debug, Clone, PartialEq)]
pub(super) enum SortKeys {
    Single(SortValue),
    Multi(Vec<SortValue>),
}

impl SortKeys {
    #[inline]
    pub(super) fn cmp_with(&self, other: &Self, specs: &[SortSpec]) -> Ordering {
        match (self, other) {
            (SortKeys::Single(a), SortKeys::Single(b)) => {
                let spec = &specs[0];
                a.cmp_with_order(b, spec.is_desc(), spec.missing())
            }
            (SortKeys::Multi(a), SortKeys::Multi(b)) => cmp_sort_keys(a, b, specs),
            _ => Ordering::Equal,
        }
    }

    #[inline]
    fn cmp_slice(&self, other: &[SortValue], specs: &[SortSpec]) -> Ordering {
        match self {
            SortKeys::Single(a) => {
                let spec = &specs[0];
                a.cmp_with_order(&other[0], spec.is_desc(), spec.missing())
            }
            SortKeys::Multi(a) => cmp_sort_keys(a, other, specs),
        }
    }

    fn push(&mut self, value: SortValue) {
        match self {
            Self::Single(first) => {
                let first = std::mem::replace(first, SortValue::Missing);
                *self = Self::Multi(vec![first, value]);
            }
            Self::Multi(keys) => keys.push(value),
        }
    }

    pub(super) fn into_vec(self) -> Vec<SortValue> {
        match self {
            SortKeys::Single(v) => vec![v],
            SortKeys::Multi(v) => v,
        }
    }
}

struct SortCandidate {
    addr: DocAddress,
    score: Score,
    keys: SortKeys,
}

#[inline]
fn cmp_sort_candidate(a: &SortCandidate, b: &SortCandidate, specs: &[SortSpec]) -> Ordering {
    a.keys
        .cmp_with(&b.keys, specs)
        .then_with(|| a.addr.cmp(&b.addr))
}

/// Bounded max-heap keeping the `limit` smallest elements according to `cmp`
/// (`items[0]` is the worst element currently retained).
pub(super) struct TopKHeap<T> {
    items: Vec<T>,
    limit: usize,
}

impl<T> TopKHeap<T> {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            items: Vec::with_capacity(limit.min(64)),
            limit,
        }
    }

    #[inline]
    pub(super) fn push_with<F>(&mut self, item: T, mut cmp: F)
    where
        F: FnMut(&T, &T) -> Ordering,
    {
        if self.limit == 0 {
            return;
        }
        if self.items.len() < self.limit {
            let idx = self.items.len();
            self.items.push(item);
            self.sift_up(idx, &mut cmp);
        } else if cmp(&item, &self.items[0]) == Ordering::Less {
            self.items[0] = item;
            self.sift_down(0, &mut cmp);
        }
    }

    fn sift_up<F>(&mut self, mut idx: usize, cmp: &mut F)
    where
        F: FnMut(&T, &T) -> Ordering,
    {
        while idx > 0 {
            let parent = (idx - 1) / 2;
            if cmp(&self.items[idx], &self.items[parent]) == Ordering::Greater {
                self.items.swap(idx, parent);
                idx = parent;
            } else {
                break;
            }
        }
    }

    fn sift_down<F>(&mut self, mut idx: usize, cmp: &mut F)
    where
        F: FnMut(&T, &T) -> Ordering,
    {
        let len = self.items.len();
        loop {
            let left = 2 * idx + 1;
            if left >= len {
                break;
            }
            let right = left + 1;
            let mut largest = idx;
            if cmp(&self.items[left], &self.items[largest]) == Ordering::Greater {
                largest = left;
            }
            if right < len && cmp(&self.items[right], &self.items[largest]) == Ordering::Greater {
                largest = right;
            }
            if largest != idx {
                self.items.swap(idx, largest);
                idx = largest;
            } else {
                break;
            }
        }
    }

    fn into_vec(self) -> Vec<T> {
        self.items
    }

    pub(super) fn into_sorted_vec<F>(mut self, cmp: F) -> Vec<T>
    where
        F: FnMut(&T, &T) -> Ordering,
    {
        self.items.sort_by(cmp);
        self.items
    }
}

struct SortedTopDocsCollector {
    limit: usize,
    sort_specs: Arc<[SortSpec]>,
    search_after: Option<SearchAfter>,
    expose_score: bool,
    compute_score: bool,
    fast_field_cache: Option<Arc<FastFieldCache>>,
}

struct SortedSegmentFruit {
    candidates: Vec<SortCandidate>,
    total_matches: u64,
    max_score: Option<f64>,
    error: Option<TantivyError>,
}

// A trailing ascending _id breaks ties. Within one segment the dictionary
// ordinals have the same ordering as the IDs. Decode only the winners before
// merging segments, where ordinals from different dictionaries cannot mix.
struct SegmentOrder {
    keys: SegmentSortReaders,
    ids: Option<StrColumn>,
    after_id: Option<TermOrdHit>,
}

impl SegmentOrder {
    fn open(
        segment: &SegmentReader,
        specs: &[SortSpec],
        cache: Option<&FastFieldCache>,
        after: Option<&SearchAfter>,
    ) -> tantivy::Result<Self> {
        let mut keys = SegmentSortReaders::open_cached(segment, specs, cache)?;
        let ids = match (specs, keys.cols.last()) {
            ([_, .., SortSpec::Id { desc: false }], Some(SegmentSortCol::Str(Some(ids))))
                if ids.ords().get_cardinality() == Cardinality::Full =>
            {
                Some(ids.clone())
            }
            _ => None,
        };
        if ids.is_some() {
            keys.cols.pop();
        }
        let after_id = match (&ids, after.and_then(|bound| bound.keys.last())) {
            (Some(ids), Some(SortValue::Str(id))) => Some(ids.dictionary().term_ord_or_next(id)?),
            _ => None,
        };
        Ok(Self {
            keys,
            ids,
            after_id,
        })
    }

    #[inline]
    fn cmp_id(&self, a: DocId, b: DocId) -> Ordering {
        let Some(ids) = &self.ids else {
            return Ordering::Equal;
        };
        let ords = &ids.ords().values;
        ords.get_val(a).cmp(&ords.get_val(b))
    }

    #[inline]
    fn cmp_after_id(&self, doc: DocId) -> Ordering {
        let Some(ids) = &self.ids else {
            return Ordering::Equal;
        };
        let ord = ids.ords().values.get_val(doc);
        match &self.after_id {
            Some(TermOrdHit::Exact(id)) => ord.cmp(id),
            // An absent cursor ID sorts just before its insertion point.
            Some(TermOrdHit::Next(id)) if ord >= *id => Ordering::Greater,
            _ => Ordering::Less,
        }
    }

    fn id_key(ids: &StrColumn, doc: DocId) -> std::io::Result<SortValue> {
        decode_ordinal(ids, ids.ords().values.get_val(doc)).map(SortValue::Str)
    }

    #[inline]
    fn collect(
        &self,
        heap: &mut TopKHeap<SortCandidate>,
        specs: &[SortSpec],
        after: Option<&SearchAfter>,
        addr: DocAddress,
        score: Score,
    ) -> std::io::Result<()> {
        let keys = self.keys.extract_sort_keys(addr.doc_id, score)?;
        if let Some(after) = after {
            let order = keys
                .cmp_slice(&after.keys, specs)
                .then_with(|| self.cmp_after_id(addr.doc_id));
            if !after.accepts(order) {
                return Ok(());
            }
        }
        heap.push_with(SortCandidate { addr, score, keys }, |a, b| {
            a.keys
                .cmp_with(&b.keys, specs)
                .then_with(|| self.cmp_id(a.addr.doc_id, b.addr.doc_id))
                .then_with(|| a.addr.cmp(&b.addr))
        });
        Ok(())
    }
}

struct LazySortReaders {
    reader: SegmentReader,
    cache: Option<Arc<FastFieldCache>>,
    readers: std::cell::OnceCell<tantivy::Result<SegmentOrder>>,
}

impl LazySortReaders {
    fn get(&self, specs: &[SortSpec], after: Option<&SearchAfter>) -> Option<&SegmentOrder> {
        // Surface the original error in harvest even when no keys were collected.
        self.readers
            .get_or_init(|| SegmentOrder::open(&self.reader, specs, self.cache.as_deref(), after))
            .as_ref()
            .ok()
    }
}

struct SortedTopDocsSegmentCollector {
    segment_ord: SegmentOrdinal,
    sort_specs: Arc<[SortSpec]>,
    search_after: Option<SearchAfter>,
    expose_score: bool,
    readers: LazySortReaders,
    error: Option<TantivyError>,
    heap: TopKHeap<SortCandidate>,
    total_matches: u64,
    max_score: Option<f64>,
}

impl Collector for SortedTopDocsCollector {
    type Fruit = (Vec<SortCandidate>, u64, Option<f64>);
    type Child = SortedTopDocsSegmentCollector;

    fn for_segment(
        &self,
        segment_local_id: SegmentOrdinal,
        segment: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(SortedTopDocsSegmentCollector {
            segment_ord: segment_local_id,

            sort_specs: Arc::clone(&self.sort_specs),
            search_after: self.search_after.clone(),
            expose_score: self.expose_score,
            readers: LazySortReaders {
                reader: segment.clone(),
                cache: self.fast_field_cache.clone(),
                readers: std::cell::OnceCell::new(),
            },
            error: None,
            heap: TopKHeap::new(self.limit),
            total_matches: 0,
            max_score: None,
        })
    }

    fn requires_scoring(&self) -> bool {
        self.compute_score
    }

    fn merge_fruits(
        &self,
        segment_fruits: Vec<<Self::Child as SegmentCollector>::Fruit>,
    ) -> tantivy::Result<Self::Fruit> {
        let mut total_matches = 0u64;
        let mut max_score: Option<f64> = None;
        let mut non_empty_segments: Vec<Vec<SortCandidate>> = Vec::new();

        for fruit in segment_fruits {
            if let Some(msg) = fruit.error {
                return Err(msg);
            }
            total_matches += fruit.total_matches;
            if let Some(ms) = fruit.max_score {
                max_score = Some(max_score.map_or(ms, |m| m.max(ms)));
            }
            if !fruit.candidates.is_empty() {
                non_empty_segments.push(fruit.candidates);
            }
        }

        let specs = &self.sort_specs;
        let sorted = match non_empty_segments.len() {
            0 => Vec::new(),
            1 => {
                let mut only = non_empty_segments.pop().unwrap();
                only.sort_by(|a, b| cmp_sort_candidate(a, b, specs));
                only
            }
            _ => {
                let mut merged = TopKHeap::new(self.limit);
                for seg_cands in non_empty_segments {
                    for cand in seg_cands {
                        merged.push_with(cand, |a, b| cmp_sort_candidate(a, b, specs));
                    }
                }
                merged.into_sorted_vec(|a, b| cmp_sort_candidate(a, b, specs))
            }
        };

        Ok((sorted, total_matches, max_score))
    }
}

impl SegmentCollector for SortedTopDocsSegmentCollector {
    type Fruit = SortedSegmentFruit;

    #[inline]
    fn collect(&mut self, doc: DocId, score: Score) {
        if self.error.is_some() {
            return;
        }
        self.total_matches += 1;
        if self.expose_score {
            let s64 = score as f64;
            self.max_score = Some(self.max_score.map_or(s64, |m| m.max(s64)));
        }
        let after = self.search_after.as_ref();
        if let Some(order) = self.readers.get(&self.sort_specs, after) {
            let addr = DocAddress::new(self.segment_ord, doc);
            if let Err(err) = order.collect(&mut self.heap, &self.sort_specs, after, addr, score) {
                self.error = Some(err.into());
            }
        }
    }

    fn collect_block(&mut self, docs: &[DocId]) {
        if docs.is_empty() || self.error.is_some() {
            return;
        }
        self.total_matches += docs.len() as u64;
        if self.expose_score {
            self.max_score = Some(self.max_score.map_or(0.0, |m| m.max(0.0)));
        }
        let after = self.search_after.as_ref();
        let Some(order) = self.readers.get(&self.sort_specs, after) else {
            return;
        };
        for &doc in docs {
            let addr = DocAddress::new(self.segment_ord, doc);
            if let Err(err) = order.collect(&mut self.heap, &self.sort_specs, after, addr, 0.0) {
                self.error = Some(err.into());
                return;
            }
        }
    }

    fn harvest(self) -> Self::Fruit {
        let mut candidates = self.heap.into_vec();
        let mut error = self.error;
        match self.readers.readers.into_inner() {
            Some(Err(err)) => error = Some(err),
            Some(Ok(SegmentOrder { ids: Some(ids), .. })) => {
                for candidate in &mut candidates {
                    match SegmentOrder::id_key(&ids, candidate.addr.doc_id) {
                        Ok(id) => candidate.keys.push(id),
                        Err(err) => {
                            error = Some(err.into());
                            break;
                        }
                    }
                }
            }
            _ => {}
        }
        SortedSegmentFruit {
            candidates,
            total_matches: self.total_matches,
            max_score: self.max_score,
            error,
        }
    }
}

pub fn cmp_sort_keys(a: &[SortValue], b: &[SortValue], specs: &[SortSpec]) -> Ordering {
    for ((va, vb), spec) in a.iter().zip(b.iter()).zip(specs.iter()) {
        let ord = va.cmp_with_order(vb, spec.is_desc(), spec.missing());
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

enum SegmentCollapseReader {
    I64(Option<tantivy::columnar::Column<i64>>),
    F64(Option<tantivy::columnar::Column<f64>>),
    Date(Option<tantivy::columnar::Column<tantivy::DateTime>>),
    Str(Option<tantivy::columnar::StrColumn>),
}

impl SegmentCollapseReader {
    fn open_cached(
        seg: &SegmentReader,
        field: &str,
        kind: FieldKind,
        cache: Option<&FastFieldCache>,
    ) -> Result<Self> {
        let ff = seg.fast_fields();
        Ok(match kind {
            FieldKind::I64 => Self::I64(match cache {
                Some(c) => c.get_i64(seg, field)?,
                None => ff.column_opt(field)?,
            }),
            FieldKind::F64 => Self::F64(match cache {
                Some(c) => c.get_f64(seg, field)?,
                None => ff.column_opt(field)?,
            }),
            FieldKind::Date => Self::Date(match cache {
                Some(c) => c.get_date(seg, field)?,
                None => ff.column_opt(field)?,
            }),
            FieldKind::Keyword | FieldKind::Text => Self::Str(match cache {
                Some(c) => c.get_str(seg, field)?,
                None => ff.str(field)?,
            }),
            FieldKind::Bool => Self::I64(None),
        })
    }

    fn extract_key(&self, doc: DocId) -> tantivy::Result<CollapseKey> {
        Ok(match self {
            Self::I64(Some(c)) => c
                .first(doc)
                .map(CollapseKey::I64)
                .unwrap_or(CollapseKey::Missing),
            Self::F64(Some(c)) => c
                .first(doc)
                .map(|v| CollapseKey::F64Bits(v.to_bits()))
                .unwrap_or(CollapseKey::Missing),
            Self::Date(Some(c)) => c
                .first(doc)
                .map(|dt| CollapseKey::DateNs(dt.into_timestamp_nanos()))
                .unwrap_or(CollapseKey::Missing),
            Self::Str(Some(c)) => c
                .term_ords(doc)
                .next()
                .map(|ord| decode_ordinal(c, ord))
                .transpose()?
                .map_or(CollapseKey::Missing, CollapseKey::Str),
            _ => CollapseKey::Missing,
        })
    }
}

enum SegmentSortCol {
    Score,
    Doc,
    I64(Option<tantivy::columnar::Column<i64>>),
    F64(Option<tantivy::columnar::Column<f64>>),
    Bool(Option<tantivy::columnar::Column<bool>>),
    Date(Option<tantivy::columnar::Column<tantivy::DateTime>>),
    Str(Option<tantivy::columnar::StrColumn>),
}

pub(crate) struct SegmentSortReaders {
    cols: Vec<SegmentSortCol>,
}

impl SegmentSortReaders {
    pub(crate) fn open_cached(
        seg: &SegmentReader,
        specs: &[SortSpec],
        cache: Option<&FastFieldCache>,
    ) -> tantivy::Result<Self> {
        let ff = seg.fast_fields();
        let mut cols = Vec::with_capacity(specs.len());
        for spec in specs {
            let col = match spec {
                SortSpec::Score { .. } => SegmentSortCol::Score,
                SortSpec::Doc { .. } => SegmentSortCol::Doc,
                SortSpec::Id { .. } => SegmentSortCol::Str(match cache {
                    Some(c) => c.get_str(seg, FIELD_ID)?,
                    None => ff.str(FIELD_ID)?,
                }),
                SortSpec::Field { name, kind, .. } => match kind {
                    FieldKind::I64 => SegmentSortCol::I64(match cache {
                        Some(c) => c.get_i64(seg, name)?,
                        None => ff.column_opt(name)?,
                    }),
                    FieldKind::F64 => SegmentSortCol::F64(match cache {
                        Some(c) => c.get_f64(seg, name)?,
                        None => ff.column_opt(name)?,
                    }),
                    FieldKind::Bool => SegmentSortCol::Bool(match cache {
                        Some(c) => c.get_bool(seg, name)?,
                        None => ff.column_opt(name)?,
                    }),
                    FieldKind::Date => SegmentSortCol::Date(match cache {
                        Some(c) => c.get_date(seg, name)?,
                        None => ff.column_opt(name)?,
                    }),
                    FieldKind::Keyword | FieldKind::Text => SegmentSortCol::Str(match cache {
                        Some(c) => c.get_str(seg, name)?,
                        None => ff.str(name)?,
                    }),
                },
            };
            cols.push(col);
        }
        Ok(Self { cols })
    }

    #[inline]
    fn extract_col_value(
        col: &SegmentSortCol,
        doc: DocId,
        score: Score,
    ) -> std::io::Result<SortValue> {
        Ok(match col {
            SegmentSortCol::Score => SortValue::F64(score as f64),
            SegmentSortCol::Doc => SortValue::I64(doc as i64),
            // Full columns have exactly one row per document.
            SegmentSortCol::I64(Some(c)) if c.get_cardinality() == Cardinality::Full => {
                SortValue::I64(c.values.get_val(doc))
            }
            SegmentSortCol::I64(Some(c)) => c
                .first(doc)
                .map(SortValue::I64)
                .unwrap_or(SortValue::Missing),
            SegmentSortCol::F64(Some(c)) => c
                .first(doc)
                .map(SortValue::F64)
                .unwrap_or(SortValue::Missing),
            SegmentSortCol::Bool(Some(c)) => c
                .first(doc)
                .map(|b| SortValue::I64(if b { 1 } else { 0 }))
                .unwrap_or(SortValue::Missing),
            SegmentSortCol::Date(Some(c)) => c
                .first(doc)
                .map(|dt| SortValue::I64(dt.into_timestamp_millis()))
                .unwrap_or(SortValue::Missing),
            SegmentSortCol::Str(Some(c)) => c
                .term_ords(doc)
                .next()
                .map(|ord| decode_ordinal(c, ord))
                .transpose()?
                .map_or(SortValue::Missing, SortValue::Str),
            _ => SortValue::Missing,
        })
    }

    #[inline]
    pub(super) fn extract_sort_keys(&self, doc: DocId, score: Score) -> std::io::Result<SortKeys> {
        match self.cols.as_slice() {
            [col] => Ok(SortKeys::Single(Self::extract_col_value(col, doc, score)?)),
            _ => Ok(SortKeys::Multi(self.extract_keys(doc, score)?)),
        }
    }

    pub(crate) fn extract_keys(&self, doc: DocId, score: Score) -> std::io::Result<Vec<SortValue>> {
        self.cols
            .iter()
            .map(|col| Self::extract_col_value(col, doc, score))
            .collect()
    }
}

pub(super) fn hydrate_hit(
    ctx: HitContext<'_>,
    addr: DocAddress,
    score: Option<f64>,
    sort: Option<Vec<SortValue>>,
    collapse: Option<CollapsedField>,
    inner_hits: Option<BTreeMap<String, InnerHits>>,
) -> Result<SearchHit> {
    let HitContext {
        searcher,
        schema,
        index_name,
        source_filter,
        hl_req,
        hl_spec,
    } = ctx;
    let doc: TantivyDocument = searcher.doc(addr)?;
    let id = doc
        .get_first(schema.id_field)
        .and_then(|v| v.as_str())
        .ok_or_else(|| AppError::Internal(format!("missing stored id in {index_name}")))?
        .to_string();

    let raw_source = doc
        .get_first(schema.source_field)
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            AppError::Internal(format!("missing stored source for {index_name}/{id}"))
        })?;

    let source_error = |err| {
        AppError::Internal(format!(
            "invalid stored source for {index_name}/{id}: {err}"
        ))
    };
    let (filtered_source, highlight) = match (hl_req, hl_spec) {
        (Some(req), Some(spec)) => {
            let source = serde_json::from_str(raw_source).map_err(source_error)?;
            let highlight = req.highlight_source(&source, spec);
            (source_filter.apply(source), highlight)
        }
        _ => (
            source_filter
                .read_source(raw_source)
                .map_err(source_error)?,
            None,
        ),
    };

    Ok(SearchHit {
        index: index_name.to_string(),
        id,
        score,
        source: filtered_source,
        sort,
        highlight,
        collapse,
        inner_hits,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tantivy::merge_policy::NoMergePolicy;
    use tantivy::query::{AllQuery, EmptyQuery, TermQuery};
    use tantivy::schema::IndexRecordOption;
    use tantivy::{Index, ReloadPolicy, Term};

    #[test]
    fn owned_sort_and_collapse_keys_reuse_string_storage() {
        let sort = String::from("doc42");
        let group = String::from("red");
        let sort_ptr = sort.as_ptr();
        let group_ptr = group.as_ptr();
        let value = Value::from(SortValue::Str(sort));
        let field = CollapseKey::Str(group).into_es_field_value().unwrap();
        assert_eq!(value.as_str().unwrap().as_ptr(), sort_ptr);
        assert_eq!(field.as_str().unwrap().as_ptr(), group_ptr);
    }

    #[test]
    fn source_filter_keeps_dotted_parents_and_reuses_their_storage() {
        let filter = SourceFilter::Filter {
            includes: vec!["foo.bar".into(), "baz".into()],
            excludes: vec!["baz".into()],
        };
        let source = json!({"f":1,"foo":{"bar":"value"},"baz":2,"foobar":3});
        let ptr = source["foo"]["bar"].as_str().unwrap().as_ptr();
        let decoded = filter.read_source(&source.to_string()).unwrap().unwrap();
        let out = filter.apply(source).unwrap();
        assert_eq!(decoded, out);
        assert_eq!(out, json!({"foo":{"bar":"value"}}));
        assert_eq!(out["foo"]["bar"].as_str().unwrap().as_ptr(), ptr);
    }

    #[test]
    fn filtered_source_skips_nested_values_and_decodes_escaped_keys() {
        let raw = r#"{"ignored":{"a":[1,2,{"x":true}]},"a\u002eb":"keep","other":false}"#;
        let filter = SourceFilter::from_es(Some(&json!({"includes": "a.b"}))).unwrap();
        assert_eq!(
            filter.read_source(raw).unwrap(),
            Some(json!({"a.b":"keep"}))
        );
        assert_eq!(SourceFilter::None.read_source(raw).unwrap(), None);
        let filter = SourceFilter::from_es(Some(&json!({"excludes":["ignored","other"]}))).unwrap();
        assert_eq!(
            filter.read_source(raw).unwrap(),
            Some(json!({"a.b":"keep"}))
        );
    }

    #[test]
    fn top_k_heap_keeps_smallest_elements_in_order() {
        let mut heap = TopKHeap::new(3);
        for v in [9, 1, 7, 3, 2, 8, 1, 5, 0, 4] {
            heap.push_with(v, |a, b| a.cmp(b));
        }
        assert_eq!(heap.into_sorted_vec(|a, b| a.cmp(b)), vec![0, 1, 1]);

        let mut empty = TopKHeap::new(0);
        empty.push_with(42, |a, b| a.cmp(b));
        assert!(empty.into_vec().is_empty());

        let mut large_limit = TopKHeap::new(10);
        for v in [3, 1, 2] {
            large_limit.push_with(v, |a, b| b.cmp(a));
        }
        assert_eq!(large_limit.into_sorted_vec(|a, b| b.cmp(a)), vec![3, 2, 1]);
    }

    #[test]
    fn lazy_fast_field_open_and_cache_reuse_across_segments() {
        let mapping = json!({
            "properties": {
                "fid": { "type": "long", "doc_values": false },
                "start_idx": { "type": "long" },
                "cik": { "type": "long" },
                "text_content": { "type": "text" }
            }
        });
        let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        crate::engine::schema::register_analyzers(&index);
        let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
        writer.set_merge_policy(Box::new(NoMergePolicy));

        // Commit 3 separate segments with piecewise-linear start_idx values.
        for seg_idx in 0..3i64 {
            let fid = 1000 + seg_idx;
            for i in 0..20i64 {
                let doc_id = format!("seg{seg_idx}_doc{i}");
                let src = json!({
                    "fid": fid,
                    "start_idx": (20 - i) * 100 + seg_idx,
                    "cik": 500 + seg_idx,
                    "text_content": "gross margin revenue"
                });
                let doc = schema.build_document(&doc_id, &src).unwrap();
                writer.add_document(doc).unwrap();
            }
            writer.commit().unwrap();
        }

        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .unwrap();
        let searcher = reader.searcher();
        assert_eq!(searcher.segment_readers().len(), 3);

        let cache = Arc::new(FastFieldCache::new());
        let sort_specs =
            SortSpec::parse_es_sort(&json!([{"start_idx": {"order": "asc"}}]), &schema).unwrap();

        let defaults = SearchContext {
            hit: HitContext {
                searcher: &searcher,
                schema: &schema,
                index_name: "filings",
                source_filter: &SourceFilter::All,
                hl_req: None,
                hl_spec: None,
            },
            query: &EmptyQuery,
            from: 0,
            size: 10,
            track_total_hits: true,
            track_scores: false,
            force_scoring_for_filter: false,
            sort_specs: &sort_specs,
            has_explicit_sort: true,
            search_after: None,
            collapse: None,
            fast_field_cache: Some(&cache),
        };
        // 1. EmptyQuery (0 matching docs across all 3 segments) must NOT open any fast-field column.
        let empty = execute_single_index_hits(defaults, None).unwrap();
        assert!(empty.hits.is_empty());
        assert_eq!(empty.total, 0);
        assert_eq!(cache.miss_count(), 0);
        assert_eq!(cache.hit_count(), 0);
        assert_eq!(cache.len(), 0);

        // 2. Single-segment query (fid = 1001) must open ONLY the 1 matching segment.
        let fid_field = schema.field_handle("fid").unwrap();
        let seg1_query = TermQuery::new(
            Term::from_field_i64(fid_field, 1001),
            IndexRecordOption::Basic,
        );
        let single = execute_single_index_hits(
            SearchContext {
                query: &seg1_query,
                from: 2,
                size: 5,
                ..defaults
            },
            None,
        )
        .unwrap();
        assert_eq!(single.total, 20);
        assert!(single.max_score.is_none());
        assert_eq!(single.hits.len(), 5);
        assert_eq!(cache.miss_count(), 1);
        assert_eq!(cache.hit_count(), 0);
        assert_eq!(cache.len(), 1);
        let start_vals: Vec<i64> = single
            .hits
            .iter()
            .map(|h| match h.sort.as_ref().unwrap()[0] {
                SortValue::I64(v) => v,
                _ => panic!("expected i64 sort value"),
            })
            .collect();
        // start_idx values in seg 1 are 101, 201, ..., 2001; skip 2 take 5 -> 301..=701.
        assert_eq!(start_vals, vec![301, 401, 501, 601, 701]);

        // 3. Repeat same query -> 100% cache hit, 0 new misses.
        let repeated = execute_single_index_hits(
            SearchContext {
                query: &seg1_query,
                from: 2,
                size: 5,
                ..defaults
            },
            None,
        )
        .unwrap();
        assert_eq!(repeated.total, 20);
        assert_eq!(repeated.hits.len(), 5);
        assert_eq!(cache.miss_count(), 1);
        assert_eq!(cache.hit_count(), 1);

        // 4. AllQuery matches all 3 segments -> 2 new misses (segs 0 & 2) + 1 hit (seg 1).
        let all = execute_single_index_hits(
            SearchContext {
                query: &AllQuery,
                size: 6,
                ..defaults
            },
            None,
        )
        .unwrap();
        assert_eq!(all.total, 60);
        assert_eq!(cache.miss_count(), 3);
        assert_eq!(cache.hit_count(), 2);
        assert_eq!(cache.len(), 3);
        let top6: Vec<i64> = all
            .hits
            .iter()
            .map(|h| match h.sort.as_ref().unwrap()[0] {
                SortValue::I64(v) => v,
                _ => panic!("expected i64 sort value"),
            })
            .collect();
        assert_eq!(top6, vec![100, 101, 102, 200, 201, 202]);

        // 5. search_after pagination across segments.
        let after = SearchAfter {
            keys: vec![SortValue::I64(200)].into(),
            include_equal: false,
        };
        let page = execute_single_index_hits(
            SearchContext {
                query: &AllQuery,
                size: 4,
                search_after: Some(&after),
                ..defaults
            },
            None,
        )
        .unwrap();
        assert_eq!(page.total, 60);
        let after_vals: Vec<i64> = page
            .hits
            .iter()
            .map(|h| match h.sort.as_ref().unwrap()[0] {
                SortValue::I64(v) => v,
                _ => panic!("expected i64 sort value"),
            })
            .collect();
        assert_eq!(after_vals, vec![201, 202, 300, 301]);
        // All 3 segments served from cache!
        assert_eq!(cache.miss_count(), 3);
        assert_eq!(cache.hit_count(), 5);

        // 6. Collapse + sort also lazily skips non-matching segments and uses cache.
        let col_spec = CollapseSpec::from_es(&json!({"field": "cik"}), 10, &schema).unwrap();
        let collapsed = execute_single_index_hits(
            SearchContext {
                query: &seg1_query,
                collapse: Some(&col_spec),
                ..defaults
            },
            None,
        )
        .unwrap();
        assert_eq!(collapsed.total, 20);
        assert_eq!(collapsed.hits.len(), 1);
        // Only seg1's `cik` column was opened (1 new miss); `start_idx` hit cache!
        assert_eq!(cache.miss_count(), 4);
        assert_eq!(cache.hit_count(), 6);

        // 7. Merging segments and calling retain_segments prunes stale segment entries.
        let seg_ids: Vec<_> = searcher
            .segment_readers()
            .iter()
            .map(|r| r.segment_id())
            .collect();
        writer.merge(&seg_ids).wait().unwrap();
        reader.reload().unwrap();
        let merged_searcher = reader.searcher();
        assert_eq!(merged_searcher.segment_readers().len(), 1);
        cache.retain_segments(&merged_searcher);
        assert_eq!(cache.len(), 0);
    }
}

//! Exact, paged bucket counts across all pinned readers. Only the best page
//! after the cursor is retained. Each request scans the matching documents.
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{json, Map, Value};
use tantivy::columnar::{Column, StrColumn};
use tantivy::query::EnableScoring;
use tantivy::{DateTime, DocId, SegmentReader, TERMINATED};

use super::{AggContext, PartialAggregation};
use crate::aggregation::CalendarInterval;
use crate::error::{AppError, Result};
use crate::fast_field_cache::decode_ordinal;
use crate::schema::FieldKind;
use crate::tz::TimeZone;

const MAX_PAGE: usize = 1000;
const MAX_SOURCES: usize = 4;
const MAX_COMBINATIONS: usize = 1024;
const MAX_KEY_BYTES: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Key {
    Missing,
    Number(i64),
    Text(Arc<str>),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Part {
    Asc(Key),
    Desc(Reverse<Key>),
}
impl Part {
    fn json(&self) -> Value {
        match self {
            Self::Asc(key) | Self::Desc(Reverse(key)) => match key {
                Key::Missing => Value::Null,
                Key::Number(n) => Value::from(*n),
                Key::Text(s) => Value::String(s.to_string()),
            },
        }
    }
}

struct Source<'a> {
    name: &'a str,
    field: &'a str,
    kind: Option<FieldKind>,
    desc: bool,
    missing: bool,
    calendar: Option<(CalendarInterval, Arc<TimeZone>)>,
}

fn flag(obj: &Map<String, Value>, key: &str) -> Result<bool> {
    match obj.get(key) {
        None => Ok(false),
        Some(v) => v
            .as_bool()
            .ok_or_else(|| AppError::Invalid(format!("composite {key} must be boolean"))),
    }
}

fn text<'a>(obj: &'a Map<String, Value>, key: &str) -> Result<&'a str> {
    obj.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AppError::Invalid(format!("composite requires a nonempty {key} string")))
}

fn single(raw: &Value) -> Result<(&str, &Value)> {
    raw.as_object()
        .filter(|o| o.len() == 1)
        .and_then(|o| o.iter().next())
        .filter(|(k, _)| !k.is_empty())
        .map(|(k, v)| (k.as_str(), v))
        .ok_or_else(|| {
            AppError::Invalid("each composite source needs one name and one source type".into())
        })
}

impl<'a> Source<'a> {
    fn parse(raw: &'a Value, shards: &[AggContext<'_>]) -> Result<Self> {
        let (name, def) = single(raw)?;
        let (op, raw) = single(def)?;
        let opts = raw.as_object().ok_or_else(|| {
            AppError::Invalid("composite source options must be an object".into())
        })?;
        if !matches!(op, "terms" | "date_histogram") {
            return Err(AppError::Invalid(format!(
                "unsupported composite source '{op}'"
            )));
        }
        for key in opts.keys() {
            if !(matches!(key.as_str(), "field" | "order" | "missing_bucket")
                || op == "date_histogram"
                    && matches!(key.as_str(), "calendar_interval" | "time_zone"))
            {
                return Err(AppError::Invalid(format!(
                    "unsupported composite {op} option '{key}'"
                )));
            }
        }
        let field = text(opts, "field")?;
        let desc = match opts.get("order") {
            None => false,
            Some(v) => match v.as_str() {
                Some("asc") => false,
                Some("desc") => true,
                _ => {
                    return Err(AppError::Invalid(
                        "composite order must be asc or desc".into(),
                    ))
                }
            },
        };
        let missing = flag(opts, "missing_bucket")?;
        let calendar = if op == "date_histogram" {
            let interval = text(opts, "calendar_interval")?.parse::<CalendarInterval>()?;
            let tz = opts
                .get("time_zone")
                .map(|_| text(opts, "time_zone"))
                .transpose()?;
            Some((interval, TimeZone::parse(tz)?))
        } else {
            None
        };
        let mut kind = None;
        for spec in shards.iter().filter_map(|s| s.schema.field_spec(field)) {
            if !spec.fast {
                return Err(AppError::Invalid(format!(
                    "composite field '{field}' requires doc_values: true"
                )));
            }
            if kind.is_some_and(|k| k != spec.kind) {
                return Err(AppError::Invalid(format!(
                    "incompatible composite mappings for '{field}'"
                )));
            }
            if calendar.is_some() && spec.kind != FieldKind::Date {
                return Err(AppError::Invalid(format!(
                    "calendar source '{field}' requires a date field"
                )));
            }
            if !matches!(
                spec.kind,
                FieldKind::Keyword | FieldKind::I64 | FieldKind::Date
            ) {
                return Err(AppError::Invalid(format!(
                    "composite field '{field}' must be keyword, integer or date"
                )));
            }
            kind = Some(spec.kind);
        }
        Ok(Self {
            name,
            field,
            kind,
            desc,
            missing,
            calendar,
        })
    }

    fn part(&self, key: Key) -> Part {
        if self.desc {
            Part::Desc(Reverse(key))
        } else {
            Part::Asc(key)
        }
    }

    fn cursor(&self, after: &Map<String, Value>) -> Result<Part> {
        let bad =
            || AppError::Invalid(format!("invalid composite after value for '{}'", self.name));
        let value = after.get(self.name).ok_or_else(bad)?;
        let key = match (self.kind, value) {
            (_, Value::Null) if self.missing => Key::Missing,
            (Some(FieldKind::Keyword) | None, Value::String(s))
                if self.calendar.is_none() && s.len() <= MAX_KEY_BYTES =>
            {
                Key::Text(Arc::from(s.as_str()))
            }
            (Some(FieldKind::I64 | FieldKind::Date) | None, Value::Number(n)) => {
                Key::Number(n.as_i64().ok_or_else(bad)?)
            }
            _ => return Err(bad()),
        };
        Ok(self.part(key))
    }

    fn open(&self, ctx: &AggContext<'_>, seg: &SegmentReader) -> Result<Reader> {
        let f = self.field;
        let ff = seg.fast_fields();
        let cache = ctx.fast_field_cache;
        let reader = match ctx.schema.field_spec(f).map(|s| s.kind) {
            Some(FieldKind::I64) => match cache {
                Some(c) => c.get_i64(seg, f)?,
                None => ff.column_opt(f)?,
            }
            .map(Reader::Long),
            Some(FieldKind::Keyword) => match cache {
                Some(c) => c.get_str(seg, f)?,
                None => ff.str(f)?,
            }
            .map(Reader::Text),
            Some(FieldKind::Date) => match cache {
                Some(c) => c.get_date(seg, f)?,
                None => ff.column_opt(f)?,
            }
            .map(Reader::Date),
            _ => None,
        };
        Ok(reader.unwrap_or(Reader::Absent))
    }

    fn read(&self, reader: &Reader, doc: DocId, out: &mut Vec<Part>) -> Result<()> {
        out.clear();
        let mut push = |key| {
            let part = self.part(key);
            // Values from the same column may repeat, particularly after
            // calendar rounding. Count each (document, bucket) only once.
            if out.last() != Some(&part) {
                out.push(part);
            }
            if out.len() > MAX_COMBINATIONS {
                return Err(too_many_values());
            }
            Ok(())
        };
        match reader {
            Reader::Absent => {}
            Reader::Long(c) => {
                for n in c.values_for_doc(doc) {
                    push(Key::Number(n))?;
                }
            }
            Reader::Text(c) => {
                for ord in c.term_ords(doc) {
                    let value = decode_ordinal(c, ord)?;
                    if value.len() > MAX_KEY_BYTES {
                        return Err(AppError::Invalid(
                            "composite keyword exceeds 4096 bytes".into(),
                        ));
                    }
                    push(Key::Text(Arc::from(value)))?;
                }
            }
            Reader::Date(c) => {
                for date in c.values_for_doc(doc) {
                    let mut ms = date.into_timestamp_millis();
                    if let Some((interval, tz)) = &self.calendar {
                        ms = interval.bucket_start_ms(ms, tz).ok_or_else(|| {
                            AppError::Invalid("cannot round composite date".into())
                        })?;
                    }
                    push(Key::Number(ms))?;
                }
            }
        }
        if out.is_empty() && self.missing {
            out.push(self.part(Key::Missing));
        }
        if out.len() > 1 {
            out.sort_unstable();
            out.dedup();
        }
        Ok(())
    }
}

enum Reader {
    Absent,
    Long(Column<i64>),
    Text(StrColumn),
    Date(Column<DateTime>),
}

fn too_many_values() -> AppError {
    AppError::Invalid(format!(
        "composite exceeds {MAX_COMBINATIONS} values or combinations per document"
    ))
}

struct Page {
    size: usize,
    after: Option<Vec<Part>>,
    counts: BTreeMap<Vec<Part>, u64>,
}

impl Page {
    fn collect(&mut self, values: &[Vec<Part>], key: &mut Vec<Part>) {
        if let Some((next, rest)) = values.split_first() {
            for value in next {
                key.push(value.clone());
                self.collect(rest, key);
                key.pop();
            }
            return;
        }
        if self
            .after
            .as_ref()
            .is_some_and(|after| key.as_slice() <= after.as_slice())
        {
            return;
        }
        // The worst retained key can only improve. A discarded key cannot
        // become eligible later, even in a different segment or index.
        if self.counts.len() == self.size
            && self
                .counts
                .last_key_value()
                .is_some_and(|(last, _)| key.as_slice() > last.as_slice())
        {
            return;
        }
        if let Some(n) = self.counts.get_mut(key.as_slice()) {
            *n += 1;
            return;
        }
        if self.counts.len() == self.size {
            self.counts.pop_last();
        }
        self.counts.insert(key.clone(), 1);
    }
}

pub(super) fn execute(
    obj: &Map<String, Value>,
    shards: &[AggContext<'_>],
) -> Result<PartialAggregation<Value>> {
    let raw = obj["composite"]
        .as_object()
        .ok_or_else(|| AppError::Invalid("composite must be an object".into()))?;
    for k in raw.keys() {
        if !matches!(k.as_str(), "sources" | "size" | "after") {
            return Err(AppError::Invalid(format!(
                "unsupported composite option '{k}'"
            )));
        }
    }
    let size = match raw.get("size") {
        None => 10,
        Some(v) => v
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| (1..=MAX_PAGE).contains(n))
            .ok_or_else(|| AppError::Invalid(format!("composite size must be 1-{MAX_PAGE}")))?,
    };
    let items = raw
        .get("sources")
        .and_then(Value::as_array)
        .filter(|v| (1..=MAX_SOURCES).contains(&v.len()))
        .ok_or_else(|| AppError::Invalid(format!("composite requires 1-{MAX_SOURCES} sources")))?;
    let mut sources = Vec::<Source>::new();
    for item in items {
        let source = Source::parse(item, shards)?;
        if sources.iter().any(|s| s.name == source.name) {
            return Err(AppError::Invalid(format!(
                "duplicate composite source '{}'",
                source.name
            )));
        }
        sources.push(source);
    }
    let after = raw
        .get("after")
        .map(|v| {
            let map = v
                .as_object()
                .filter(|m| m.len() == sources.len())
                .ok_or_else(|| {
                    AppError::Invalid(
                        "composite after requires exactly one value per source".into(),
                    )
                })?;
            sources
                .iter()
                .map(|s| s.cursor(map))
                .collect::<Result<Vec<_>>>()
        })
        .transpose()?;
    let mut page = Page {
        size,
        after,
        counts: BTreeMap::new(),
    };
    let mut values = vec![Vec::new(); sources.len()];
    let mut key = Vec::with_capacity(sources.len());
    let mut total = 0;
    for ctx in shards {
        let scoring = if ctx.force_scoring {
            EnableScoring::enabled_from_searcher(ctx.searcher)
        } else {
            EnableScoring::disabled_from_searcher(ctx.searcher)
        };
        let weight = ctx.query.weight(scoring)?;
        for seg in ctx.searcher.segment_readers() {
            let mut scorer = weight.scorer(seg, 1.)?;
            let mut doc = scorer.doc();
            if doc == TERMINATED {
                continue;
            }
            let readers = sources
                .iter()
                .map(|s| s.open(ctx, seg))
                .collect::<Result<Vec<_>>>()?;
            while doc != TERMINATED {
                if !seg.is_deleted(doc) {
                    total += 1;
                    let mut combinations = 1;
                    for ((src, reader), out) in sources.iter().zip(&readers).zip(&mut values) {
                        src.read(reader, doc, out)?;
                        combinations *= out.len();
                        if combinations == 0 {
                            break;
                        }
                        if combinations > MAX_COMBINATIONS {
                            return Err(too_many_values());
                        }
                    }
                    if combinations != 0 {
                        page.collect(&values, &mut key);
                    }
                }
                doc = scorer.advance();
            }
        }
    }
    let mut buckets = Vec::with_capacity(page.counts.len());
    for (parts, count) in page.counts {
        let key: Map<String, Value> = sources
            .iter()
            .zip(parts)
            .map(|(s, p)| (s.name.into(), p.json()))
            .collect();
        buckets.push(json!({"key":key,"doc_count":count}));
    }
    let mut value = Map::new();
    if let Some(last) = buckets.last() {
        value.insert("after_key".into(), last["key"].clone());
    }
    value.insert("buckets".into(), Value::Array(buckets));
    Ok(PartialAggregation {
        value: Value::Object(value),
        total: Some(total),
    })
}

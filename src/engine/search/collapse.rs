//! Parse field collapse options, select group heads and expand their inner hits.

use std::cmp::Ordering;
use std::collections::{hash_map::Entry, BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use chrono::{DateTime as ChronoDateTime, Utc};
use serde_json::Value;
use tantivy::query::EnableScoring;
use tantivy::{DocAddress, DocId, Score, SegmentReader};

use super::{
    cmp_sort_keys, hydrate_hit, HitContext, HitPhaseTimings, HitResult, SearchContext, SearchHit,
    SegmentSortReaders, SortSpec, SortValue, SourceFilter, TopKHeap,
};
use crate::engine::fast_field_cache::{decode_ordinal, FastFieldCache};
use crate::engine::highlight::HighlightRequest;
use crate::engine::schema::{CompiledSchema, FieldKind};
use crate::error::{AppError, Result};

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
            let mut total_window = 0usize;
            if items.len() > 16 {
                return Err(AppError::Invalid(
                    "collapse supports up to 16 inner_hits definitions".into(),
                ));
            }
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
                if size > 0 {
                    total_window += from + size;
                }
                if outer_size.saturating_mul(total_window) > 100_000 {
                    return Err(AppError::Invalid(
                        "combined inner_hits windows exceed 100000 candidates".into(),
                    ));
                }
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
}

fn compare_heads(a: &GroupState, b: &GroupState, specs: &[SortSpec]) -> Ordering {
    cmp_sort_keys(&a.head_keys, &b.head_keys, specs).then_with(|| a.head.key().cmp(&b.head.key()))
}

// Both passes use the same pinned readers, live docs and scoring mode.
fn visit_collapsed(
    contexts: &[SearchContext<'_>],
    collapse: &CollapseSpec,
    score: bool,
    inner: bool,
    mut visit: impl FnMut(CollapseKey, GroupMember, &[SegmentSortReaders]) -> Result<()>,
) -> Result<()> {
    for (shard, ctx) in contexts.iter().enumerate() {
        let searcher = ctx.hit.searcher;
        let cache = ctx.fast_field_cache.map(Arc::as_ref);
        let weight = ctx.query.weight(if score {
            EnableScoring::enabled_from_searcher(searcher)
        } else {
            EnableScoring::disabled_from_searcher(searcher)
        })?;
        for (seg_ord, seg) in searcher.segment_readers().iter().enumerate() {
            let mut scorer = weight.scorer(seg, 1.0)?;
            let mut doc = scorer.doc();
            if doc == tantivy::TERMINATED {
                continue;
            }
            let key_reader =
                SegmentCollapseReader::open_cached(seg, &collapse.field, collapse.kind, cache)?;
            let sorts = if inner {
                ctx.collapse
                    .unwrap_or(collapse)
                    .inner_hits
                    .iter()
                    .map(|ih| SegmentSortReaders::open_cached(seg, &ih.sort, cache))
                    .collect::<tantivy::Result<Vec<_>>>()?
            } else {
                vec![SegmentSortReaders::open_cached(seg, ctx.sort_specs, cache)?]
            };
            while doc != tantivy::TERMINATED {
                if !seg.is_deleted(doc) {
                    let member = GroupMember {
                        shard,
                        addr: DocAddress::new(seg_ord as u32, doc),
                        score: if score { scorer.score() } else { 0.0 },
                    };
                    visit(
                        key_reader.extract_key(doc, &collapse.field)?,
                        member,
                        &sorts,
                    )?;
                }
                doc = scorer.advance();
            }
        }
    }
    Ok(())
}

pub(in crate::engine) fn execute_collapsed(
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

    let mut groups: HashMap<CollapseKey, GroupState> = HashMap::new();
    let mut total_matches = 0u64;
    let mut max_score: Option<f64> = None;
    let limit = from + size;
    let cursor = contexts[0].search_after.is_some();
    visit_collapsed(
        contexts,
        collapse,
        compute_score,
        false,
        |key, member, readers| {
            total_matches += 1;
            if expose_score {
                let score = member.score as f64;
                max_score = Some(max_score.map_or(score, |m| m.max(score)));
            }
            if size == 0 {
                return Ok(());
            }
            let candidate = GroupState {
                head: member,
                head_keys: readers[0].extract_keys(member.addr.doc_id, member.score)?,
            };
            match groups.entry(key) {
                Entry::Vacant(e) => {
                    e.insert(candidate);
                }
                Entry::Occupied(mut e) => {
                    if compare_heads(&candidate, e.get(), sort_specs).is_lt() {
                        e.insert(candidate);
                    }
                }
            }
            // Once K better distinct heads exist they can only improve. A discarded
            // key can still re-enter with a later, better head. Cursors have to be
            // checked against the final winner, so keep those keys until then.
            if !cursor && groups.len() >= 2 * limit {
                let mut batch: Vec<_> = groups.drain().collect();
                batch.select_nth_unstable_by(limit, |a, b| compare_heads(&a.1, &b.1, sort_specs));
                groups.extend(batch.into_iter().take(limit));
            }
            Ok(())
        },
    )?;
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
    ordered.sort_by(|a, b| compare_heads(&a.1, &b.1, sort_specs));
    let page: Vec<_> = ordered.into_iter().skip(from).take(size).collect();
    // Revisit only the requested groups for inner ranking, including members
    // that preceded the winning head. Never retain every matching passage.
    let mut inner: HashMap<_, _> = HashMap::new();
    if !page.is_empty() && !collapse.inner_hits.is_empty() {
        for (key, _) in &page {
            inner.insert(
                key,
                collapse
                    .inner_hits
                    .iter()
                    .map(InnerPage::new)
                    .collect::<Vec<_>>(),
            );
        }
        visit_collapsed(
            contexts,
            collapse,
            compute_score,
            true,
            |key, member, readers| {
                if let Some(pages) = inner.get_mut(&key) {
                    for ((page, ih), reader) in
                        pages.iter_mut().zip(&collapse.inner_hits).zip(readers)
                    {
                        page.push(member, ih, reader)?;
                    }
                }
                Ok(())
            },
        )?;
    }
    let mut hits = Vec::with_capacity(page.len());
    for (ckey, group) in &page {
        let field = CollapsedField {
            name: collapse.field.clone(),
            key: ckey.clone(),
        };
        let inner_hits_map = inner
            .remove(ckey)
            .map(|pages| {
                pages
                    .into_iter()
                    .zip(&collapse.inner_hits)
                    .map(|(page, ih)| Ok((ih.name.clone(), page.finish(contexts, ih)?)))
                    .collect::<Result<BTreeMap<_, _>>>()
            })
            .transpose()?;
        let hit_score = if expose_score {
            Some(group.head.score as f64)
        } else {
            None
        };
        let sort_out = if has_explicit_sort {
            Some(group.head_keys.clone())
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

type RankedMember = (GroupMember, Vec<SortValue>);
struct InnerPage {
    total: u64,
    max_score: Option<f64>,
    best: TopKHeap<RankedMember>,
}
impl InnerPage {
    fn new(ih: &InnerHitsSpec) -> Self {
        Self {
            total: 0,
            max_score: None,
            best: TopKHeap::new(if ih.size == 0 { 0 } else { ih.from + ih.size }),
        }
    }
    fn compare(a: &RankedMember, b: &RankedMember, ih: &InnerHitsSpec) -> Ordering {
        cmp_sort_keys(&a.1, &b.1, &ih.sort).then_with(|| a.0.key().cmp(&b.0.key()))
    }
    fn push(
        &mut self,
        member: GroupMember,
        ih: &InnerHitsSpec,
        reader: &SegmentSortReaders,
    ) -> Result<()> {
        self.total += 1;
        if SortSpec::includes_score(&ih.sort) {
            let score = member.score as f64;
            self.max_score = Some(self.max_score.map_or(score, |m| m.max(score)));
        }
        if ih.size != 0 {
            let keys = reader.extract_keys(member.addr.doc_id, member.score)?;
            self.best
                .push_with((member, keys), |a, b| Self::compare(a, b, ih));
        }
        Ok(())
    }
    fn finish(self, contexts: &[SearchContext<'_>], ih: &InnerHitsSpec) -> Result<InnerHits> {
        let Self {
            total,
            max_score,
            best,
        } = self;
        let expose_score = SortSpec::includes_score(&ih.sort);
        let ranked = best.into_sorted_vec(|a, b| Self::compare(a, b, ih));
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

    fn extract_key(&self, doc: DocId, field: &str) -> Result<CollapseKey> {
        fn single<T>(mut values: impl Iterator<Item = T>, field: &str) -> Result<Option<T>> {
            let first = values.next();
            if values.next().is_some() {
                return Err(AppError::IllegalArgument(format!(
                    "collapse field '{field}' must be single-valued"
                )));
            }
            Ok(first)
        }
        let key = match self {
            Self::I64(Some(c)) => single(c.values_for_doc(doc), field)?.map(CollapseKey::I64),
            Self::F64(Some(c)) => {
                single(c.values_for_doc(doc), field)?.map(|v| CollapseKey::F64Bits(v.to_bits()))
            }
            Self::Date(Some(c)) => single(c.values_for_doc(doc), field)?
                .map(|dt| CollapseKey::DateNs(dt.into_timestamp_nanos())),
            Self::Str(Some(c)) => single(c.term_ords(doc), field)?
                .map(|ord| decode_ordinal(c, ord))
                .transpose()?
                .map(CollapseKey::Str),
            _ => None,
        };
        Ok(key.unwrap_or(CollapseKey::Missing))
    }
}

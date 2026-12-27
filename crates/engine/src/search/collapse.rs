//! Parse field collapse options, select group heads and expand their inner hits.

mod inner_hits;
mod options;
mod reader;

pub use options::{Collapse, InnerHitsRequest};
pub(crate) use options::{CollapseInput, CollapseSpec};
use reader::SegmentCollapseReader;

use std::cmp::Ordering;
use std::collections::{hash_map::Entry, BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Instant;

use chrono::{DateTime as ChronoDateTime, Utc};
use serde_json::Value;
use tantivy::query::EnableScoring;
use tantivy::{DocAddress, Score};

use super::{
    hydrate_hit, page_ids, HitPhaseTimings, HitResult, SearchContext, SearchHit,
    SegmentSortReaders, SortKeys, SortSpec,
};
use crate::error::{AppError, Result};

/// Value identifying a collapsed group.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CollapseKey {
    /// The collapse field has no value.
    Missing,
    /// Keyword value.
    Str(String),
    /// Signed integer value.
    I64(i64),
    /// Floating-point bits, recoverable with [`f64::from_bits`].
    F64Bits(u64),
    /// Nanoseconds since the Unix epoch.
    DateNs(i64),
}

impl CollapseKey {
    /// Render a value for Elasticsearch, omitting a missing key.
    pub fn to_es_field_value(&self) -> Option<Value> {
        self.clone().into_es_field_value()
    }

    /// Consume the key to render it, reusing owned keyword storage.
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

/// Identity of the group represented by a hit.
#[derive(Debug, Clone)]
pub struct CollapsedField {
    /// Mapped field used for grouping.
    pub name: String,
    /// Value shared by members of the group.
    pub key: CollapseKey,
}

/// One named page of members of a collapsed group.
#[derive(Debug, Clone)]
pub struct InnerHits<T = Value> {
    /// Matching group members before inner pagination.
    pub total: u64,
    /// Highest reported score, if available.
    pub max_score: Option<f64>,
    /// Group members in the requested inner sort order.
    pub hits: Vec<SearchHit<T>>,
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
    head_keys: SortKeys,
}

fn compare_heads(a: &GroupState, b: &GroupState, specs: &[SortSpec]) -> Ordering {
    a.head_keys
        .cmp_with(&b.head_keys, specs)
        .then_with(|| a.head.key().cmp(&b.head.key()))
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
        let cache = ctx.hit.fast_field_cache.map(Arc::as_ref);
        let weight = ctx.query.weight(if score {
            EnableScoring::enabled_from_searcher(searcher)
        } else {
            EnableScoring::disabled_from_searcher(searcher)
        })?;
        for (seg_ord, seg) in searcher.segment_readers().iter().enumerate() {
            let seg_ord = u32::try_from(seg_ord)
                .map_err(|_| AppError::Internal("segment ordinal out of range".into()))?;
            let mut scorer = weight.scorer(seg, 1.0)?;
            let mut doc = scorer.doc();
            if doc == tantivy::TERMINATED {
                continue;
            }
            let key_reader =
                SegmentCollapseReader::open_cached(seg, &collapse.field, collapse.kind, cache)?;
            let sorts = if inner {
                ctx.collapse
                    .map_or(collapse, |(spec, _)| spec)
                    .inner_hits
                    .iter()
                    .map(|ih| SegmentSortReaders::open_cached(seg, ih.sort.specs(), cache))
                    .collect::<tantivy::Result<Vec<_>>>()?
            } else {
                vec![SegmentSortReaders::open_cached(
                    seg,
                    ctx.sort.specs(),
                    cache,
                )?]
            };
            while doc != tantivy::TERMINATED {
                if !seg.is_deleted(doc) {
                    let member = GroupMember {
                        shard,
                        addr: DocAddress::new(seg_ord, doc),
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

pub(crate) fn execute_collapsed(
    contexts: &[SearchContext<'_>],
    collapse: &CollapseSpec,
) -> Result<HitResult> {
    let started = Instant::now();
    let SearchContext {
        from,
        size,
        scores,
        sort,
        ..
    } = contexts[0];
    let any_inner_needs_score = collapse
        .inner_hits
        .iter()
        .any(|ih| SortSpec::includes_score(ih.sort.specs()));
    let sort_specs = sort.specs();
    let expose_score = scores.returns_scores();
    let compute_score = scores.requires_scoring() || any_inner_needs_score;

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
                head_keys: readers[0].extract_sort_keys(member.addr.doc_id, member.score)?,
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
            search_ms: crate::millis(started.elapsed()),
            hydrate_ms: 0,
        },
    };
    if size == 0 {
        return Ok(finish(Vec::new()));
    }

    let mut ordered: Vec<_> = groups
        .into_iter()
        .filter(|(_, g)| {
            contexts[g.head.shard]
                .search_after
                .is_none_or(|after| after.accepts(g.head_keys.cmp_slice(&after.keys, sort_specs)))
        })
        .collect();
    ordered.sort_by(|a, b| compare_heads(&a.1, &b.1, sort_specs));
    let page: Vec<_> = ordered.into_iter().skip(from).take(size).collect();
    let mut inner = inner_hits::collect(contexts, collapse, compute_score, &page)?.into_iter();
    let mut ids = page_ids(
        |slot| contexts[slot].hit,
        page.iter()
            .map(|(_, group)| (group.head.shard, group.head.addr)),
    )?;
    let mut hits = Vec::with_capacity(page.len());
    for (key, group) in page {
        let field = CollapsedField {
            name: collapse.field.clone(),
            key,
        };
        let inner_hits_map = inner
            .next()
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
        let sort_out = if sort.is_explicit() {
            Some(group.head_keys.into_vec())
        } else {
            None
        };

        let mut hit = hydrate_hit(
            contexts[group.head.shard].hit,
            group.head.addr,
            hit_score,
            sort_out,
            ids.next(),
        )?;
        hit.collapse = Some(field);
        hit.inner_hits = inner_hits_map;
        hits.push(hit);
    }

    Ok(finish(hits))
}

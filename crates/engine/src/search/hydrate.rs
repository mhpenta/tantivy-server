//! Materialize only the selected hits, using the same reader that collected them.

use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Instant;
use tantivy::schema::{Field, Value as TantivyValue};
use tantivy::{DocAddress, Score, Searcher, TantivyDocument};

use super::{
    collector::SortedCandidates, page_ids, HighlightContext, HitContext, HitPhaseTimings,
    HitResult, SearchContext, SearchHit, SortValue, SourceFilter,
};
use crate::error::{AppError, Result};
use crate::query::CompiledQuery;

/// Shard-local addresses are meaningful only on the pinned searcher. Collect
/// destinations from the final page, including any collapsed inner hits.
pub(crate) fn annotate_hits(
    compiled: &CompiledQuery,
    searcher: &Searcher,
    index: &str,
    hits: &mut [SearchHit<HitSource>],
) -> Result<()> {
    if !compiled.has_names() || hits.is_empty() {
        return Ok(());
    }
    let mut page = Vec::new();
    for hit in hits {
        if hit.index == index {
            page.push((hit.addr, &mut hit.matched_queries));
        }
        if let Some(groups) = &mut hit.inner_hits {
            for child in groups.values_mut().flat_map(|group| &mut group.hits) {
                if child.index == index {
                    page.push((child.addr, &mut child.matched_queries));
                }
            }
        }
    }
    let names = compiled.matched_queries(searcher, page.iter().map(|(addr, _)| *addr))?;
    for ((_, destination), matched) in page.into_iter().zip(names) {
        *destination = matched;
    }
    Ok(())
}

pub(super) fn hydrate_score_hits(
    ctx: SearchContext<'_>,
    top_docs: Vec<(Score, DocAddress)>,
    total: u64,
    search_ms: u64,
) -> Result<HitResult> {
    let t_hydrate = Instant::now();
    let max_score = top_docs.first().map(|(s, _)| *s as f64);
    let mut hits = Vec::with_capacity(ctx.size.min(top_docs.len()));
    let mut ids = page_ids(
        |_| ctx.hit,
        top_docs
            .iter()
            .skip(ctx.from)
            .take(ctx.size)
            .map(|&(_, addr)| (0, addr)),
    )?;
    for (score, addr) in top_docs.into_iter().skip(ctx.from).take(ctx.size) {
        let sort_out = if ctx.sort.is_explicit() {
            Some(vec![SortValue::F64(score as f64)])
        } else {
            None
        };
        hits.push(hydrate_hit(
            ctx.hit,
            addr,
            Some(score as f64),
            sort_out,
            ids.next(),
        )?);
    }
    let hydrate_ms = crate::millis(t_hydrate.elapsed());
    Ok(HitResult {
        hits,
        total,
        max_score,
        timings: HitPhaseTimings {
            search_ms,
            hydrate_ms,
        },
    })
}

pub(super) fn hydrate_sorted_hits(
    ctx: SearchContext<'_>,
    sorted: SortedCandidates,
    search_ms: u64,
) -> Result<HitResult> {
    let SortedCandidates {
        candidates,
        total_matches: total,
        max_score,
    } = sorted;
    let t_hydrate = Instant::now();
    let mut hits = Vec::with_capacity(ctx.size.min(candidates.len()));
    let mut ids = page_ids(
        |_| ctx.hit,
        candidates
            .iter()
            .skip(ctx.from)
            .take(ctx.size)
            .map(|cand| (0, cand.addr)),
    )?;
    for cand in candidates.into_iter().skip(ctx.from).take(ctx.size) {
        let hit_score = ctx.scores.returns_scores().then_some(f64::from(cand.score));
        let sort_out = if ctx.sort.is_explicit() || ctx.search_after.is_some() {
            Some(cand.keys.into_vec())
        } else {
            None
        };
        hits.push(hydrate_hit(
            ctx.hit,
            cand.addr,
            hit_score,
            sort_out,
            ids.next(),
        )?);
    }
    let hydrate_ms = crate::millis(t_hydrate.elapsed());
    Ok(HitResult {
        hits,
        total,
        max_score,
        timings: HitPhaseTimings {
            search_ms,
            hydrate_ms,
        },
    })
}

// Keep the document alive until the coordinator has selected the final page.
// The full source can then be decoded straight from Tantivy's buffer. Filtering
// and highlighting may already have produced a JSON value for this hit.
pub(crate) enum HitSource {
    Stored(TantivyDocument, Field),
    Projected(Value),
}

// JSON callers move an existing projection unchanged. Typed callers consume
// it with serde_json::from_value. Full documents bypass this conversion.
pub(crate) type DecodeProjected<T> = fn(Value) -> serde_json::Result<T>;

impl HitSource {
    pub(crate) fn decode<T: serde::de::DeserializeOwned>(
        self,
        index: &str,
        id: &str,
        projected: DecodeProjected<T>,
    ) -> Result<T> {
        let result = match self {
            Self::Stored(doc, field) => serde_json::from_str(stored_json(&doc, field, index, id)?),
            Self::Projected(value) => projected(value),
        };
        result.map_err(|source| {
            if source.is_data() {
                AppError::DocumentDecode {
                    index: index.into(),
                    id: id.into(),
                    source,
                }
            } else {
                AppError::InvalidStoredSource {
                    index: index.into(),
                    id: id.into(),
                    source,
                }
            }
        })
    }
}

fn stored_json<'a>(
    doc: &'a TantivyDocument,
    field: Field,
    index: &str,
    id: &str,
) -> Result<&'a str> {
    doc.get_first(field)
        .and_then(|v| v.as_str())
        .ok_or_else(|| AppError::Internal(format!("missing stored source for {index}/{id}")))
}

pub(crate) fn hydrate_hit(
    ctx: HitContext<'_>,
    addr: DocAddress,
    score: Option<f64>,
    sort: Option<Vec<SortValue>>,
    known_id: Option<String>,
) -> Result<SearchHit<HitSource>> {
    ctx.deadline.check()?;
    let (id, source, highlight) = if ctx.id_only() {
        let id = match known_id {
            Some(id) => id,
            None => ctx.document_id(addr)?,
        };
        (id, None, None)
    } else {
        let doc: TantivyDocument = ctx.searcher.doc(addr)?;
        let id = match known_id {
            Some(id) => id,
            None => ctx.stored_id(&doc)?,
        };
        let (source, highlight) = read_document(ctx, doc, &id)?;
        (id, source, highlight)
    };

    Ok(SearchHit {
        addr,
        matched_queries: Vec::new(),
        index: ctx.index_name.to_string(),
        id,
        score,
        source,
        sort,
        highlight,
        collapse: None,
        inner_hits: None,
    })
}

type DocumentFields = (Option<HitSource>, Option<BTreeMap<String, Vec<String>>>);

fn read_document(ctx: HitContext<'_>, doc: TantivyDocument, id: &str) -> Result<DocumentFields> {
    let HitContext {
        searcher,
        schema,
        index_name,
        source_filter,
        highlight,
        ..
    } = ctx;
    let source_error = |source| AppError::InvalidStoredSource {
        index: index_name.to_owned(),
        id: id.to_owned(),
        source,
    };
    let (source, highlight) = match (highlight, source_filter) {
        (None, SourceFilter::All) => (Some(HitSource::Stored(doc, schema.source_field)), None),
        (None, SourceFilter::None) => (None, None),
        (None, filter) => {
            let raw = stored_json(&doc, schema.source_field, index_name, id)?;
            let source = filter.read_source(raw).map_err(source_error)?;
            (source.map(HitSource::Projected), None)
        }
        (Some(HighlightContext { request, spec }), filter) => {
            let raw = stored_json(&doc, schema.source_field, index_name, id)?;
            if matches!(filter, SourceFilter::All) {
                let source = serde_json::from_str(raw).map_err(source_error)?;
                let fragments = request.highlight_hit(&source, spec, searcher, schema)?;
                (Some(HitSource::Projected(source)), fragments)
            } else {
                let mut highlights = request.prepare(spec, searcher, schema)?;
                let source = filter
                    .read_selected(raw, &mut highlights)
                    .map_err(source_error)?;
                (source.map(HitSource::Projected), highlights.finish())
            }
        }
    };

    Ok((source, highlight))
}

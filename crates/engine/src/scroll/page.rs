use super::{ScrollContext, ScrollCursor, ScrollProgress, ScrollStats};
use crate::error::{AppError, Result};
use crate::search::{
    annotate_hits, collect_numeric_page, hydrate_hit, HighlightContext, HitContext, SearchHit,
    SegmentSortReaders, SortOrder, TopKHeap,
};
use crate::{SearchResponse, SortValue};
use std::time::Instant;
use tantivy::query::EnableScoring;
use tantivy::{DocAddress, Score, COLLECT_BLOCK_BUFFER_LEN, TERMINATED};

type Candidate = (ScrollCursor, Score);

impl ScrollContext {
    // Advance only after the registry has accepted a fully hydrated page.
    pub(super) fn prepare_page(&self) -> Result<(SearchResponse, ScrollProgress)> {
        if self.shards.iter().any(|s| s.lifetime.strong_count() == 0) {
            return Err(AppError::ScrollNotFound);
        }
        let started = Instant::now();

        let (after, stats) = match &self.progress {
            ScrollProgress::Initial => (None, None),
            ScrollProgress::Active { after, stats } => (Some(after), Some(*stats)),
            ScrollProgress::Exhausted(stats) => {
                return Ok((
                    self.format_response(started, *stats, Vec::new()),
                    ScrollProgress::Exhausted(*stats),
                ));
            }
        };

        let sort = self
            .shards
            .first()
            .map_or(&SortOrder::Relevance, |s| &s.sort);

        let (page_candidates, observed) = self.collect_page(sort, after)?;
        let stats = stats.unwrap_or(observed);
        let next = match page_candidates.last() {
            Some((pos, _)) => ScrollProgress::Active {
                after: pos.clone(),
                stats,
            },
            None => ScrollProgress::Exhausted(stats),
        };

        let hits = self.hydrate_page(sort, page_candidates)?;
        Ok((self.format_response(started, stats, hits), next))
    }

    fn collect_page(
        &self,
        sort: &SortOrder,
        after: Option<&ScrollCursor>,
    ) -> Result<(Vec<Candidate>, ScrollStats)> {
        let specs = sort.specs();
        let expose_score = self.options.scores.returns_scores();
        let compute_score = self.options.scores.requires_scoring();

        // Use a single bounded heap with the same total order as the cursor.
        let cmp = |a: &Candidate, b: &Candidate| a.0.cmp_with(&b.0, specs);
        let mut heap = TopKHeap::new(self.options.page_size);
        let mut page_total = 0u64;
        let mut page_max_score: Option<f64> = None;

        for (shard_idx, shard) in self.shards.iter().enumerate() {
            let weight = shard.compiled.query.weight(if compute_score {
                EnableScoring::enabled_from_searcher(&shard.searcher)
            } else {
                EnableScoring::disabled_from_searcher(&shard.searcher)
            })?;

            // Before the first cursor, each segment can use ordinary numeric
            // top-K selection. Later pages must compare the complete cursor
            // before discarding any candidates, including ties across shards.
            if after.is_none() && !compute_score {
                let count = collect_numeric_page(
                    &shard.searcher,
                    &*weight,
                    &shard.sort,
                    self.options.page_size,
                    &shard.fast_field_cache,
                    |addr, keys| {
                        let cursor = ScrollCursor {
                            keys,
                            shard_idx,
                            addr,
                        };
                        heap.push_with((cursor, 0.0), cmp);
                    },
                )?;
                if let Some(total) = count {
                    page_total += total;
                    shard.compiled.check_runtime_error()?;
                    continue;
                }
            }

            for (seg_ord, seg_reader) in shard.searcher.segment_readers().iter().enumerate() {
                let seg_ord = u32::try_from(seg_ord)
                    .map_err(|_| AppError::Internal("segment ordinal out of range".into()))?;
                let alive = seg_reader.alive_bitset();
                let mut scorer = weight.scorer(seg_reader, 1.0)?;
                let mut doc = scorer.doc();
                while doc != TERMINATED && alive.is_some_and(|b| !b.is_alive(doc)) {
                    doc = scorer.advance();
                }
                if doc == TERMINATED {
                    continue;
                }
                let readers = (self.options.page_size > 0)
                    .then(|| {
                        SegmentSortReaders::open_cached(
                            seg_reader,
                            shard.sort.specs(),
                            Some(&shard.fast_field_cache),
                        )
                    })
                    .transpose()?;
                let mut consider = |doc, keys, score| {
                    let pos = ScrollCursor {
                        keys,
                        shard_idx,
                        addr: DocAddress::new(seg_ord, doc),
                    };
                    if after.is_none_or(|cur| pos.cmp_with(cur, specs).is_gt()) {
                        heap.push_with((pos, score), cmp);
                    }
                };

                // Later pages need every candidate's full cursor. Read dense
                // integer keys in blocks but use the same tie-breaks as other sorts.
                if let Some(col) = readers
                    .as_ref()
                    .filter(|_| !compute_score)
                    .and_then(SegmentSortReaders::dense_i64)
                {
                    let mut docs = [0; COLLECT_BLOCK_BUFFER_LEN];
                    let mut values = [0; COLLECT_BLOCK_BUFFER_LEN];
                    loop {
                        let n = scorer.fill_buffer(&mut docs);
                        if n == 0 {
                            break;
                        }
                        col.values.get_vals(&docs[..n], &mut values[..n]);
                        for (&doc, &value) in docs[..n].iter().zip(&values) {
                            if alive.is_none_or(|b| b.is_alive(doc)) {
                                page_total += 1;
                                consider(doc, super::SortKeys::Single(SortValue::I64(value)), 0.0);
                            }
                        }
                    }
                    continue;
                }

                while doc != TERMINATED {
                    if alive.is_none_or(|b| b.is_alive(doc)) {
                        page_total += 1;
                        let score = if compute_score { scorer.score() } else { 0.0 };
                        if expose_score {
                            let s64 = score as f64;
                            page_max_score = Some(page_max_score.map_or(s64, |m| m.max(s64)));
                        }
                        if let Some(readers) = &readers {
                            consider(doc, readers.extract_sort_keys(doc, score)?, score);
                        }
                    }
                    doc = scorer.advance();
                }
            }

            shard.compiled.check_runtime_error()?;
        }

        Ok((
            heap.into_sorted_vec(cmp),
            ScrollStats {
                total: page_total,
                max_score: page_max_score,
            },
        ))
    }

    fn hydrate_page(
        &self,
        sort: &SortOrder,
        page_candidates: Vec<Candidate>,
    ) -> Result<Vec<SearchHit>> {
        let expose_score = self.options.scores.returns_scores();
        let mut hits: Vec<SearchHit> = Vec::with_capacity(page_candidates.len());
        for (
            ScrollCursor {
                keys,
                shard_idx,
                addr,
            },
            score,
        ) in page_candidates
        {
            let shard = &self.shards[shard_idx];
            let hit_score = if expose_score {
                Some(score as f64)
            } else {
                None
            };
            let sort_out = if sort.is_explicit() {
                Some(keys.into_vec())
            } else {
                None
            };
            hits.push(hydrate_hit(
                HitContext {
                    searcher: &shard.searcher,
                    schema: &shard.schema,
                    index_name: &shard.index_name,
                    source_filter: &self.options.source_filter,
                    highlight: self
                        .options
                        .hl_req
                        .as_ref()
                        .map(|request| HighlightContext {
                            request,
                            spec: &shard.compiled.highlight,
                        }),
                },
                addr,
                hit_score,
                sort_out,
                None,
                None,
            )?);
        }

        for shard in &self.shards {
            annotate_hits(
                &shard.compiled,
                &shard.searcher,
                &shard.index_name,
                &mut hits,
            )?;
        }

        Ok(hits)
    }

    fn format_response(
        &self,
        started: Instant,
        stats: ScrollStats,
        hits: Vec<SearchHit>,
    ) -> SearchResponse {
        SearchResponse {
            took_ms: crate::millis(started.elapsed()),
            hits,
            targets: self.shards.len(),
            total: self.options.track_total_hits.report(stats.total),
            max_score: stats.max_score,
            scroll_id: Some(self.id.clone()),
            aggregations: None,
        }
    }
}

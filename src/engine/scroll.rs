use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use serde_json::{json, Value};
use tantivy::query::Query;
use tantivy::{DocAddress, Score, Searcher, TERMINATED};
use uuid::Uuid;

use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::highlight::HighlightRequest;
use crate::engine::query::HighlightSpec;
use crate::engine::schema::CompiledSchema;
use crate::engine::search::{
    hydrate_hit, HitContext, SearchHit, SegmentSortReaders, SortKeys, SortSpec, SourceFilter,
    TopKHeap,
};
use crate::error::{AppError, Result};

pub const MAX_SCROLL_TTL: Duration = Duration::from_secs(300);
pub const MAX_ACTIVE_SCROLLS: usize = 64;

pub(super) struct PinnedScrollShard {
    pub(super) lifetime: Weak<()>,
    pub index_name: String,
    pub searcher: Searcher,
    pub schema: Arc<CompiledSchema>,
    pub fast_field_cache: Arc<FastFieldCache>,
    pub query: Box<dyn Query>,
    pub runtime_error: Arc<OnceLock<String>>,
    pub sort_specs: Vec<SortSpec>,
    pub hl_spec: HighlightSpec,
}

#[derive(Debug, Clone)]
struct ScrollCursor {
    keys: SortKeys,
    shard_idx: usize,
    addr: DocAddress,
}

impl ScrollCursor {
    fn cmp_with(&self, other: &Self, specs: &[SortSpec]) -> Ordering {
        self.keys
            .cmp_with(&other.keys, specs)
            .then_with(|| self.shard_idx.cmp(&other.shard_idx))
            .then_with(|| self.addr.cmp(&other.addr))
    }
}

pub(super) struct ScrollOptions {
    pub(super) page_size: usize,
    pub(super) track_scores: bool,
    pub(super) force_scoring: bool,
    pub(super) has_explicit_sort: bool,
    pub(super) source_filter: SourceFilter,
    pub(super) hl_req: Option<HighlightRequest>,
    pub(super) ttl: Duration,
}

struct ScrollContext {
    id: String,
    shards: Vec<PinnedScrollShard>,
    options: ScrollOptions,
    expires_at: Instant,
    cursor: Option<ScrollCursor>,
    exhausted: bool,
    total: u64,
    max_score: Option<f64>,
    has_total: bool,
}

impl ScrollContext {
    fn next_page(&mut self, ttl_override: Option<Duration>) -> Result<Value> {
        if self.shards.iter().any(|s| s.lifetime.strong_count() == 0) {
            return Err(AppError::ScrollNotFound);
        }
        let started = Instant::now();
        let ttl = ttl_override.unwrap_or(self.options.ttl);
        self.options.ttl = ttl;
        self.expires_at = Instant::now() + ttl;

        if self.exhausted || (self.has_total && self.options.page_size == 0) {
            return Ok(self.format_response(started.elapsed().as_millis() as u64, Vec::new()));
        }

        let expose_score = self.options.track_scores
            || self
                .shards
                .first()
                .map(|s| {
                    s.sort_specs
                        .iter()
                        .any(|sp| matches!(sp, SortSpec::Score { .. }))
                })
                .unwrap_or(true);
        let compute_score = expose_score || self.options.force_scoring;

        // Use a single bounded heap with the same total order as the cursor.
        let specs = self
            .shards
            .first()
            .map_or(&[][..], |s| s.sort_specs.as_slice());
        let cmp = |a: &(ScrollCursor, Score), b: &(ScrollCursor, Score)| a.0.cmp_with(&b.0, specs);
        let mut heap = TopKHeap::new(self.options.page_size);
        let mut page_total = 0u64;
        let mut page_max_score: Option<f64> = None;

        for (shard_idx, shard) in self.shards.iter().enumerate() {
            let weight = if compute_score {
                shard
                    .query
                    .weight(tantivy::query::EnableScoring::enabled_from_searcher(
                        &shard.searcher,
                    ))?
            } else {
                shard
                    .query
                    .weight(tantivy::query::EnableScoring::disabled_from_searcher(
                        &shard.searcher,
                    ))?
            };

            for (seg_ord, seg_reader) in shard.searcher.segment_readers().iter().enumerate() {
                let alive = seg_reader.alive_bitset();
                let mut scorer = weight.scorer(seg_reader, 1.0)?;
                let mut doc = scorer.doc();
                if doc == TERMINATED {
                    continue;
                }
                let mut readers: Option<SegmentSortReaders> = None;
                while doc != TERMINATED {
                    if alive.is_none_or(|b| b.is_alive(doc)) {
                        page_total += 1;
                        let score = if compute_score { scorer.score() } else { 0.0 };
                        if expose_score {
                            let s64 = score as f64;
                            page_max_score = Some(page_max_score.map_or(s64, |m| m.max(s64)));
                        }
                        if self.options.page_size > 0 {
                            let readers_ref = match readers.as_ref() {
                                Some(r) => r,
                                None => readers.insert(SegmentSortReaders::open_cached(
                                    seg_reader,
                                    &shard.sort_specs,
                                    Some(&shard.fast_field_cache),
                                )?),
                            };
                            let pos = ScrollCursor {
                                keys: readers_ref.extract_sort_keys(doc, score)?,
                                shard_idx,
                                addr: DocAddress::new(seg_ord as u32, doc),
                            };
                            if self
                                .cursor
                                .as_ref()
                                .is_none_or(|cur| pos.cmp_with(cur, specs).is_gt())
                            {
                                heap.push_with((pos, score), cmp);
                            }
                        }
                    }
                    doc = scorer.advance();
                }
            }

            if let Some(msg) = shard.runtime_error.get() {
                return Err(AppError::Invalid(msg.clone()));
            }
        }

        if !self.has_total {
            self.total = page_total;
            self.max_score = page_max_score;
            self.has_total = true;
        }

        let page_candidates = heap.into_sorted_vec(cmp);
        self.cursor = page_candidates.last().map(|(pos, _)| pos.clone());
        self.exhausted = self.cursor.is_none();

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
            let sort_out = if self.options.has_explicit_sort {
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
                    hl_req: self.options.hl_req.as_ref(),
                    hl_spec: Some(&shard.hl_spec),
                },
                addr,
                hit_score,
                sort_out,
                None,
                None,
            )?);
        }

        self.expires_at = Instant::now() + ttl;
        Ok(self.format_response(started.elapsed().as_millis() as u64, hits))
    }

    fn format_response(&self, took_ms: u64, hits: Vec<SearchHit>) -> Value {
        let hits_json: Vec<Value> = hits.into_iter().map(|h| h.to_es_json()).collect();
        let shards = self.shards.len();
        json!({
            "_scroll_id": self.id,
            "took": took_ms,
            "timed_out": false,
            "_shards": {
                "total": shards,
                "successful": shards,
                "skipped": 0,
                "failed": 0
            },
            "hits": {
                "total": { "value": self.total, "relation": "eq" },
                "max_score": self.max_score,
                "hits": hits_json
            }
        })
    }
}

struct ScrollEntry {
    // Independent of the page lock so invalidation never skips a busy scroll.
    indexes: Vec<(String, Weak<()>)>,
    context: Arc<Mutex<ScrollContext>>,
}

impl ScrollEntry {
    fn is_live(&self) -> bool {
        self.indexes
            .iter()
            .all(|(_, lifetime)| lifetime.strong_count() > 0)
    }
}

pub(super) struct ScrollManager {
    scrolls: Mutex<HashMap<String, ScrollEntry>>,
}

// Keep the capacity reservation until the first page is ready to return.
// A dropped request or failed blocking task must release the unpublished ID.
struct Registration<'a> {
    manager: &'a ScrollManager,
    id: Option<String>,
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        if let Some(id) = &self.id {
            self.manager.scrolls.lock().remove(id);
        }
    }
}

impl Default for ScrollManager {
    fn default() -> Self {
        Self::new()
    }
}

impl ScrollManager {
    pub fn new() -> Self {
        Self {
            scrolls: Mutex::new(HashMap::new()),
        }
    }

    pub fn validate_ttl(ttl: Duration) -> Result<()> {
        if ttl.is_zero() {
            return Err(AppError::Invalid("scroll duration must be positive".into()));
        }
        if ttl > MAX_SCROLL_TTL {
            return Err(AppError::Invalid(format!(
                "scroll duration {:?} exceeds maximum allowed {:?}",
                ttl, MAX_SCROLL_TTL
            )));
        }
        Ok(())
    }

    pub fn sweep_expired(&self) {
        let now = Instant::now();
        let mut map = self.scrolls.lock();
        map.retain(|_, entry| {
            entry.is_live()
                && entry
                    .context
                    .try_lock()
                    .is_none_or(|guard| guard.expires_at > now)
        });
    }

    pub async fn start(
        &self,
        shards: Vec<PinnedScrollShard>,
        options: ScrollOptions,
    ) -> Result<Value> {
        Self::validate_ttl(options.ttl)?;
        self.sweep_expired();

        let id = Uuid::new_v4().simple().to_string();
        let indexes = shards
            .iter()
            .map(|s| (s.index_name.clone(), s.lifetime.clone()))
            .collect();
        let ctx = Arc::new(Mutex::new(ScrollContext {
            id: id.clone(),
            shards,
            expires_at: Instant::now() + options.ttl,
            options,
            cursor: None,
            exhausted: false,
            total: 0,
            max_score: None,
            has_total: false,
        }));

        {
            let mut map = self.scrolls.lock();
            let entry = ScrollEntry {
                indexes,
                context: Arc::clone(&ctx),
            };
            // A shard can be closed while we are pinning other shards.
            if !entry.is_live() {
                return Err(AppError::ScrollNotFound);
            }
            if map.len() >= MAX_ACTIVE_SCROLLS {
                return Err(AppError::TooManyScrolls);
            }
            map.insert(id.clone(), entry);
        }

        let mut registration = Registration {
            manager: self,
            id: Some(id),
        };
        let page = crate::blocking(move || ctx.lock().next_page(None)).await?;
        registration.id = None;
        Ok(page)
    }

    pub async fn continue_scroll(
        &self,
        scroll_id: &str,
        ttl_override: Option<Duration>,
    ) -> Result<Value> {
        if scroll_id.trim().is_empty() {
            return Err(AppError::Invalid("scroll_id is required".into()));
        }
        if let Some(ttl) = ttl_override {
            Self::validate_ttl(ttl)?;
        }

        let ctx = {
            let map = self.scrolls.lock();
            map.get(scroll_id).map(|entry| Arc::clone(&entry.context))
        }
        .ok_or(AppError::ScrollNotFound)?;

        let result = crate::blocking(move || {
            let mut guard = ctx.lock();
            if Instant::now() > guard.expires_at {
                return Err(AppError::ScrollNotFound);
            }
            guard.next_page(ttl_override)
        })
        .await;

        if matches!(result, Err(AppError::ScrollNotFound)) {
            let mut map = self.scrolls.lock();
            map.remove(scroll_id);
        }
        result
    }

    pub fn clear(&self, ids: &[String], all: bool) -> Result<usize> {
        let mut map = self.scrolls.lock();
        if all {
            let freed = map.len();
            map.clear();
            return Ok(freed);
        }
        let freed = ids.iter().filter(|id| map.remove(*id).is_some()).count();
        if freed == 0 {
            return Err(AppError::ScrollNotFound);
        }
        Ok(freed)
    }

    pub fn close_for_index(&self, index_name: &str) {
        let mut map = self.scrolls.lock();
        map.retain(|_, entry| !entry.indexes.iter().any(|(name, _)| name == index_name));
    }

    pub fn clear_all(&self) {
        let mut map = self.scrolls.lock();
        map.clear();
    }

    pub fn active_count(&self) -> usize {
        self.sweep_expired();
        self.scrolls.lock().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DataConfig;
    use crate::engine::Engine;

    #[tokio::test]
    async fn tied_pages_across_indexes_resume_without_skips_or_duplicates() {
        use crate::engine::{index::BulkAction, writer::RefreshPolicy, CreateIndexRequest};
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(
            DataConfig {
                dir: dir.path().display().to_string(),
                ..Default::default()
            },
            crate::config::WriterConfig {
                num_threads: 1,
                ..Default::default()
            },
        )
        .unwrap();
        let names = ["one".to_owned(), "two".to_owned()];
        for name in &names {
            engine
                .create_index(
                    name,
                    CreateIndexRequest {
                        mappings: Some(json!({"properties":{"rank":{"type":"long"}}})),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let actions = [1, 3, 3, 2]
                .into_iter()
                .enumerate()
                .map(|(i, rank)| BulkAction::Index {
                    id: format!("{name}-{i}"),
                    source: json!({"rank":rank}),
                })
                .collect();
            engine
                .get_index(name)
                .await
                .unwrap()
                .bulk(actions, RefreshPolicy::WaitFor)
                .await
                .unwrap();
        }

        for size in [0, 1, 3, 8] {
            let body = json!({ "size":size, "sort":[{"rank":"desc"}]});
            let mut page = engine
                .search_es_with_scroll(&names, &body, Some("1m"))
                .await
                .unwrap();
            let mut ids = Vec::new();
            loop {
                assert_eq!(page["hits"]["total"]["value"], 8);
                let hits = page["hits"]["hits"].as_array().unwrap();
                assert!(hits.len() <= size);
                if hits.is_empty() {
                    break;
                }
                ids.extend(hits.iter().map(|h| h["_id"].as_str().unwrap().to_owned()));
                assert!(ids.len() <= 8);
                page = engine
                    .continue_scroll(page["_scroll_id"].as_str().unwrap(), None)
                    .await
                    .unwrap();
            }
            if size > 0 {
                assert_eq!(
                    ids,
                    ["one-1", "one-2", "two-1", "two-2", "one-3", "two-3", "one-0", "two-0"]
                );
            }
            engine.clear_scroll(&[], true).unwrap();
        }
        engine.shutdown().await;
    }

    #[tokio::test]
    async fn invalidate_even_while_a_page_holds_the_context_lock() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(
            DataConfig {
                dir: dir.path().join("data").display().to_string(),
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap();
        engine
            .create_index("idx", Default::default())
            .await
            .unwrap();
        let source = dir.path().join("copy");
        engine.snapshot_copy("idx", &source).await.unwrap();
        for delete in [false, true] {
            let first = engine
                .search_es_with_scroll(&["idx".into()], &json!({}), Some("1m"))
                .await
                .unwrap();
            let id = first["_scroll_id"].as_str().unwrap();
            let context = engine.scrolls.scrolls.lock()[id].context.clone();
            let (locked, ready) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let page = tokio::task::spawn_blocking(move || {
                let _guard = context.lock();
                locked.send(()).unwrap();
                wait.recv().unwrap();
            });
            ready.await.unwrap();
            if delete {
                engine.delete_index("idx").await.unwrap();
            } else {
                engine.restore_index("idx", &source).await.unwrap();
            }
            assert!(!engine.scrolls.scrolls.lock().contains_key(id));
            release.send(()).unwrap();
            page.await.unwrap();
            assert!(matches!(
                engine.continue_scroll(id, None).await,
                Err(AppError::ScrollNotFound)
            ));
        }
        engine.shutdown().await;
    }
}

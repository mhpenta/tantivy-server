use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use super::{index::ScrollReader, SearchRequest, SearchResponse, TrackTotalHits};
use parking_lot::Mutex;
use tantivy::query::EnableScoring;
use tantivy::{DocAddress, Score, Searcher, TERMINATED};
use tokio::sync::Mutex as AsyncMutex;
use uuid::Uuid;

use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::highlight::HighlightRequest;
use crate::engine::query::CompiledQuery;
use crate::engine::schema::CompiledSchema;
use crate::engine::search::{
    annotate_hits, hydrate_hit, HitContext, SearchHit, SegmentSortReaders, SortKeys, SortSpec,
    SourceFilter, TopKHeap,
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
    pub compiled: CompiledQuery,
    pub sort_specs: Vec<SortSpec>,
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

struct ScrollOptions {
    page_size: usize,
    track_total_hits: TrackTotalHits,
    track_scores: bool,
    force_scoring: bool,
    has_explicit_sort: bool,
    source_filter: SourceFilter,
    hl_req: Option<HighlightRequest>,
    ttl: Duration,
}

#[derive(Clone, Copy)]
struct ScrollStats {
    total: u64,
    max_score: Option<f64>,
}

enum ScrollProgress {
    Initial,
    Active {
        after: ScrollCursor,
        stats: ScrollStats,
    },
    Exhausted(ScrollStats),
}

struct ScrollContext {
    id: String,
    shards: Vec<PinnedScrollShard>,
    options: ScrollOptions,
    expires_at: Instant,
    progress: ScrollProgress,
}

impl ScrollContext {
    fn plan(
        id: String,
        readers: Vec<ScrollReader>,
        request: SearchRequest,
        now_ms: i64,
        ttl: Duration,
    ) -> Result<Self> {
        let mut shards: Vec<PinnedScrollShard> = Vec::with_capacity(readers.len());
        for reader in readers {
            let shard = reader.plan(&request, now_ms)?;
            if let Some(first) = shards.first() {
                SortSpec::check_compatible(&first.sort_specs, &shard.sort_specs)?;
            }
            shards.push(shard);
        }
        Ok(Self {
            id,
            shards,
            expires_at: Instant::now() + ttl,
            options: ScrollOptions {
                page_size: request.size,
                track_total_hits: request.track_total_hits,
                track_scores: request.track_scores,
                force_scoring: request.requires_scoring_for_filter(),
                has_explicit_sort: request.sort.is_some(),
                source_filter: request.source_filter,
                hl_req: request.highlight,
                ttl,
            },
            progress: ScrollProgress::Initial,
        })
    }

    fn advance(&mut self, next: ScrollProgress, ttl_override: Option<Duration>) {
        self.progress = next;
        if let Some(ttl) = ttl_override {
            self.options.ttl = ttl;
        }
        self.expires_at = Instant::now() + self.options.ttl;
    }

    fn prepare_page(&self) -> Result<(SearchResponse, ScrollProgress)> {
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

        let specs = self
            .shards
            .first()
            .map_or(&[][..], |s| s.sort_specs.as_slice());
        let expose_score = self.options.track_scores || SortSpec::includes_score(specs);
        let compute_score = expose_score || self.options.force_scoring;

        // Use a single bounded heap with the same total order as the cursor.
        let cmp = |a: &(ScrollCursor, Score), b: &(ScrollCursor, Score)| a.0.cmp_with(&b.0, specs);
        let mut heap = TopKHeap::new(self.options.page_size);
        let mut page_total = 0u64;
        let mut page_max_score: Option<f64> = None;

        for (shard_idx, shard) in self.shards.iter().enumerate() {
            let weight = shard.compiled.query.weight(if compute_score {
                EnableScoring::enabled_from_searcher(&shard.searcher)
            } else {
                EnableScoring::disabled_from_searcher(&shard.searcher)
            })?;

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
                            if after.is_none_or(|cur| pos.cmp_with(cur, specs).is_gt()) {
                                heap.push_with((pos, score), cmp);
                            }
                        }
                    }
                    doc = scorer.advance();
                }
            }

            shard.compiled.check_runtime_error()?;
        }

        let stats = stats.unwrap_or(ScrollStats {
            total: page_total,
            max_score: page_max_score,
        });
        let page_candidates = heap.into_sorted_vec(cmp);
        let next = match page_candidates.last() {
            Some((pos, _)) => ScrollProgress::Active {
                after: pos.clone(),
                stats,
            },
            None => ScrollProgress::Exhausted(stats),
        };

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
                    hl_spec: Some(&shard.compiled.highlight),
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

        Ok((self.format_response(started, stats, hits), next))
    }

    fn format_response(
        &self,
        started: Instant,
        stats: ScrollStats,
        hits: Vec<SearchHit>,
    ) -> SearchResponse {
        SearchResponse {
            took_ms: started.elapsed().as_millis() as u64,
            hits,
            targets: self.shards.len(),
            total: self.options.track_total_hits.report(stats.total),
            max_score: stats.max_score,
            scroll_id: Some(self.id.clone()),
            aggregations: None,
        }
    }
}

/// Trusted engine callers and administrators manage every scroll. Readers
/// can only use their own. Never include a key digest in debug output.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScrollAccess {
    Unrestricted,
    Reader([u8; 32]),
}

struct ScrollEntry {
    owner: ScrollAccess,
    // Independent of the page lock so invalidation never skips a busy scroll.
    indexes: Vec<(String, Weak<()>)>,
    // Reserve capacity while planning. Publish the cursor only after page one succeeds.
    context: Option<Arc<AsyncMutex<ScrollContext>>>,
}

impl ScrollEntry {
    fn authorize(&self, access: ScrollAccess) -> Result<()> {
        if access == ScrollAccess::Unrestricted || access == self.owner {
            Ok(())
        } else {
            Err(AppError::Forbidden)
        }
    }

    fn is_live(&self) -> bool {
        self.indexes
            .iter()
            .all(|(_, lifetime)| lifetime.strong_count() > 0)
    }
}

/// Which scroll contexts to release with [`Engine::clear_scroll`](super::Engine::clear_scroll).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScrollSelection<'a> {
    All,
    Ids(&'a [String]),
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
                    .as_ref()
                    .and_then(|ctx| ctx.try_lock().ok())
                    .is_none_or(|guard| guard.expires_at > now)
        });
    }

    pub(super) async fn start(
        &self,
        readers: Vec<ScrollReader>,
        request: SearchRequest,
        now_ms: i64,
        ttl: Duration,
        owner: ScrollAccess,
    ) -> Result<SearchResponse> {
        Self::validate_ttl(ttl)?;
        self.sweep_expired();

        let id = Uuid::new_v4().simple().to_string();
        let entry = ScrollEntry {
            owner,
            indexes: readers
                .iter()
                .map(|s| (s.index_name.clone(), s.lifetime.clone()))
                .collect(),
            context: None,
        };
        {
            let mut map = self.scrolls.lock();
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
            id: Some(id.clone()),
        };
        let (context, page) = crate::blocking(move || {
            let mut context = ScrollContext::plan(id, readers, request, now_ms, ttl)?;
            let (page, next) = context.prepare_page()?;
            context.advance(next, None);
            Ok((context, page))
        })
        .await?;

        // A clear, close or restore can invalidate the reservation during planning.
        let mut map = self.scrolls.lock();
        let entry = map
            .get_mut(&context.id)
            .filter(|entry| entry.is_live())
            .ok_or(AppError::ScrollNotFound)?;
        entry.context = Some(Arc::new(AsyncMutex::new(context)));
        registration.id = None;
        Ok(page)
    }

    pub async fn continue_scroll(
        &self,
        scroll_id: &str,
        ttl_override: Option<Duration>,
        access: ScrollAccess,
    ) -> Result<SearchResponse> {
        if scroll_id.trim().is_empty() {
            return Err(AppError::Invalid("scroll_id is required".into()));
        }
        if let Some(ttl) = ttl_override {
            Self::validate_ttl(ttl)?;
        }

        let ctx = {
            let map = self.scrolls.lock();
            let entry = map.get(scroll_id).ok_or(AppError::ScrollNotFound)?;
            entry.authorize(access)?;
            entry.context.clone()
        }
        .ok_or(AppError::ScrollNotFound)?;

        // Serialize requests through publication, but let the caller advance
        // the cursor. A detached blocking task can only prepare a page.
        let guard = ctx.lock_owned().await;
        let result = crate::blocking(move || {
            if Instant::now() > guard.expires_at {
                return Err(AppError::ScrollNotFound);
            }
            let (page, next) = guard.prepare_page()?;
            Ok((guard, page, next))
        })
        .await;

        match result {
            Ok((mut guard, page, next)) => {
                guard.advance(next, ttl_override);
                Ok(page)
            }
            Err(AppError::ScrollNotFound) => {
                self.scrolls.lock().remove(scroll_id);
                Err(AppError::ScrollNotFound)
            }
            Err(error) => Err(error),
        }
    }

    pub fn clear(&self, selection: ScrollSelection<'_>, access: ScrollAccess) -> Result<usize> {
        let ids = match selection {
            ScrollSelection::All if access != ScrollAccess::Unrestricted => {
                return Err(AppError::Forbidden);
            }
            ScrollSelection::All => return Ok(self.clear_all()),
            ScrollSelection::Ids(ids) => ids,
        };
        let mut map = self.scrolls.lock();
        // Check the entire batch under the same lock before freeing any cursor.
        if access != ScrollAccess::Unrestricted {
            for entry in ids.iter().filter_map(|id| map.get(id)) {
                entry.authorize(access)?;
            }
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

    pub fn clear_all(&self) -> usize {
        let mut map = self.scrolls.lock();
        let freed = map.len();
        map.clear();
        freed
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
    use crate::engine::{Engine, IndexSelection};
    use serde_json::json;
    use tantivy::doc;

    #[tokio::test]
    async fn first_page_and_search_agree_on_filtering_sort_scores_and_highlights() -> Result<()> {
        use crate::engine::{index::BulkAction, writer::RefreshPolicy, CreateIndexRequest};

        let dir = tempfile::tempdir()?;
        let engine = Engine::open(
            DataConfig {
                dir: dir.path().to_path_buf(),
                ..Default::default()
            },
            Default::default(),
        )?;
        let selection = IndexSelection::One("docs");
        engine
            .create_index(
                "docs",
                CreateIndexRequest {
                    mappings: Some(
                        json!({"properties":{"body":{"type":"text"},"rank":{"type":"long"}}}),
                    ),
                    ..Default::default()
                },
            )
            .await?;
        let actions = ["risk factors", "income", "market risk"]
            .into_iter()
            .enumerate()
            .map(|(rank, body)| BulkAction::Index {
                id: rank.to_string(),
                source: json!({"body":body, "rank":rank}),
            })
            .collect();
        engine
            .get_index("docs")
            .await?
            .bulk(actions, RefreshPolicy::WaitFor)
            .await?;

        let scored = json!({"function_score":{
            "query":{"match":{"body":"risk"}}, "weight":2.0, "boost_mode":"replace"
        }});
        for (body, total) in [
            (json!({}), 3),
            (json!({"sort":["rank"],"query":scored,"min_score":3.0}), 0),
            (json!({"sort":["rank"],"query":scored,"min_score":1.5}), 2),
            (
                json!({
                    "sort": [{"rank": "desc"}],
                    "query": scored,
                    "min_score": 1.5,
                    "track_scores": true,
                    "highlight": {"fields": {"body": {}}}
                }),
                2,
            ),
        ] {
            let search = engine.search_es(selection, body.clone()).await?;
            let page = engine
                .search_es_with_scroll(selection, body.clone(), Some("1m"))
                .await?;
            assert_eq!(page["hits"]["total"]["value"], total, "{body}");
            assert_eq!(page["hits"], search["hits"], "{body}");
            if body["track_scores"] == true {
                let first = &page["hits"]["hits"][0];
                assert_eq!(first["_id"], "2");
                assert_eq!(first["_score"], 2.0);
                assert!(first["highlight"]["body"][0]
                    .as_str()
                    .unwrap()
                    .contains("<em>risk</em>"));
            }
        }
        engine.shutdown().await
    }

    #[tokio::test]
    async fn failed_hydration_does_not_advance_the_cursor() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let engine = Engine::open(
            DataConfig {
                dir: dir.path().to_path_buf(),
                ..Default::default()
            },
            Default::default(),
        )?;
        engine.create_index("docs", Default::default()).await?;
        let index = engine.get_index("docs").await?;
        engine.close_index("docs").await?;

        // Bypass normal JSON validation to simulate a damaged stored source.
        let raw = tantivy::Index::open_in_dir(&index.dir)?;
        crate::engine::schema::register_analyzers(&raw);
        let mut writer = raw.writer_with_num_threads(1, 20_000_000)?;
        for id in ["a", "b", "c", "d", "e", "f"] {
            let source = if id == "c" { "{" } else { "{}" };
            writer.add_document(doc!(
                index.schema.id_field => id,
                index.schema.source_field => source,
            ))?;
        }
        writer.commit()?;
        writer.wait_merging_threads()?;
        engine.open_index("docs").await?;

        let first = engine
            .search_es_with_scroll(
                IndexSelection::One("docs"),
                json!({"sort": ["_id"], "size": 2}),
                Some("1m"),
            )
            .await?;
        assert_eq!(first["hits"]["hits"][1]["_id"], "b");
        let id = first["_scroll_id"].as_str().unwrap();
        for _ in 0..2 {
            assert!(matches!(
                engine.scroll_page(id, None).await,
                Err(AppError::Internal(msg)) if msg.contains("invalid stored source for docs/c")
            ));
        }
        engine.shutdown().await
    }

    #[tokio::test]
    async fn tied_pages_across_indexes_resume_without_skips_or_duplicates() {
        use crate::engine::{index::BulkAction, writer::RefreshPolicy, CreateIndexRequest};
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(
            DataConfig {
                dir: dir.path().to_path_buf(),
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
                .search_es_with_scroll(IndexSelection::Names(&names), body, Some("1m"))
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
            engine.clear_scroll(ScrollSelection::All).unwrap();
        }
        engine.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn invalidate_even_while_a_page_holds_the_context_lock() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(
            DataConfig {
                dir: dir.path().join("data"),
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
                .search_es_with_scroll(IndexSelection::One("idx"), json!({}), Some("1m"))
                .await
                .unwrap();
            let id = first["_scroll_id"].as_str().unwrap();
            let context = engine.scrolls.scrolls.lock()[id].context.clone().unwrap();
            let (locked, ready) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let page = tokio::task::spawn_blocking(move || {
                let _guard = context.blocking_lock();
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
        engine.shutdown().await.unwrap();
    }
}

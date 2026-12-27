mod page;
#[cfg(test)]
mod tests;

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use super::{index::ScrollReader, SearchRequest, SearchResponse, TrackTotalHits};
use parking_lot::Mutex;
use tantivy::{DocAddress, Searcher};
use tokio::sync::Mutex as AsyncMutex;
use uuid::Uuid;

use crate::error::{AppError, Result};
use crate::fast_field_cache::FastFieldCache;
use crate::highlight::HighlightRequest;
use crate::query::CompiledQuery;
use crate::schema::CompiledSchema;
use crate::search::{
    Deadline, DecodeProjected, ScoreMode, ScrollPage, SortKeys, SortOrder, SortSpec, SourceFilter,
};
use serde::de::DeserializeOwned;

const MAX_SCROLL_TTL: Duration = Duration::from_secs(300);
const MAX_ACTIVE_SCROLLS: usize = 64;

struct PinnedScrollShard {
    lifetime: Weak<()>,
    index_name: String,
    searcher: Searcher,
    schema: Arc<CompiledSchema>,
    fast_field_cache: Arc<FastFieldCache>,
    compiled: CompiledQuery,
    sort: SortOrder,
}

impl ScrollReader {
    fn plan(self, request: &SearchRequest, now_ms: i64) -> Result<PinnedScrollShard> {
        let plan = self.reader.plan(&self.schema, request, now_ms)?;
        Ok(PinnedScrollShard {
            lifetime: self.lifetime,
            index_name: self.index_name,
            searcher: self.reader.searcher,
            schema: self.schema,
            fast_field_cache: self.reader.cache,
            compiled: plan.compiled,
            sort: plan.sort,
        })
    }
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
    scores: ScoreMode,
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
                SortSpec::check_compatible(first.sort.specs(), shard.sort.specs())?;
            }
            shards.push(shard);
        }
        let scores = ScoreMode::for_hits(
            shards
                .first()
                .map_or(&SortOrder::Relevance, |shard| &shard.sort),
            request.track_scores,
            request.requires_scoring_for_filter(),
        );
        Ok(Self {
            id,
            shards,
            expires_at: Instant::now() + ttl,
            options: ScrollOptions {
                page_size: request.size,
                track_total_hits: request.track_total_hits,
                scores,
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
}

/// Scope for scroll operations. The adapter assigns each reader a stable,
/// opaque identifier. The engine only compares it for equality and never logs it.
/// Use the same scope to create, advance and clear a scroll.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ScrollAccess {
    /// Permit access to any scroll, including those owned by individual readers.
    Unrestricted,
    /// Require a matching opaque reader identifier.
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
    /// Select all scrolls visible to the caller.
    All,
    /// Select the listed scroll identifiers.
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
    pub(super) fn new() -> Self {
        Self {
            scrolls: Mutex::new(HashMap::new()),
        }
    }

    pub(super) fn validate_ttl(ttl: Duration) -> Result<()> {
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

    pub(super) fn sweep_expired(&self) {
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

    pub(super) async fn start<T: DeserializeOwned + Send + 'static>(
        &self,
        readers: Vec<ScrollReader>,
        request: SearchRequest,
        now_ms: i64,
        page: ScrollPage,
        owner: ScrollAccess,
        projected: DecodeProjected<T>,
    ) -> Result<SearchResponse<T>> {
        let ScrollPage { ttl, deadline } = page;
        deadline.check()?;
        self.sweep_expired();

        let id = Uuid::new_v4().simple().to_string();
        let entry = ScrollEntry {
            owner,
            indexes: readers
                .iter()
                .map(|s| (s.index_name.clone(), Weak::clone(&s.lifetime)))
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
            deadline.check()?;
            let mut context = ScrollContext::plan(id, readers, request, now_ms, ttl)?;
            let (page, next) = context.prepare_page(projected, deadline)?;
            deadline.check()?;
            context.advance(next, None);
            Ok((context, page))
        })
        .await?;

        deadline.check()?;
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

    pub(super) async fn continue_scroll<T: DeserializeOwned + Send + 'static>(
        &self,
        scroll_id: &str,
        ttl_override: Option<Duration>,
        access: ScrollAccess,
        projected: DecodeProjected<T>,
    ) -> Result<SearchResponse<T>> {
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
            let (page, next) = guard.prepare_page(projected, Deadline::default())?;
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

    pub(super) fn clear(
        &self,
        selection: ScrollSelection<'_>,
        access: ScrollAccess,
    ) -> Result<usize> {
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

    pub(super) fn close_for_index(&self, index_name: &str) {
        let mut map = self.scrolls.lock();
        map.retain(|_, entry| !entry.indexes.iter().any(|(name, _)| name == index_name));
    }

    pub(super) fn clear_all(&self) -> usize {
        let mut map = self.scrolls.lock();
        let freed = map.len();
        map.clear();
        freed
    }

    pub(super) fn active_count(&self) -> usize {
        self.sweep_expired();
        self.scrolls.lock().len()
    }
}

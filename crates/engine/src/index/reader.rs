//! Pin reader snapshots under the lifecycle lock. Scrolls retain their
//! opening's lifetime marker without keeping a writer alive.

use std::sync::{Arc, Weak};
use tantivy::{Index, Searcher};
use tokio::sync::RwLockReadGuard;

use super::{CacheStats, Lifecycle, ManagedIndex, OpenHandle};
use crate::error::{AppError, Result};
use crate::fast_field_cache::FastFieldCache;
use crate::schema::CompiledSchema;

pub(crate) struct PinnedReader {
    pub(crate) searcher: Searcher,
    pub(crate) index: Index,
    pub(crate) cache: Arc<FastFieldCache>,
}

/// Pinned readers allow hits and aggregations to share the same view even
/// when a commit occurs between searches on different indexes.
pub(crate) struct SearchShard {
    pub(crate) managed: Arc<ManagedIndex>,
    pub(crate) reader: PinnedReader,
}

pub(crate) struct ScrollReader {
    pub(crate) index_name: String,
    pub(crate) lifetime: Weak<()>,
    pub(crate) schema: Arc<CompiledSchema>,
    pub(crate) reader: PinnedReader,
}

impl OpenHandle {
    fn pin(&self) -> PinnedReader {
        PinnedReader {
            searcher: self.reader.searcher(),
            index: self.index.clone(),
            cache: Arc::clone(&self.fast_field_cache),
        }
    }
}

impl ManagedIndex {
    pub(super) async fn read_handle(&self) -> Result<RwLockReadGuard<'_, OpenHandle>> {
        RwLockReadGuard::try_map(self.state.read().await, |state| state.lifecycle.handle()).map_err(
            |state| match state.lifecycle {
                Lifecycle::Shutdown => AppError::EngineShutdown,
                _ => AppError::IndexClosed(self.name.clone()),
            },
        )
    }

    #[cfg(feature = "server-support")]
    pub(crate) async fn query_index(&self) -> Result<Index> {
        Ok(self.read_handle().await?.index.clone())
    }

    /// Resolve a field, analyzer or normalizer using this index's settings.
    ///
    /// # Errors
    ///
    /// Returns an error for a closed index, incompatible options or an unknown analyzer or normalizer.
    #[cfg(feature = "server-support")]
    pub async fn analysis(
        &self,
        field: Option<&str>,
        analyzer: Option<&str>,
        normalizer: Option<&str>,
    ) -> Result<crate::analysis::Analysis> {
        let state = self.state.read().await;
        if state.lifecycle.handle().is_none() {
            return Err(AppError::IndexClosed(self.name.clone()));
        }
        crate::analysis::Analysis::mapped(
            &self.schema,
            &state.meta.settings,
            field,
            analyzer,
            normalizer,
        )
    }

    pub(crate) async fn pinned_reader(&self) -> Result<PinnedReader> {
        Ok(self.read_handle().await?.pin())
    }

    /// Return cache counters while this index is open.
    pub async fn fast_field_cache_stats(&self) -> Option<CacheStats> {
        let guard = self.state.read().await;
        guard.lifecycle.handle().map(|h| CacheStats {
            hits: h.fast_field_cache.hit_count(),
            misses: h.fast_field_cache.miss_count(),
            entries: h.fast_field_cache.len(),
        })
    }

    pub(crate) async fn pin_for_scroll(&self) -> Result<ScrollReader> {
        let handle = self.read_handle().await?;
        Ok(ScrollReader {
            index_name: self.name.clone(),
            // Capture the same opening as the reader, even if the UUID is reused.
            lifetime: Arc::downgrade(&handle.scroll_lifetime),
            schema: Arc::clone(&self.schema),
            reader: handle.pin(),
        })
    }

    pub(crate) async fn pin_search(self: Arc<Self>) -> Result<SearchShard> {
        let reader = self.read_handle().await?.pin();
        Ok(SearchShard {
            managed: self,
            reader,
        })
    }
}

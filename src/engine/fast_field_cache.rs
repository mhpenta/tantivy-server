use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use tantivy::columnar::{Column, StrColumn};
use tantivy::index::SegmentId;
use tantivy::{DateTime, Result, Searcher, SearcherGeneration, SegmentReader, Warmer};

use crate::engine::schema::{CompiledSchema, FieldKind};

/// Upper bound on cached `(segment_id, field, kind)` entries per index to avoid
/// unbounded growth on schemas with thousands of distinct fast fields.
const MAX_CACHED_COLUMNS: usize = 8_192;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum CacheColKind {
    I64,
    F64,
    Bool,
    Date,
    Str,
}

#[derive(Default)]
struct CacheEntries {
    columns: HashMap<(SegmentId, CacheColKind), HashMap<String, CachedCol>>,
    len: usize,
}

#[derive(Clone)]
enum CachedCol {
    I64(Option<Column<i64>>),
    F64(Option<Column<f64>>),
    Bool(Option<Column<bool>>),
    Date(Option<Column<DateTime>>),
    Str(Option<StrColumn>),
}

/// Per-index cache of opened Tantivy fast-field columns keyed by `(SegmentId, field, kind)`.
///
/// Tantivy's `FastFieldReaders` does not cache opened columns. For columns encoded with
/// `CodecType::BlockwiseLinear` (common for piecewise-linear/piecewise-constant fields such
/// as `start_idx`, `company_id`, and low-cardinality keyword ordinals), every call to
/// `fast_fields().i64(name)` / `.str(name)` deserializes all `ceil(num_rows / 512)` block
/// headers from the columnar footer (a cost that grows with segment size) and immediately
/// discards the `Arc<[Block]>` when the query returns.
///
/// Because Tantivy segment `.fast` files are write-once immutable for a given `SegmentId`
/// (deletes only update the separate `.del` bitset, merges produce fresh `SegmentId`s),
/// opened `Column<T>` / `StrColumn` handles are immutable and cheap (`Arc`-backed) to clone.
/// Stale segments are pruned via [`FastFieldWarmer`] generational garbage collection
/// (or [`FastFieldCache::retain_segments`] in standalone tests).
#[derive(Default)]
pub struct FastFieldCache {
    entries: RwLock<CacheEntries>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl std::fmt::Debug for FastFieldCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FastFieldCache")
            .field("len", &self.len())
            .field("hits", &self.hit_count())
            .field("misses", &self.miss_count())
            .finish()
    }
}

// SegmentCollector::collect cannot return an error. Open the column only
// on the first match, then return any opening failure from harvest.
pub(super) struct LazyColumn<T> {
    reader: SegmentReader,
    field: String,
    cache: Option<Arc<FastFieldCache>>,
    column: std::cell::OnceCell<Result<Option<T>>>,
}

impl<T> LazyColumn<T> {
    pub(super) fn new(
        reader: &SegmentReader,
        field: &str,
        cache: Option<Arc<FastFieldCache>>,
    ) -> Self {
        Self {
            reader: reader.clone(),
            field: field.to_owned(),
            cache,
            column: std::cell::OnceCell::new(),
        }
    }

    #[inline]
    pub(super) fn get(
        &self,
        open: impl FnOnce(&SegmentReader, &str, Option<&FastFieldCache>) -> Result<Option<T>>,
    ) -> Option<&T> {
        match self
            .column
            .get_or_init(|| open(&self.reader, &self.field, self.cache.as_deref()))
        {
            Ok(col) => col.as_ref(),
            Err(_) => None,
        }
    }

    pub(super) fn finish(self) -> Result<Option<T>> {
        self.column.into_inner().unwrap_or(Ok(None))
    }
}

pub(super) fn decode_ordinal(column: &StrColumn, ord: u64) -> std::io::Result<String> {
    let mut value = String::new();
    if !column.ord_to_str(ord, &mut value)? {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("unknown string ordinal {ord}"),
        ));
    }
    Ok(value)
}

impl FastFieldCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get_i64(&self, seg: &SegmentReader, field: &str) -> Result<Option<Column<i64>>> {
        let key = (seg.segment_id(), CacheColKind::I64);
        if let Some(CachedCol::I64(col)) = self.lookup(key, field) {
            return Ok(col);
        }
        let opened = seg.fast_fields().column_opt(field)?;
        self.insert(key, field, CachedCol::I64(opened.clone()));
        Ok(opened)
    }

    pub fn get_f64(&self, seg: &SegmentReader, field: &str) -> Result<Option<Column<f64>>> {
        let key = (seg.segment_id(), CacheColKind::F64);
        if let Some(CachedCol::F64(col)) = self.lookup(key, field) {
            return Ok(col);
        }
        let opened = seg.fast_fields().column_opt(field)?;
        self.insert(key, field, CachedCol::F64(opened.clone()));
        Ok(opened)
    }

    pub fn get_bool(&self, seg: &SegmentReader, field: &str) -> Result<Option<Column<bool>>> {
        let key = (seg.segment_id(), CacheColKind::Bool);
        if let Some(CachedCol::Bool(col)) = self.lookup(key, field) {
            return Ok(col);
        }
        let opened = seg.fast_fields().column_opt(field)?;
        self.insert(key, field, CachedCol::Bool(opened.clone()));
        Ok(opened)
    }

    pub fn get_date(&self, seg: &SegmentReader, field: &str) -> Result<Option<Column<DateTime>>> {
        let key = (seg.segment_id(), CacheColKind::Date);
        if let Some(CachedCol::Date(col)) = self.lookup(key, field) {
            return Ok(col);
        }
        let opened = seg.fast_fields().column_opt(field)?;
        self.insert(key, field, CachedCol::Date(opened.clone()));
        Ok(opened)
    }

    pub fn get_str(&self, seg: &SegmentReader, field: &str) -> Result<Option<StrColumn>> {
        let key = (seg.segment_id(), CacheColKind::Str);
        if let Some(CachedCol::Str(col)) = self.lookup(key, field) {
            return Ok(col);
        }
        let opened = seg.fast_fields().str(field)?;
        self.insert(key, field, CachedCol::Str(opened.clone()));
        Ok(opened)
    }

    /// Pre-opens numeric and date fast-field columns across all live segments so the first
    /// range or sort query avoids cold `BlockwiseLinear` footer deserialization latency.
    /// Skips already-cached entries without disturbing query `hits`/`misses` counters.
    pub fn warm_numeric_and_date_fields(&self, searcher: &Searcher, schema: &CompiledSchema) {
        for (name, spec) in &schema.spec.fields {
            if !spec.fast {
                continue;
            }
            let kind = match spec.kind {
                FieldKind::Date => CacheColKind::Date,
                FieldKind::I64 => CacheColKind::I64,
                FieldKind::F64 => CacheColKind::F64,
                _ => continue,
            };
            for seg in searcher.segment_readers() {
                let key = (seg.segment_id(), kind);
                if self.contains(key, name) {
                    continue;
                }
                let result = match kind {
                    CacheColKind::Date => seg
                        .fast_fields()
                        .column_opt(name)
                        .map(|c| self.insert(key, name, CachedCol::Date(c))),
                    CacheColKind::I64 => seg
                        .fast_fields()
                        .column_opt(name)
                        .map(|c| self.insert(key, name, CachedCol::I64(c))),
                    CacheColKind::F64 => seg
                        .fast_fields()
                        .column_opt(name)
                        .map(|c| self.insert(key, name, CachedCol::F64(c))),
                    _ => Ok(()),
                };
                if let Err(error) = result {
                    tracing::warn!(%error, field = %name, "could not warm fast field");
                }
            }
        }
    }

    /// Evicts cached columns belonging to segments that are no longer live in `searcher`.
    pub fn retain_segments(&self, searcher: &Searcher) {
        let live: HashSet<SegmentId> = searcher
            .segment_readers()
            .iter()
            .map(|r| r.segment_id())
            .collect();
        self.retain_segment_ids(&live);
    }

    /// Evicts cached columns not referenced by any live Tantivy `SearcherGeneration`
    /// (preserving columns still needed by pinned scroll searchers).
    pub fn retain_generations(&self, live_generations: &[&SearcherGeneration]) {
        let mut live = HashSet::new();
        for generation in live_generations {
            live.extend(generation.segments().keys().copied());
        }
        self.retain_segment_ids(&live);
    }

    fn retain_segment_ids(&self, live: &HashSet<SegmentId>) {
        if let Ok(mut guard) = self.entries.write() {
            guard
                .columns
                .retain(|(segment, _), _| live.contains(segment));
            guard.len = guard.columns.values().map(HashMap::len).sum();
        }
    }

    fn contains(&self, key: (SegmentId, CacheColKind), field: &str) -> bool {
        self.entries
            .read()
            .ok()
            .is_some_and(|g| g.columns.get(&key).is_some_and(|f| f.contains_key(field)))
    }

    pub fn len(&self) -> usize {
        self.entries.read().map(|g| g.len).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn hit_count(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    pub fn miss_count(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }

    fn lookup(&self, key: (SegmentId, CacheColKind), field: &str) -> Option<CachedCol> {
        let guard = self.entries.read().ok()?;
        if let Some(val) = guard.columns.get(&key).and_then(|fields| fields.get(field)) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Some(val.clone());
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    fn insert(&self, key: (SegmentId, CacheColKind), field: &str, val: CachedCol) {
        if let Ok(mut guard) = self.entries.write() {
            // Another reader might have populated this column since the miss.
            if guard
                .columns
                .get(&key)
                .is_some_and(|fields| fields.contains_key(field))
            {
                return;
            }
            if guard.len >= MAX_CACHED_COLUMNS {
                guard.columns.clear();
                guard.len = 0;
            }
            guard
                .columns
                .entry(key)
                .or_default()
                .insert(field.to_owned(), val);
            guard.len += 1;
        }
    }
}

/// Tantivy [`Warmer`] that pre-warms numeric and date fast-field columns on newly
/// committed or merged segments before the updated `Searcher` is published, and
/// garbage-collects cache entries once no live `SearcherGeneration` references them.
pub(crate) struct FastFieldWarmer {
    cache: Arc<FastFieldCache>,
    schema: Arc<CompiledSchema>,
}

impl FastFieldWarmer {
    pub(crate) fn new(cache: Arc<FastFieldCache>, schema: Arc<CompiledSchema>) -> Self {
        Self { cache, schema }
    }
}

impl Warmer for FastFieldWarmer {
    fn warm(&self, searcher: &Searcher) -> Result<()> {
        self.cache
            .warm_numeric_and_date_fields(searcher, &self.schema);
        Ok(())
    }

    fn garbage_collect(&self, live_generations: &[&SearcherGeneration]) {
        self.cache.retain_generations(live_generations);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cached_misses_and_failed_column_opens_are_distinct() {
        use tantivy::schema::{Schema, STORED};

        let mut builder = Schema::builder();
        let stored = builder.add_i64_field("stored", STORED);
        let index = tantivy::Index::create_in_ram(builder.build());
        let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();
        writer.add_document(tantivy::doc!(stored => 1i64)).unwrap();
        writer.commit().unwrap();
        let searcher = index.reader().unwrap().searcher();
        let segment = searcher.segment_reader(0);
        let cache = Arc::new(FastFieldCache::new());
        assert!(cache.get_i64(segment, "absent").unwrap().is_none());
        assert_eq!(cache.len(), 1);

        let col = LazyColumn::new(segment, "stored", Some(Arc::clone(&cache)));
        assert!(col
            .get(|reader, field, _| cache.get_i64(reader, field))
            .is_none());
        assert!(matches!(
            col.finish(),
            Err(tantivy::TantivyError::InvalidArgument(_))
        ));
        assert!(cache.get_i64(segment, "stored").is_err());
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn cache_cap_counts_columns_across_fields_and_kinds() {
        let cache = FastFieldCache::new();
        let segment = SegmentId::generate_random();
        let key = (segment, CacheColKind::I64);
        for i in 0..MAX_CACHED_COLUMNS {
            cache.insert(key, &i.to_string(), CachedCol::I64(None));
        }
        cache.insert(key, "0", CachedCol::I64(None));
        assert_eq!(cache.len(), MAX_CACHED_COLUMNS);
        assert!(matches!(cache.lookup(key, "0"), Some(CachedCol::I64(None))));
        cache.insert((segment, CacheColKind::Bool), "0", CachedCol::Bool(None));
        assert_eq!(cache.len(), 1);
        assert!(cache.lookup(key, "0").is_none());
    }

    #[test]
    fn warmer_prewarms_on_reload_and_gc_preserves_pinned_generations() {
        use serde_json::json;
        use std::sync::Weak;
        use tantivy::merge_policy::NoMergePolicy;
        use tantivy::{Index, ReloadPolicy, Warmer};

        let mapping = json!({
            "properties": {
                "company_id": { "type": "long" },
                "report_date": { "type": "date" },
                "form": { "type": "keyword" }
            }
        });
        let schema = Arc::new(CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap());
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        let cache = Arc::new(FastFieldCache::new());
        let warmer = Arc::new(FastFieldWarmer::new(
            Arc::clone(&cache),
            Arc::clone(&schema),
        ));
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .warmers(vec![Arc::downgrade(&warmer) as Weak<dyn Warmer>])
            .try_into()
            .unwrap();

        let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
        writer.set_merge_policy(Box::new(NoMergePolicy));

        for batch in 0..2i64 {
            let doc = schema
                .build_document(
                    &format!("d{batch}"),
                    &json!({
                        "company_id": 100 + batch,
                        "report_date": "2024-06-15T00:00:00Z",
                        "form": "10-K"
                    }),
                )
                .unwrap();
            writer.add_document(doc).unwrap();
            writer.commit().unwrap();
        }

        reader.reload().unwrap();
        let pinned_searcher = reader.searcher();
        assert_eq!(pinned_searcher.segment_readers().len(), 2);
        // Both segments' numeric + date columns (2 fields * 2 segments = 4) are pre-warmed.
        assert_eq!(cache.len(), 4);
        assert_eq!(cache.miss_count(), 0);

        for seg in pinned_searcher.segment_readers() {
            assert!(cache.get_i64(seg, "company_id").unwrap().is_some());
            assert!(cache.get_date(seg, "report_date").unwrap().is_some());
        }
        assert_eq!(cache.miss_count(), 0);
        assert_eq!(cache.hit_count(), 4);

        // Merge into 1 segment while `pinned_searcher` still holds the old generation.
        let seg_ids: Vec<_> = index
            .searchable_segment_metas()
            .unwrap()
            .into_iter()
            .map(|m| m.id())
            .collect();
        writer.merge(&seg_ids).wait().unwrap();
        reader.reload().unwrap();

        let merged_searcher = reader.searcher();
        assert_eq!(merged_searcher.segment_readers().len(), 1);
        // Old 2 segments (4 entries) are still retained for pinned_searcher, PLUS 2 for merged seg.
        assert_eq!(cache.len(), 6);
        assert!(cache
            .get_i64(merged_searcher.segment_reader(0), "company_id")
            .unwrap()
            .is_some());
        assert_eq!(cache.miss_count(), 0);

        // Dropping the pinned searcher allows Tantivy's background warmer GC thread
        // (1s interval) to evict the 2 replaced segments without any further commit.
        drop(pinned_searcher);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        while cache.len() != 2 && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        assert_eq!(cache.len(), 2);
        // The merged segment remains warm in the cache with zero misses.
        assert!(cache
            .get_i64(merged_searcher.segment_reader(0), "company_id")
            .unwrap()
            .is_some());
        assert!(cache
            .get_date(merged_searcher.segment_reader(0), "report_date")
            .unwrap()
            .is_some());
        assert_eq!(cache.miss_count(), 0);
    }
}

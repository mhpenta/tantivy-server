use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;

use tantivy::columnar::{Column, StrColumn};
use tantivy::index::SegmentId;
use tantivy::{DateTime, Searcher, SegmentReader};

use crate::engine::schema::{CompiledSchema, FieldKind};
use crate::error::Result;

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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CacheKey {
    segment_id: SegmentId,
    field: String,
    kind: CacheColKind,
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
/// as `start_idx`, `cik`, and low-cardinality keyword ordinals), every call to
/// `fast_fields().i64(name)` / `.str(name)` deserializes all `ceil(num_rows / 512)` block
/// headers from the columnar footer (~39 ms across 153M docs / 29 segments) and immediately
/// discards the `Arc<[Block]>` when the query returns.
///
/// Because Tantivy segment `.fast` files are write-once immutable for a given `SegmentId`
/// (deletes only update the separate `.del` bitset, merges produce fresh `SegmentId`s),
/// opened `Column<T>` / `StrColumn` handles are immutable and cheap (`Arc`-backed) to clone.
/// Stale segments are pruned via [`FastFieldCache::retain_segments`] after each reader reload.
#[derive(Default)]
pub struct FastFieldCache {
    entries: RwLock<HashMap<CacheKey, CachedCol>>,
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

impl FastFieldCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get_i64(&self, seg: &SegmentReader, field: &str) -> Option<Column<i64>> {
        let key = CacheKey {
            segment_id: seg.segment_id(),
            field: field.to_string(),
            kind: CacheColKind::I64,
        };
        if let Some(CachedCol::I64(col)) = self.lookup(&key) {
            return col;
        }
        let opened = seg.fast_fields().i64(field).ok();
        self.insert(key, CachedCol::I64(opened.clone()));
        opened
    }

    pub fn get_f64(&self, seg: &SegmentReader, field: &str) -> Option<Column<f64>> {
        let key = CacheKey {
            segment_id: seg.segment_id(),
            field: field.to_string(),
            kind: CacheColKind::F64,
        };
        if let Some(CachedCol::F64(col)) = self.lookup(&key) {
            return col;
        }
        let opened = seg.fast_fields().f64(field).ok();
        self.insert(key, CachedCol::F64(opened.clone()));
        opened
    }

    pub fn get_bool(&self, seg: &SegmentReader, field: &str) -> Option<Column<bool>> {
        let key = CacheKey {
            segment_id: seg.segment_id(),
            field: field.to_string(),
            kind: CacheColKind::Bool,
        };
        if let Some(CachedCol::Bool(col)) = self.lookup(&key) {
            return col;
        }
        let opened = seg.fast_fields().bool(field).ok();
        self.insert(key, CachedCol::Bool(opened.clone()));
        opened
    }

    pub fn get_date(&self, seg: &SegmentReader, field: &str) -> Option<Column<DateTime>> {
        let key = CacheKey {
            segment_id: seg.segment_id(),
            field: field.to_string(),
            kind: CacheColKind::Date,
        };
        if let Some(CachedCol::Date(col)) = self.lookup(&key) {
            return col;
        }
        let opened = seg.fast_fields().date(field).ok();
        self.insert(key, CachedCol::Date(opened.clone()));
        opened
    }

    pub fn get_str(&self, seg: &SegmentReader, field: &str) -> Result<Option<StrColumn>> {
        let key = CacheKey {
            segment_id: seg.segment_id(),
            field: field.to_string(),
            kind: CacheColKind::Str,
        };
        if let Some(CachedCol::Str(col)) = self.lookup(&key) {
            return Ok(col);
        }
        let opened = seg.fast_fields().str(field)?;
        self.insert(key, CachedCol::Str(opened.clone()));
        Ok(opened)
    }

    /// Pre-opens numeric and date fast-field columns across all live segments so the first
    /// range or sort query avoids cold `BlockwiseLinear` footer deserialization latency.
    pub fn warm_numeric_and_date_fields(&self, searcher: &Searcher, schema: &CompiledSchema) {
        for (name, spec) in &schema.spec.fields {
            if !spec.fast {
                continue;
            }
            for seg in searcher.segment_readers() {
                match spec.kind {
                    FieldKind::Date => {
                        let _ = self.get_date(seg, name);
                    }
                    FieldKind::I64 => {
                        let _ = self.get_i64(seg, name);
                    }
                    FieldKind::F64 => {
                        let _ = self.get_f64(seg, name);
                    }
                    FieldKind::Bool | FieldKind::Keyword | FieldKind::Text => {}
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
        if let Ok(mut guard) = self.entries.write() {
            guard.retain(|k, _| live.contains(&k.segment_id));
        }
    }

    pub fn len(&self) -> usize {
        self.entries.read().map(|g| g.len()).unwrap_or(0)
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

    fn lookup(&self, key: &CacheKey) -> Option<CachedCol> {
        let guard = self.entries.read().ok()?;
        if let Some(val) = guard.get(key) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Some(val.clone());
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    fn insert(&self, key: CacheKey, val: CachedCol) {
        if let Ok(mut guard) = self.entries.write() {
            if guard.len() >= MAX_CACHED_COLUMNS && !guard.contains_key(&key) {
                guard.clear();
            }
            guard.entry(key).or_insert(val);
        }
    }
}

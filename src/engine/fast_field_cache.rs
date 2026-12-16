use std::collections::{HashMap, HashSet};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use tantivy::columnar::{Column, StrColumn};
use tantivy::index::SegmentId;
use tantivy::{DateTime, Searcher, SegmentReader};

use crate::error::Result;

/// Upper bound on cached `(segment_id, field, kind)` entries per index to avoid
/// unbounded growth on schemas with thousands of distinct fast fields.
const MAX_CACHED_COLUMNS: usize = 8_192;

/// Memory budget for cached per-segment range filter bitsets (128 MiB).
const MAX_RANGE_BITSET_BYTES: usize = 128 * 1024 * 1024;
const MAX_RANGE_SEEN_KEYS: usize = 4_096;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RangeBoundKey {
    Unbounded,
    Included(i64),
    Excluded(i64),
}

impl RangeBoundKey {
    pub fn from_i64_bound(b: Bound<i64>) -> Self {
        match b {
            Bound::Unbounded => Self::Unbounded,
            Bound::Included(v) => Self::Included(v),
            Bound::Excluded(v) => Self::Excluded(v),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RangeBitsetKey {
    pub segment_id: SegmentId,
    pub field: String,
    pub lower: RangeBoundKey,
    pub upper: RangeBoundKey,
}

#[derive(Debug)]
pub struct CachedBitset {
    pub words: Vec<u64>,
    pub max_doc: u32,
    pub count: u32,
}

impl CachedBitset {
    #[inline]
    pub fn byte_len(&self) -> usize {
        self.words.len() * std::mem::size_of::<u64>()
    }

    #[inline]
    pub fn next_set_bit(&self, from: u32) -> Option<u32> {
        if from >= self.max_doc {
            return None;
        }
        let mut word_idx = (from >> 6) as usize;
        if word_idx >= self.words.len() {
            return None;
        }
        let bit_off = from & 63;
        let mut w = self.words[word_idx] & (!0u64 << bit_off);
        loop {
            if w != 0 {
                let doc = ((word_idx as u32) << 6) + w.trailing_zeros();
                return if doc < self.max_doc { Some(doc) } else { None };
            }
            word_idx += 1;
            if word_idx >= self.words.len() {
                return None;
            }
            w = self.words[word_idx];
        }
    }
}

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
    range_seen: RwLock<HashSet<RangeBitsetKey>>,
    range_bitsets: RwLock<HashMap<RangeBitsetKey, Arc<CachedBitset>>>,
    range_bitset_bytes: AtomicUsize,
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

    /// Look up a cached range filter bitset for `(segment_id, field, lower, upper)`.
    pub fn get_range_bitset(&self, key: &RangeBitsetKey) -> Option<Arc<CachedBitset>> {
        self.range_bitsets.read().ok()?.get(key).cloned()
    }

    /// Usage-tracking gate (mirrors Lucene's UsageTrackingQueryCachingPolicy):
    /// returns `true` on the 2nd+ time a filter key is seen so one-off filters never
    /// pay bitset build cost, while repeated filters (like Modeledge's 5y/1y date bounds)
    /// are cached per immutable segment.
    pub fn should_cache_range_bitset(&self, key: &RangeBitsetKey) -> bool {
        if let Ok(guard) = self.range_seen.read() {
            if guard.contains(key) {
                return true;
            }
        }
        if let Ok(mut guard) = self.range_seen.write() {
            if guard.len() >= MAX_RANGE_SEEN_KEYS {
                guard.clear();
            }
            return !guard.insert(key.clone());
        }
        false
    }

    pub fn insert_range_bitset(&self, key: RangeBitsetKey, bitset: Arc<CachedBitset>) {
        let bytes = bitset.byte_len();
        if bytes > MAX_RANGE_BITSET_BYTES / 2 {
            return;
        }
        if let Ok(mut guard) = self.range_bitsets.write() {
            if guard.contains_key(&key) {
                return;
            }
            if self.range_bitset_bytes.load(Ordering::Relaxed) + bytes > MAX_RANGE_BITSET_BYTES {
                guard.clear();
                self.range_bitset_bytes.store(0, Ordering::Relaxed);
            }
            guard.insert(key, bitset);
            self.range_bitset_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    /// Evicts cached columns and range bitsets belonging to segments that are no longer live.
    pub fn retain_segments(&self, searcher: &Searcher) {
        let live: HashSet<SegmentId> = searcher
            .segment_readers()
            .iter()
            .map(|r| r.segment_id())
            .collect();
        if let Ok(mut guard) = self.entries.write() {
            guard.retain(|k, _| live.contains(&k.segment_id));
        }
        if let Ok(mut guard) = self.range_seen.write() {
            guard.retain(|k| live.contains(&k.segment_id));
        }
        if let Ok(mut guard) = self.range_bitsets.write() {
            guard.retain(|k, _| live.contains(&k.segment_id));
            let remaining: usize = guard.values().map(|b| b.byte_len()).sum();
            self.range_bitset_bytes.store(remaining, Ordering::Relaxed);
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

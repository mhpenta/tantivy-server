//! Single-pass multi-aggregation collector over cached fast fields.
//!
//! Combines any number of fast `terms` (`i64` / `keyword`) and fast `cardinality`
//! (`keyword` / `i64` / `f64` / `date` / `bool`) aggregations — plus optional
//! `DocAddress` collection for co-occurring stored-source aggregations and the
//! exact `total_matches` count — into a single `Searcher::search` pass using
//! `LazyColumn` and `FastFieldCache`.
//!
//! Cardinality aggregations remain exact up to [`EXACT_CARDINALITY_LIMIT`] (40,000
//! distinct values, matching Elasticsearch's maximum `precision_threshold`) and
//! promote automatically to a fixed 16 KiB HyperLogLog sketch (`p = 14`, ~0.81%
//! standard error) above that threshold so high-cardinality multi-segment queries
//! run in strictly bounded memory.

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use serde_json::{json, Map, Value};
use tantivy::collector::{Collector, SegmentCollector};
use tantivy::columnar::{Cardinality, Column, MonotonicallyMappableToU64, StrColumn};
use tantivy::query::{EmptyQuery, Query, TermQuery};
use tantivy::schema::IndexRecordOption;
use tantivy::{DateTime, DocAddress, DocId, Score, SegmentOrdinal, SegmentReader, Term};

use super::options::{FieldAggregation, MetricKind, TermsOptions};
use super::terms::{TermCounts, TermValues};
use super::{needs_custom_execution, AggContext};
use crate::engine::fast_field_cache::{FastFieldCache, LazyColumn};
use crate::engine::schema::{CompiledSchema, FieldKind};
use crate::engine::search::run_search_with_executor;
use crate::error::Result;

/// Exact-set upper bound before promoting cardinality state to a fixed 16 KiB HLL sketch.
/// Matches Elasticsearch's maximum `precision_threshold` (40,000).
const EXACT_CARDINALITY_LIMIT: usize = 40_000;

/// Sparse-to-bitset promotion threshold for per-segment string term ordinals.
const ORD_BITSET_PROMOTE_LEN: usize = 16_384;

/// Maximum dictionary term ordinal for compact bitset representation (16M bits = 2 MiB).
const ORD_BITSET_MAX_ORD: u64 = 16_000_000;

/// HyperLogLog precision `p = 14` (`2^14 = 16,384` registers = 16 KiB fixed, ~0.81% SE).
const HLL_P: u32 = 14;
const HLL_M: usize = 1 << HLL_P;

#[derive(Clone)]
struct HllSketch {
    registers: Box<[u8; HLL_M]>,
}

impl HllSketch {
    fn new() -> Self {
        Self {
            registers: vec![0u8; HLL_M]
                .into_boxed_slice()
                .try_into()
                .expect("exact HLL register length"),
        }
    }

    #[inline]
    fn insert_hash(&mut self, hash: u64) {
        let idx = (hash >> (64 - HLL_P)) as usize;
        let suffix = hash << HLL_P;
        let rho = (suffix.leading_zeros().min(64 - HLL_P) + 1) as u8;
        if rho > self.registers[idx] {
            self.registers[idx] = rho;
        }
    }

    #[inline]
    fn insert_bytes(&mut self, bytes: &[u8]) {
        // `DefaultHasher::new()` uses fixed SipHash-1-3 keys (0, 0), so hashes are
        // identical across all segments, threads, and shards within the process.
        let mut hasher = DefaultHasher::new();
        bytes.hash(&mut hasher);
        self.insert_hash(hasher.finish());
    }

    #[inline]
    fn insert_u64(&mut self, val: u64) {
        let mut hasher = DefaultHasher::new();
        val.hash(&mut hasher);
        self.insert_hash(hasher.finish());
    }

    fn merge(&mut self, other: &Self) {
        for (dst, &src) in self.registers.iter_mut().zip(other.registers.iter()) {
            if src > *dst {
                *dst = src;
            }
        }
    }

    fn estimate(&self) -> u64 {
        let m = HLL_M as f64;
        let alpha = 0.7213 / (1.0 + 1.079 / m);
        let mut inv_sum = 0.0f64;
        let mut zeros = 0usize;
        for &reg in self.registers.iter() {
            if reg == 0 {
                zeros += 1;
                inv_sum += 1.0;
            } else {
                // Exact power-of-two IEEE-754 representation of 2^(-reg).
                inv_sum += f64::from_bits((1023u64 - u64::from(reg)) << 52);
            }
        }
        let raw = alpha * m * m / inv_sum;
        let est = if raw <= 2.5 * m && zeros > 0 {
            m * (m / (zeros as f64)).ln()
        } else {
            raw
        };
        est.round() as u64
    }
}

/// Compact per-segment ordinal set that starts sparse and promotes to a bitset
/// on high-cardinality segments to avoid multi-megabyte `HashSet<u64>` allocations.
enum OrdSet {
    Sparse(HashSet<u64>),
    Dense { bits: Vec<u64>, len: usize },
}

impl Default for OrdSet {
    fn default() -> Self {
        Self::Sparse(HashSet::new())
    }
}

impl OrdSet {
    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Sparse(s) => s.len(),
            Self::Dense { len, .. } => *len,
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    fn insert(&mut self, ord: u64, max_ord: u64) {
        match self {
            Self::Sparse(set) => {
                set.insert(ord);
                if set.len() >= ORD_BITSET_PROMOTE_LEN && max_ord <= ORD_BITSET_MAX_ORD {
                    let words = (max_ord as usize / 64) + 1;
                    let mut bits = vec![0u64; words];
                    let mut len = 0usize;
                    for &o in set.iter() {
                        let idx = (o as usize) >> 6;
                        let mask = 1u64 << (o & 63);
                        if bits[idx] & mask == 0 {
                            bits[idx] |= mask;
                            len += 1;
                        }
                    }
                    *self = Self::Dense { bits, len };
                }
            }
            Self::Dense { bits, len } => {
                let idx = (ord as usize) >> 6;
                if idx < bits.len() {
                    let mask = 1u64 << (ord & 63);
                    if bits[idx] & mask == 0 {
                        bits[idx] |= mask;
                        *len += 1;
                    }
                }
            }
        }
    }

    fn for_each_sorted_chunk(
        self,
        chunk_size: usize,
        mut f: impl FnMut(&[u64]) -> tantivy::Result<()>,
    ) -> tantivy::Result<()> {
        match self {
            Self::Sparse(set) => {
                let mut ords: Vec<u64> = set.into_iter().collect();
                ords.sort_unstable();
                for chunk in ords.chunks(chunk_size) {
                    f(chunk)?;
                }
            }
            Self::Dense { bits, len } => {
                let mut buf = Vec::with_capacity(len.min(chunk_size));
                for (word_idx, mut word) in bits.into_iter().enumerate() {
                    let base = (word_idx as u64) << 6;
                    while word != 0 {
                        let tz = word.trailing_zeros() as u64;
                        buf.push(base + tz);
                        word &= word - 1;
                        if buf.len() == chunk_size {
                            f(&buf)?;
                            buf.clear();
                        }
                    }
                }
                if !buf.is_empty() {
                    f(&buf)?;
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) enum FastCardinalityKind {
    Keyword,
    I64,
    F64,
    Date,
    Bool,
}

#[derive(Clone, Copy)]
pub(super) enum FastAggSpec<'a> {
    TermsI64(TermsOptions<'a>),
    TermsStr(TermsOptions<'a>),
    Cardinality {
        field: &'a str,
        kind: FastCardinalityKind,
    },
}

/// Returns a single-pass fast spec if this aggregation can join [`FastAggBatch`].
pub(super) fn classify<'a>(
    agg: FieldAggregation<'a>,
    raw_obj: &Map<String, Value>,
    schema: &CompiledSchema,
    distributed: bool,
) -> Option<FastAggSpec<'a>> {
    match agg {
        FieldAggregation::Terms(options) => {
            if !options.supports_fast_path {
                return None;
            }
            if !distributed
                && options
                    .children
                    .is_some_and(|subs| !needs_custom_execution(subs, schema))
            {
                return None;
            }
            match schema.field_spec(options.field)?.kind {
                FieldKind::I64 => Some(FastAggSpec::TermsI64(options)),
                FieldKind::Keyword => Some(FastAggSpec::TermsStr(options)),
                _ => None,
            }
        }
        FieldAggregation::Metric {
            field,
            kind: MetricKind::Cardinality,
        } => {
            let def = raw_obj.get("cardinality")?.as_object()?;
            // Defer `missing` or extra options to Tantivy's native cardinality collector.
            if !def
                .keys()
                .all(|k| matches!(k.as_str(), "field" | "precision_threshold"))
            {
                return None;
            }
            let kind = match schema.field_spec(field)?.kind {
                FieldKind::Keyword => FastCardinalityKind::Keyword,
                FieldKind::I64 => FastCardinalityKind::I64,
                FieldKind::F64 => FastCardinalityKind::F64,
                FieldKind::Date => FastCardinalityKind::Date,
                FieldKind::Bool => FastCardinalityKind::Bool,
                FieldKind::Text => return None,
            };
            Some(FastAggSpec::Cardinality { field, kind })
        }
        _ => None,
    }
}

pub(super) struct BatchResult {
    pub(super) values: Map<String, Value>,
    pub(super) total: u64,
    /// Per-shard collected `DocAddress`es when stored-source capture was requested.
    pub(super) stored_addrs: Vec<Vec<DocAddress>>,
}

/// Build a single-shard [`MultiFastAggCollector`] for standalone or fused execution.
pub(super) fn build_collector(
    aggs: &[(&str, FastAggSpec<'_>)],
    ctx: AggContext<'_>,
    multi_shard: bool,
    capture_addrs_limit: Option<usize>,
) -> MultiFastAggCollector {
    MultiFastAggCollector {
        specs: aggs.iter().map(|(_, s)| CollectorSpec::from(*s)).collect(),
        force_scoring: ctx.force_scoring,
        fast_field_cache: ctx.fast_field_cache.cloned(),
        decode_str_cardinality: multi_shard || ctx.searcher.segment_readers().len() > 1,
        capture_addrs_limit,
    }
}

/// Format a single-shard [`MultiFastAggFruit`] into the Elasticsearch response map.
pub(super) fn finish_single_shard(
    aggs: &[(&str, FastAggSpec<'_>)],
    ctx: AggContext<'_>,
    fruit: MultiFastAggFruit,
    capture_addrs: bool,
) -> Result<BatchResult> {
    let shard_addrs = if capture_addrs {
        vec![fruit.addrs]
    } else {
        Vec::new()
    };
    finish_slots(aggs, &[ctx], fruit.slots, fruit.total_matches, shard_addrs)
}

/// Execute all batched fast aggregations (and optionally capture `DocAddress`es for
/// stored-source fallback aggregations) in a single search pass per shard.
pub(super) fn execute(
    aggs: &[(&str, FastAggSpec<'_>)],
    shards: &[AggContext<'_>],
    capture_addrs_limit: Option<usize>,
) -> Result<BatchResult> {
    let multi_shard = shards.len() > 1;
    let mut merged: Vec<MergedSlot> = aggs.iter().map(|(_, s)| MergedSlot::empty(*s)).collect();
    let mut total_matches = 0u64;
    let mut shard_addrs = Vec::with_capacity(if capture_addrs_limit.is_some() {
        shards.len()
    } else {
        0
    });

    for ctx in shards {
        let collector = build_collector(aggs, *ctx, multi_shard, capture_addrs_limit);
        let fruit = run_search_with_executor(ctx.searcher, ctx.query, &collector, ctx.executor)?;
        total_matches += fruit.total_matches;
        if capture_addrs_limit.is_some() {
            shard_addrs.push(fruit.addrs);
        }
        merge_slot_vecs(&mut merged, fruit.slots);
    }

    finish_slots(aggs, shards, merged, total_matches, shard_addrs)
}

fn finish_slots(
    aggs: &[(&str, FastAggSpec<'_>)],
    shards: &[AggContext<'_>],
    merged: Vec<MergedSlot>,
    total_matches: u64,
    shard_addrs: Vec<Vec<DocAddress>>,
) -> Result<BatchResult> {
    let mut out = Map::with_capacity(aggs.len());
    let term_query =
        |term| Ok(Box::new(TermQuery::new(term, IndexRecordOption::Basic)) as Box<dyn Query>);

    for ((name, spec), slot) in aggs.iter().zip(merged) {
        let value = match (spec, slot) {
            (FastAggSpec::TermsI64(options), MergedSlot::TermsI64(counts)) => {
                let field = options.field;
                options.finish(counts.into_iter(), shards, Ord::cmp, |key, ctx| {
                    let Some(handle) = ctx.schema.field_handle(field) else {
                        return Ok(Box::new(EmptyQuery));
                    };
                    term_query(Term::from_field_i64(handle, *key))
                })?
            }
            (FastAggSpec::TermsStr(options), MergedSlot::TermsStr(counts)) => {
                let field = options.field;
                options.finish(counts.into_iter(), shards, Ord::cmp, |key, ctx| {
                    let Some(handle) = ctx.schema.field_handle(field) else {
                        return Ok(Box::new(EmptyQuery));
                    };
                    term_query(Term::from_field_text(handle, key))
                })?
            }
            (FastAggSpec::Cardinality { .. }, MergedSlot::CardU64(state)) => {
                json!({ "value": state.count() })
            }
            (FastAggSpec::Cardinality { .. }, MergedSlot::CardStr(state)) => {
                json!({ "value": state.count() })
            }
            _ => unreachable!("mismatched fast batch slot"),
        };
        out.insert((*name).to_owned(), value);
    }

    Ok(BatchResult {
        values: out,
        total: total_matches,
        stored_addrs: shard_addrs,
    })
}

#[derive(Clone)]
enum CollectorSpec {
    TermsI64(String),
    TermsStr(String),
    CardStr(String),
    CardI64(String),
    CardF64(String),
    CardDate(String),
    CardBool(String),
}

impl From<FastAggSpec<'_>> for CollectorSpec {
    fn from(spec: FastAggSpec<'_>) -> Self {
        match spec {
            FastAggSpec::TermsI64(o) => Self::TermsI64(o.field.to_owned()),
            FastAggSpec::TermsStr(o) => Self::TermsStr(o.field.to_owned()),
            FastAggSpec::Cardinality { field, kind } => match kind {
                FastCardinalityKind::Keyword => Self::CardStr(field.to_owned()),
                FastCardinalityKind::I64 => Self::CardI64(field.to_owned()),
                FastCardinalityKind::F64 => Self::CardF64(field.to_owned()),
                FastCardinalityKind::Date => Self::CardDate(field.to_owned()),
                FastCardinalityKind::Bool => Self::CardBool(field.to_owned()),
            },
        }
    }
}

enum U64CardState {
    Exact(HashSet<u64>),
    Hll(HllSketch),
}

impl Default for U64CardState {
    fn default() -> Self {
        Self::Exact(HashSet::new())
    }
}

impl U64CardState {
    #[inline]
    fn insert(&mut self, val: u64) {
        match self {
            Self::Exact(set) => {
                if set.len() >= EXACT_CARDINALITY_LIMIT && !set.contains(&val) {
                    let mut hll = HllSketch::new();
                    for &existing in set.iter() {
                        hll.insert_u64(existing);
                    }
                    hll.insert_u64(val);
                    *self = Self::Hll(hll);
                } else {
                    set.insert(val);
                }
            }
            Self::Hll(hll) => hll.insert_u64(val),
        }
    }

    fn count(&self) -> u64 {
        match self {
            Self::Exact(set) => set.len() as u64,
            Self::Hll(hll) => hll.estimate(),
        }
    }

    fn merge(&mut self, other: Self) {
        match (std::mem::take(self), other) {
            (Self::Exact(mut a), Self::Exact(mut b)) => {
                if b.len() > a.len() {
                    std::mem::swap(&mut a, &mut b);
                }
                let mut iter = b.into_iter();
                while let Some(val) = iter.next() {
                    if a.len() >= EXACT_CARDINALITY_LIMIT && !a.contains(&val) {
                        let mut hll = HllSketch::new();
                        for existing in a {
                            hll.insert_u64(existing);
                        }
                        hll.insert_u64(val);
                        for rest in iter {
                            hll.insert_u64(rest);
                        }
                        *self = Self::Hll(hll);
                        return;
                    }
                    a.insert(val);
                }
                *self = Self::Exact(a);
            }
            (Self::Hll(mut hll), Self::Exact(set)) | (Self::Exact(set), Self::Hll(mut hll)) => {
                for val in set {
                    hll.insert_u64(val);
                }
                *self = Self::Hll(hll);
            }
            (Self::Hll(mut a), Self::Hll(b)) => {
                a.merge(&b);
                *self = Self::Hll(a);
            }
        }
    }
}

enum StrCardState {
    Empty,
    /// Fast path when only a single segment matched: exact count without FST decoding.
    ExactSingleSegment(u64),
    Exact(HashSet<Box<[u8]>>),
    Hll(HllSketch),
}

impl StrCardState {
    fn count(&self) -> u64 {
        match self {
            Self::Empty => 0,
            Self::ExactSingleSegment(n) => *n,
            Self::Exact(set) => set.len() as u64,
            Self::Hll(hll) => hll.estimate(),
        }
    }

    fn merge(&mut self, other: Self) {
        match (std::mem::replace(self, Self::Empty), other) {
            (Self::Empty, rhs) => *self = rhs,
            (lhs, Self::Empty) => *self = lhs,
            (Self::Exact(mut a), Self::Exact(mut b)) => {
                if b.len() > a.len() {
                    std::mem::swap(&mut a, &mut b);
                }
                let mut iter = b.into_iter();
                while let Some(val) = iter.next() {
                    if a.len() >= EXACT_CARDINALITY_LIMIT && !a.contains(&val) {
                        let mut hll = HllSketch::new();
                        for existing in a {
                            hll.insert_bytes(&existing);
                        }
                        hll.insert_bytes(&val);
                        for rest in iter {
                            hll.insert_bytes(&rest);
                        }
                        *self = Self::Hll(hll);
                        return;
                    }
                    a.insert(val);
                }
                *self = Self::Exact(a);
            }
            (Self::Hll(mut hll), Self::Exact(set)) | (Self::Exact(set), Self::Hll(mut hll)) => {
                for val in set {
                    hll.insert_bytes(&val);
                }
                *self = Self::Hll(hll);
            }
            (Self::Hll(mut a), Self::Hll(b)) => {
                a.merge(&b);
                *self = Self::Hll(a);
            }
            // ExactSingleSegment is only emitted when decoding is disabled (single segment, single shard).
            (Self::ExactSingleSegment(a), Self::ExactSingleSegment(b)) => {
                *self = Self::ExactSingleSegment(a.max(b));
            }
            (other, Self::ExactSingleSegment(_)) | (Self::ExactSingleSegment(_), other) => {
                *self = other;
            }
        }
    }
}

enum MergedSlot {
    TermsI64(HashMap<i64, u64>),
    TermsStr(HashMap<String, u64>),
    CardU64(U64CardState),
    CardStr(StrCardState),
}

impl MergedSlot {
    fn empty(spec: FastAggSpec<'_>) -> Self {
        match spec {
            FastAggSpec::TermsI64(_) => Self::TermsI64(HashMap::new()),
            FastAggSpec::TermsStr(_) => Self::TermsStr(HashMap::new()),
            FastAggSpec::Cardinality {
                kind: FastCardinalityKind::Keyword,
                ..
            } => Self::CardStr(StrCardState::Empty),
            FastAggSpec::Cardinality { .. } => Self::CardU64(U64CardState::default()),
        }
    }

    fn empty_for_collector(spec: &CollectorSpec) -> Self {
        match spec {
            CollectorSpec::TermsI64(_) => Self::TermsI64(HashMap::new()),
            CollectorSpec::TermsStr(_) => Self::TermsStr(HashMap::new()),
            CollectorSpec::CardStr(_) => Self::CardStr(StrCardState::Empty),
            CollectorSpec::CardI64(_)
            | CollectorSpec::CardF64(_)
            | CollectorSpec::CardDate(_)
            | CollectorSpec::CardBool(_) => Self::CardU64(U64CardState::default()),
        }
    }
}

fn merge_slot_vecs(acc: &mut [MergedSlot], next: Vec<MergedSlot>) {
    assert_eq!(acc.len(), next.len(), "mismatched fast batch slot count");
    for (slot, rhs) in acc.iter_mut().zip(next) {
        match (slot, rhs) {
            (MergedSlot::TermsI64(a), MergedSlot::TermsI64(b)) => {
                for (k, v) in b {
                    *a.entry(k).or_default() += v;
                }
            }
            (MergedSlot::TermsStr(a), MergedSlot::TermsStr(b)) => {
                for (k, v) in b {
                    *a.entry(k).or_default() += v;
                }
            }
            (MergedSlot::CardU64(a), MergedSlot::CardU64(b)) => a.merge(b),
            (MergedSlot::CardStr(a), MergedSlot::CardStr(b)) => a.merge(b),
            _ => unreachable!("mismatched fast batch slot merge"),
        }
    }
}

pub(super) struct MultiFastAggFruit {
    slots: Vec<MergedSlot>,
    total_matches: u64,
    addrs: Vec<DocAddress>,
}

pub(super) struct MultiFastAggCollector {
    specs: Vec<CollectorSpec>,
    force_scoring: bool,
    fast_field_cache: Option<Arc<FastFieldCache>>,
    decode_str_cardinality: bool,
    capture_addrs_limit: Option<usize>,
}

enum SegmentSlot {
    TermsI64 {
        col: LazyColumn<Column<i64>>,
        values: TermValues<i64>,
        counts: Option<TermCounts<i64>>,
    },
    TermsStr {
        col: LazyColumn<StrColumn>,
        ordinals: TermValues<u64>,
        counts: Option<TermCounts<u64>>,
    },
    CardStr {
        col: LazyColumn<StrColumn>,
        val_buf: Vec<u64>,
        seen: OrdSet,
        decode: bool,
    },
    CardI64 {
        col: LazyColumn<Column<i64>>,
        val_buf: Vec<i64>,
        seen: U64CardState,
    },
    CardF64 {
        col: LazyColumn<Column<f64>>,
        val_buf: Vec<f64>,
        seen: U64CardState,
    },
    CardDate {
        col: LazyColumn<Column<DateTime>>,
        val_buf: Vec<DateTime>,
        seen: U64CardState,
    },
    CardBool {
        col: LazyColumn<Column<bool>>,
        val_buf: Vec<bool>,
        seen: U64CardState,
    },
}

#[inline]
fn collect_card_u64<T>(
    col: &Column<T>,
    docs: &[DocId],
    val_buf: &mut Vec<T>,
    seen: &mut U64CardState,
) where
    T: MonotonicallyMappableToU64 + Copy + std::fmt::Debug + PartialOrd + Send + Sync + 'static,
{
    if col.values.num_vals() == 0 {
        return;
    }
    if col.get_cardinality() == Cardinality::Full {
        if let &[doc] = docs {
            seen.insert(col.values.get_val(doc).to_u64());
        } else {
            val_buf.resize(docs.len(), col.min_value());
            col.values.get_vals(docs, val_buf);
            for &v in val_buf.iter() {
                seen.insert(v.to_u64());
            }
        }
        return;
    }
    for &doc in docs {
        for v in col.values_for_doc(doc) {
            seen.insert(v.to_u64());
        }
    }
}

#[inline]
fn collect_card_ords(col: &Column<u64>, docs: &[DocId], val_buf: &mut Vec<u64>, seen: &mut OrdSet) {
    if col.values.num_vals() == 0 {
        return;
    }
    let max_ord = col.max_value();
    if col.get_cardinality() == Cardinality::Full {
        if let &[doc] = docs {
            seen.insert(col.values.get_val(doc), max_ord);
        } else {
            val_buf.resize(docs.len(), col.min_value());
            col.values.get_vals(docs, val_buf);
            for &ord in val_buf.iter() {
                seen.insert(ord, max_ord);
            }
        }
        return;
    }
    for &doc in docs {
        for ord in col.values_for_doc(doc) {
            seen.insert(ord, max_ord);
        }
    }
}

impl SegmentSlot {
    fn new(
        spec: &CollectorSpec,
        reader: &SegmentReader,
        cache: Option<Arc<FastFieldCache>>,
        decode_str_cardinality: bool,
    ) -> Self {
        match spec {
            CollectorSpec::TermsI64(f) => Self::TermsI64 {
                col: LazyColumn::new(reader, f, cache),
                values: TermValues::default(),
                counts: None,
            },
            CollectorSpec::TermsStr(f) => Self::TermsStr {
                col: LazyColumn::new(reader, f, cache),
                ordinals: TermValues::default(),
                counts: None,
            },
            CollectorSpec::CardStr(f) => Self::CardStr {
                col: LazyColumn::new(reader, f, cache),
                val_buf: Vec::new(),
                seen: OrdSet::default(),
                decode: decode_str_cardinality,
            },
            CollectorSpec::CardI64(f) => Self::CardI64 {
                col: LazyColumn::new(reader, f, cache),
                val_buf: Vec::new(),
                seen: U64CardState::default(),
            },
            CollectorSpec::CardF64(f) => Self::CardF64 {
                col: LazyColumn::new(reader, f, cache),
                val_buf: Vec::new(),
                seen: U64CardState::default(),
            },
            CollectorSpec::CardDate(f) => Self::CardDate {
                col: LazyColumn::new(reader, f, cache),
                val_buf: Vec::new(),
                seen: U64CardState::default(),
            },
            CollectorSpec::CardBool(f) => Self::CardBool {
                col: LazyColumn::new(reader, f, cache),
                val_buf: Vec::new(),
                seen: U64CardState::default(),
            },
        }
    }

    #[inline]
    fn collect_block(&mut self, docs: &[DocId]) {
        match self {
            Self::TermsI64 {
                col,
                values,
                counts,
            } => {
                if let Some(c) = col.get(|r, f, cache| match cache {
                    Some(cc) => cc.get_i64(r, f),
                    None => r.fast_fields().column_opt(f),
                }) {
                    values.count(c, docs, counts);
                }
            }
            Self::TermsStr {
                col,
                ordinals,
                counts,
            } => {
                if let Some(c) = col.get(|r, f, cache| match cache {
                    Some(cc) => cc.get_str(r, f),
                    None => r.fast_fields().str(f),
                }) {
                    ordinals.count(c.ords(), docs, counts);
                }
            }
            Self::CardStr {
                col, val_buf, seen, ..
            } => {
                if let Some(c) = col.get(|r, f, cache| match cache {
                    Some(cc) => cc.get_str(r, f),
                    None => r.fast_fields().str(f),
                }) {
                    collect_card_ords(c.ords(), docs, val_buf, seen);
                }
            }
            Self::CardI64 { col, val_buf, seen } => {
                if let Some(c) = col.get(|r, f, cache| match cache {
                    Some(cc) => cc.get_i64(r, f),
                    None => r.fast_fields().column_opt(f),
                }) {
                    collect_card_u64(c, docs, val_buf, seen);
                }
            }
            Self::CardF64 { col, val_buf, seen } => {
                if let Some(c) = col.get(|r, f, cache| match cache {
                    Some(cc) => cc.get_f64(r, f),
                    None => r.fast_fields().column_opt(f),
                }) {
                    collect_card_u64(c, docs, val_buf, seen);
                }
            }
            Self::CardDate { col, val_buf, seen } => {
                if let Some(c) = col.get(|r, f, cache| match cache {
                    Some(cc) => cc.get_date(r, f),
                    None => r.fast_fields().column_opt(f),
                }) {
                    collect_card_u64(c, docs, val_buf, seen);
                }
            }
            Self::CardBool { col, val_buf, seen } => {
                if let Some(c) = col.get(|r, f, cache| match cache {
                    Some(cc) => cc.get_bool(r, f),
                    None => r.fast_fields().column_opt(f),
                }) {
                    collect_card_u64(c, docs, val_buf, seen);
                }
            }
        }
    }

    fn harvest(self) -> tantivy::Result<MergedSlot> {
        match self {
            Self::TermsI64 { col, counts, .. } => {
                col.finish()?;
                Ok(MergedSlot::TermsI64(
                    counts.map(TermCounts::into_map).unwrap_or_default(),
                ))
            }
            Self::TermsStr { col, counts, .. } => {
                let (Some(col), Some(counts)) = (col.finish()?, counts) else {
                    return Ok(MergedSlot::TermsStr(HashMap::new()));
                };
                let mut pairs: Vec<(u64, u64)> = counts.into_map().into_iter().collect();
                pairs.sort_unstable_by_key(|&(ord, _)| ord);
                let ords: Vec<u64> = pairs.iter().map(|&(ord, _)| ord).collect();
                let mut out = HashMap::with_capacity(pairs.len());
                let mut idx = 0usize;
                col.dictionary().sorted_ords_to_term_cb(&ords, |bytes| {
                    let count = pairs[idx].1;
                    idx += 1;
                    if let Ok(s) = std::str::from_utf8(bytes) {
                        out.insert(s.to_owned(), count);
                    }
                })?;
                Ok(MergedSlot::TermsStr(out))
            }
            Self::CardStr {
                col, seen, decode, ..
            } => {
                let Some(col) = col.finish()? else {
                    return Ok(MergedSlot::CardStr(StrCardState::Empty));
                };
                if seen.is_empty() {
                    return Ok(MergedSlot::CardStr(StrCardState::Empty));
                }
                if !decode {
                    return Ok(MergedSlot::CardStr(StrCardState::ExactSingleSegment(
                        seen.len() as u64,
                    )));
                }
                let unique_count = seen.len();
                if unique_count <= EXACT_CARDINALITY_LIMIT {
                    let mut decoded = HashSet::with_capacity(unique_count);
                    seen.for_each_sorted_chunk(8_192, |ords| {
                        col.dictionary().sorted_ords_to_term_cb(ords, |bytes| {
                            decoded.insert(Box::from(bytes));
                        })?;
                        Ok(())
                    })?;
                    Ok(MergedSlot::CardStr(StrCardState::Exact(decoded)))
                } else {
                    let mut hll = HllSketch::new();
                    seen.for_each_sorted_chunk(8_192, |ords| {
                        col.dictionary().sorted_ords_to_term_cb(ords, |bytes| {
                            hll.insert_bytes(bytes);
                        })?;
                        Ok(())
                    })?;
                    Ok(MergedSlot::CardStr(StrCardState::Hll(hll)))
                }
            }
            Self::CardI64 { col, seen, .. } => {
                col.finish()?;
                Ok(MergedSlot::CardU64(seen))
            }
            Self::CardF64 { col, seen, .. } => {
                col.finish()?;
                Ok(MergedSlot::CardU64(seen))
            }
            Self::CardDate { col, seen, .. } => {
                col.finish()?;
                Ok(MergedSlot::CardU64(seen))
            }
            Self::CardBool { col, seen, .. } => {
                col.finish()?;
                Ok(MergedSlot::CardU64(seen))
            }
        }
    }
}

const DOC_BUF_LEN: usize = 64;

pub(super) struct MultiFastAggSegmentCollector {
    seg_ord: SegmentOrdinal,
    slots: Vec<SegmentSlot>,
    total_matches: u64,
    addrs: Vec<DocAddress>,
    capture_addrs_limit: Option<usize>,
    doc_buf: [DocId; DOC_BUF_LEN],
    doc_buf_len: usize,
}

impl Collector for MultiFastAggCollector {
    type Fruit = MultiFastAggFruit;
    type Child = MultiFastAggSegmentCollector;

    fn for_segment(
        &self,
        segment_local_id: SegmentOrdinal,
        segment_reader: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        let slots = self
            .specs
            .iter()
            .map(|spec| {
                SegmentSlot::new(
                    spec,
                    segment_reader,
                    self.fast_field_cache.clone(),
                    self.decode_str_cardinality,
                )
            })
            .collect();
        Ok(MultiFastAggSegmentCollector {
            seg_ord: segment_local_id,
            slots,
            total_matches: 0,
            addrs: Vec::new(),
            capture_addrs_limit: self.capture_addrs_limit,
            doc_buf: [0; DOC_BUF_LEN],
            doc_buf_len: 0,
        })
    }

    fn requires_scoring(&self) -> bool {
        self.force_scoring
    }

    fn merge_fruits(
        &self,
        segment_fruits: Vec<tantivy::Result<MultiFastAggFruit>>,
    ) -> tantivy::Result<MultiFastAggFruit> {
        let mut iter = segment_fruits.into_iter();
        let Some(first) = iter.next().transpose()? else {
            return Ok(MultiFastAggFruit {
                slots: self
                    .specs
                    .iter()
                    .map(MergedSlot::empty_for_collector)
                    .collect(),
                total_matches: 0,
                addrs: Vec::new(),
            });
        };
        let mut merged_slots = first.slots;
        let mut total = first.total_matches;
        let mut addrs = first.addrs;
        let limit = self.capture_addrs_limit.unwrap_or(0);
        for fruit in iter {
            let fruit = fruit?;
            total += fruit.total_matches;
            merge_slot_vecs(&mut merged_slots, fruit.slots);
            if limit > 0 && addrs.len() + fruit.addrs.len() <= limit {
                addrs.extend(fruit.addrs);
            }
        }
        Ok(MultiFastAggFruit {
            slots: merged_slots,
            total_matches: total,
            addrs,
        })
    }
}

impl MultiFastAggSegmentCollector {
    #[inline]
    fn flush_doc_buf(&mut self) {
        let len = self.doc_buf_len;
        if len == 0 {
            return;
        }
        self.doc_buf_len = 0;
        let buf = self.doc_buf;
        self.collect_slice(&buf[..len]);
    }

    #[inline]
    fn collect_slice(&mut self, docs: &[DocId]) {
        if docs.is_empty() {
            return;
        }
        self.total_matches += docs.len() as u64;
        if let Some(limit) = self.capture_addrs_limit {
            let rem = limit.saturating_sub(self.addrs.len());
            if rem > 0 {
                for &doc in docs.iter().take(rem) {
                    self.addrs.push(DocAddress::new(self.seg_ord, doc));
                }
            }
        }
        for slot in &mut self.slots {
            slot.collect_block(docs);
        }
    }
}

impl SegmentCollector for MultiFastAggSegmentCollector {
    type Fruit = tantivy::Result<MultiFastAggFruit>;

    #[inline]
    fn collect(&mut self, doc: DocId, _score: Score) {
        self.doc_buf[self.doc_buf_len] = doc;
        self.doc_buf_len += 1;
        if self.doc_buf_len == DOC_BUF_LEN {
            self.flush_doc_buf();
        }
    }

    #[inline]
    fn collect_block(&mut self, docs: &[DocId]) {
        if self.doc_buf_len > 0 {
            self.flush_doc_buf();
        }
        self.collect_slice(docs);
    }

    fn harvest(mut self) -> Self::Fruit {
        self.flush_doc_buf();
        let mut merged = Vec::with_capacity(self.slots.len());
        for slot in self.slots {
            merged.push(slot.harvest()?);
        }
        Ok(MultiFastAggFruit {
            slots: merged,
            total_matches: self.total_matches,
            addrs: self.addrs,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{HllSketch, OrdSet, StrCardState, U64CardState, EXACT_CARDINALITY_LIMIT};
    use serde_json::json;
    use std::sync::Arc;
    use tantivy::merge_policy::NoMergePolicy;
    use tantivy::query::AllQuery;
    use tantivy::Index;

    use crate::engine::agg::{execute_aggregations_with_count, AggContext};
    use crate::engine::fast_field_cache::FastFieldCache;
    use crate::engine::schema::CompiledSchema;

    #[test]
    fn multi_segment_batch_combines_fast_terms_cardinality_and_stored_aggs() {
        let mapping = json!({"properties": {
            "form": {"type": "keyword", "doc_values": false},
            "doc_id": {"type": "keyword", "doc_values": false},
            "cik": {"type": "long"},
            "fid": {"type": "long", "doc_values": false},
        }});
        let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();
        writer.set_merge_policy(Box::new(NoMergePolicy));

        for seg in 0..3i64 {
            for i in 0..40i64 {
                let doc_id = format!("doc-{}", i % 15);
                let form = if i % 3 == 0 { "10-K" } else { "10-Q" };
                let cik = 100 + (i % 5);
                let fid = 1000 + (i % 10) + seg * 5;
                let source = json!({"form": form, "doc_id": doc_id, "cik": cik, "fid": fid});
                writer
                    .add_document(
                        schema
                            .build_document(&format!("s{seg}-d{i}"), &source)
                            .unwrap(),
                    )
                    .unwrap();
            }
            writer.commit().unwrap();
        }

        let searcher = index.reader().unwrap().searcher();
        assert_eq!(searcher.segment_readers().len(), 3);
        let cache = Arc::new(FastFieldCache::new());
        let aggs: serde_json::Map<String, serde_json::Value> = serde_json::from_value(json!({
            "forms": {"terms": {"field": "form", "size": 10}},
            "ciks": {"terms": {"field": "cik", "size": 10}},
            "unique_docs": {"cardinality": {"field": "doc_id"}},
            "unique_ciks": {"cardinality": {"field": "cik"}},
            "unique_fids": {"cardinality": {"field": "fid"}},
        }))
        .unwrap();

        let ctx = AggContext {
            query: &AllQuery,
            searcher: &searcher,
            schema: &schema,
            index: &index,
            index_name: "test",
            compiled: None,
            force_scoring: false,
            fast_field_cache: Some(&cache),
            executor: None,
        };
        let res = execute_aggregations_with_count(&aggs, &[ctx], true).unwrap();
        assert_eq!(res.total, 120);
        assert_eq!(res.values["unique_docs"]["value"], 15);
        assert_eq!(res.values["unique_ciks"]["value"], 5);
        assert_eq!(res.values["unique_fids"]["value"], 20);
        let form_buckets = res.values["forms"]["buckets"].as_array().unwrap();
        assert_eq!(form_buckets.len(), 2);
        assert_eq!(form_buckets[0]["key"], "10-Q");
        assert_eq!(form_buckets[0]["doc_count"], 78);
        assert_eq!(form_buckets[1]["key"], "10-K");
        assert_eq!(form_buckets[1]["doc_count"], 42);
        assert_eq!(cache.miss_count(), 9);
    }

    #[test]
    fn cardinality_stays_exact_up_to_limit_and_promotes_to_accurate_hll_above() {
        // 1. OrdSet sparse -> dense bitset promotion preserves exact sorted ordinals.
        let mut ords = OrdSet::default();
        for i in (0..40_000u64).step_by(2) {
            ords.insert(i, 50_000);
            ords.insert(i, 50_000); // duplicate
        }
        assert!(matches!(ords, OrdSet::Dense { .. }));
        assert_eq!(ords.len(), 20_000);
        let mut collected = Vec::new();
        ords.for_each_sorted_chunk(4_096, |chunk| {
            collected.extend_from_slice(chunk);
            Ok(())
        })
        .unwrap();
        let expected: Vec<u64> = (0..40_000u64).step_by(2).collect();
        assert_eq!(collected, expected);

        // 2. U64CardState stays Exact up to EXACT_CARDINALITY_LIMIT, promotes above
        //    without dropping trailing elements from the merged right-hand set.
        let mut left = U64CardState::default();
        let mut right = U64CardState::default();
        for i in 0..35_000u64 {
            left.insert(i);
        }
        for i in 30_000..65_000u64 {
            right.insert(i);
        }
        assert!(matches!(left, U64CardState::Exact(_)));
        assert!(matches!(right, U64CardState::Exact(_)));
        left.merge(right);
        assert!(matches!(left, U64CardState::Hll(_)));
        let est = left.count() as f64;
        assert!(
            ((est - 65_000.0).abs() / 65_000.0) < 0.03,
            "HLL estimate {est} outside 3% of 65,000"
        );

        // 3. StrCardState merging overlapping sets below limit remains Exact;
        //    exceeding limit promotes to HLL within 3% accuracy.
        let mut s_a = StrCardState::Exact(
            (0..25_000u32)
                .map(|i| format!("k-{i}").into_bytes().into_boxed_slice())
                .collect(),
        );
        let s_b = StrCardState::Exact(
            (15_000..40_000u32)
                .map(|i| format!("k-{i}").into_bytes().into_boxed_slice())
                .collect(),
        );
        s_a.merge(s_b);
        assert!(matches!(s_a, StrCardState::Exact(_)));
        assert_eq!(s_a.count(), EXACT_CARDINALITY_LIMIT as u64);

        let s_c = StrCardState::Exact(
            (35_000..70_000u32)
                .map(|i| format!("k-{i}").into_bytes().into_boxed_slice())
                .collect(),
        );
        s_a.merge(s_c);
        assert!(matches!(s_a, StrCardState::Hll(_)));
        let est_str = s_a.count() as f64;
        assert!(
            ((est_str - 70_000.0).abs() / 70_000.0) < 0.03,
            "Str HLL estimate {est_str} outside 3% of 70,000"
        );

        // 4. Direct HLL accuracy at 200,000 items.
        let mut hll = HllSketch::new();
        for i in 0..200_000u64 {
            hll.insert_bytes(format!("doc-{i:08}").as_bytes());
        }
        let est_200k = hll.estimate() as f64;
        assert!(
            ((est_200k - 200_000.0).abs() / 200_000.0) < 0.03,
            "200k HLL estimate {est_200k} outside 3%"
        );
    }

    #[test]
    fn empty_index_and_multi_index_order_preserve_terms_and_cardinality() {
        let mapping = json!({"properties": {
            "form": {"type": "keyword", "doc_values": false},
            "doc_id": {"type": "keyword", "doc_values": false},
            "cik": {"type": "long"},
        }});
        let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();

        let empty_index = Index::create_in_ram(schema.tantivy_schema.clone());
        let empty_searcher = empty_index.reader().unwrap().searcher();
        assert!(empty_searcher.segment_readers().is_empty());

        let populated_index = Index::create_in_ram(schema.tantivy_schema.clone());
        let mut writer = populated_index
            .writer_with_num_threads(1, 20_000_000)
            .unwrap();
        for i in 0..10i64 {
            let source = json!({
                "form": if i % 2 == 0 { "10-K" } else { "10-Q" },
                "doc_id": format!("doc-{}", i % 4),
                "cik": 100 + (i % 3),
            });
            writer
                .add_document(schema.build_document(&format!("d{i}"), &source).unwrap())
                .unwrap();
        }
        writer.commit().unwrap();
        let populated_searcher = populated_index.reader().unwrap().searcher();
        assert!(!populated_searcher.segment_readers().is_empty());

        let aggs: serde_json::Map<String, serde_json::Value> = serde_json::from_value(json!({
            "forms": {"terms": {"field": "form", "size": 10}},
            "ciks": {"terms": {"field": "cik", "size": 10}},
            "unique_docs": {"cardinality": {"field": "doc_id"}},
            "unique_ciks": {"cardinality": {"field": "cik"}},
        }))
        .unwrap();

        let empty_ctx = || AggContext {
            query: &AllQuery,
            searcher: &empty_searcher,
            schema: &schema,
            index: &empty_index,
            index_name: "empty",
            compiled: None,
            force_scoring: false,
            fast_field_cache: None,
            executor: None,
        };
        let populated_ctx = || AggContext {
            query: &AllQuery,
            searcher: &populated_searcher,
            schema: &schema,
            index: &populated_index,
            index_name: "populated",
            compiled: None,
            force_scoring: false,
            fast_field_cache: None,
            executor: None,
        };

        // 1. Single empty index returns zero counts and empty buckets.
        let empty_only = execute_aggregations_with_count(&aggs, &[empty_ctx()], true).unwrap();
        assert_eq!(empty_only.total, 0);
        assert_eq!(
            serde_json::Value::Object(empty_only.values.clone()),
            json!({
                "forms": {
                    "doc_count_error_upper_bound": 0,
                    "sum_other_doc_count": 0,
                    "buckets": []
                },
                "ciks": {
                    "doc_count_error_upper_bound": 0,
                    "sum_other_doc_count": 0,
                    "buckets": []
                },
                "unique_docs": {"value": 0},
                "unique_ciks": {"value": 0},
            })
        );

        // 2. Multiple empty indexes also return the same zeroed structure.
        let two_empty =
            execute_aggregations_with_count(&aggs, &[empty_ctx(), empty_ctx()], true).unwrap();
        assert_eq!(two_empty.total, 0);
        assert_eq!(two_empty.values, empty_only.values);

        // 3. Multi-index aggregation is identical whether empty index is first, last, or omitted.
        let pop_only = execute_aggregations_with_count(&aggs, &[populated_ctx()], true).unwrap();
        let empty_first =
            execute_aggregations_with_count(&aggs, &[empty_ctx(), populated_ctx()], true).unwrap();
        let empty_last =
            execute_aggregations_with_count(&aggs, &[populated_ctx(), empty_ctx()], true).unwrap();

        assert_eq!(pop_only.total, 10);
        assert_eq!(empty_first.total, 10);
        assert_eq!(empty_last.total, 10);
        assert_eq!(empty_first.values, pop_only.values);
        assert_eq!(empty_last.values, pop_only.values);
        assert_eq!(empty_first.values["unique_docs"]["value"], 4);
        assert_eq!(empty_first.values["unique_ciks"]["value"], 3);
        assert_eq!(
            empty_first.values["forms"]["buckets"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            empty_first.values["ciks"]["buckets"]
                .as_array()
                .unwrap()
                .len(),
            3
        );
    }
}

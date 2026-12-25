//! Track distinct values within a segment and merge counts across segments.

use std::collections::{hash_map::DefaultHasher, HashSet};
use std::hash::{Hash, Hasher};

use tantivy::columnar::StrColumn;

/// Exact-set upper bound before promoting cardinality state to a fixed 16 KiB HLL sketch.
/// Matches Elasticsearch's maximum `precision_threshold` (40,000).
pub(super) const EXACT_CARDINALITY_LIMIT: usize = 40_000;

/// Sparse-to-bitset promotion threshold for per-segment string term ordinals.
const ORD_BITSET_PROMOTE_LEN: usize = 16_384;

/// Maximum dictionary term ordinal for compact bitset representation (16M bits = 2 MiB).
const ORD_BITSET_MAX_ORD: u64 = 16_000_000;

/// HyperLogLog precision `p = 14` (`2^14 = 16,384` registers = 16 KiB fixed, ~0.81% SE).
const HLL_P: u32 = 14;
const HLL_M: usize = 1 << HLL_P;

#[derive(Clone)]
pub(super) struct HllSketch {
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
pub(super) enum OrdSet {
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
    pub(super) fn insert(&mut self, ord: u64, max_ord: u64) {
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

pub(super) enum U64CardState {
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
    pub(super) fn insert(&mut self, val: u64) {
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

    pub(super) fn count(&self) -> u64 {
        match self {
            Self::Exact(set) => set.len() as u64,
            Self::Hll(hll) => hll.estimate(),
        }
    }

    pub(super) fn merge(&mut self, other: Self) {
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

pub(super) enum StrCardState {
    Empty,
    /// Fast path when only a single segment matched: exact count without FST decoding.
    ExactSingleSegment(u64),
    Exact(HashSet<Box<[u8]>>),
    Hll(HllSketch),
}

impl StrCardState {
    // Ordinals are local to a segment. Decode the terms only when multiple
    // dictionaries will contribute to the final distinct count.
    pub(super) fn from_ordinals(
        col: Option<StrColumn>,
        seen: OrdSet,
        decode: bool,
    ) -> tantivy::Result<Self> {
        let Some(col) = col else {
            return Ok(Self::Empty);
        };
        if seen.is_empty() {
            return Ok(Self::Empty);
        }
        if !decode {
            return Ok(Self::ExactSingleSegment(seen.len() as u64));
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
            Ok(Self::Exact(decoded))
        } else {
            let mut hll = HllSketch::new();
            seen.for_each_sorted_chunk(8_192, |ords| {
                col.dictionary().sorted_ords_to_term_cb(ords, |bytes| {
                    hll.insert_bytes(bytes);
                })?;
                Ok(())
            })?;
            Ok(Self::Hll(hll))
        }
    }

    pub(super) fn count(&self) -> u64 {
        match self {
            Self::Empty => 0,
            Self::ExactSingleSegment(n) => *n,
            Self::Exact(set) => set.len() as u64,
            Self::Hll(hll) => hll.estimate(),
        }
    }

    pub(super) fn merge(&mut self, other: Self) {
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

#[cfg(test)]
mod tests {
    use super::*;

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
}

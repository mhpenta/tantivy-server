//! Per-segment accumulation and dictionary decoding for a shared collector pass.
use super::cardinality::{OrdSet, StrCardState, U64CardState};
use super::{CollectorSpec, MergedSlot};
use crate::agg::terms::{TermCounts, TermValues};
use crate::fast_field_cache::{FastFieldCache, LazyColumn};
use std::collections::HashMap;
use std::sync::Arc;
use tantivy::columnar::{Cardinality, Column, MonotonicallyMappableToU64, StrColumn};
use tantivy::{DateTime, DocId, SegmentReader};

pub(super) enum SegmentSlot {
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
    pub(super) fn new(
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
    pub(super) fn collect_block(&mut self, docs: &[DocId]) {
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

    pub(super) fn harvest(self) -> tantivy::Result<MergedSlot> {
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
                let state = StrCardState::from_ordinals(col.finish()?, seen, decode)?;
                Ok(MergedSlot::CardStr(state))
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

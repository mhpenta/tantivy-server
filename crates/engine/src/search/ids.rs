//! Decode sorted _id ordinals together. Seeking to each individual ordinal
//! repeatedly decodes the same prefix-compressed dictionary block.

use super::{HitContext, SourceFilter};
use crate::error::{AppError, Result};
use crate::fast_field_cache::decode_ordinal;
use crate::schema::FIELD_ID;
use tantivy::columnar::StrColumn;
use tantivy::{DocAddress, SegmentOrdinal, TantivyDocument};

impl HitContext<'_> {
    fn id_column(&self, segment: SegmentOrdinal) -> Result<Option<StrColumn>> {
        let reader = self.searcher.segment_reader(segment);
        Ok(match self.fast_field_cache {
            Some(cache) => cache.get_str(reader, FIELD_ID)?,
            None => reader.fast_fields().str(FIELD_ID)?,
        })
    }

    pub(super) fn stored_id(&self, doc: &TantivyDocument) -> Result<String> {
        use tantivy::schema::Value;
        doc.get_first(self.schema.id_field)
            .and_then(|v| v.as_str())
            .map(str::to_owned)
            .ok_or_else(|| AppError::Internal(format!("missing stored id in {}", self.index_name)))
    }

    pub(super) fn document_id(&self, addr: DocAddress) -> Result<String> {
        if let Some(ids) = self.id_column(addr.segment_ord)? {
            if let Some(ord) = ids.ords().first(addr.doc_id) {
                return Ok(decode_ordinal(&ids, ord)?);
            }
        }
        self.stored_id(&self.searcher.doc(addr)?)
    }

    pub(super) fn id_only(&self) -> bool {
        self.highlight.is_none() && matches!(self.source_filter, SourceFilter::None)
    }

    pub(super) fn document_ids(
        &self,
        docs: impl Iterator<Item = DocAddress>,
    ) -> Result<Vec<String>> {
        read_ids(|_| *self, docs.map(|addr| (0, addr)))
    }
}

/// All shards in a page share the same projection. Skip the batch entirely
/// when hydration already needs the stored document.
pub(crate) fn page_ids<'a>(
    reader: impl Fn(usize) -> HitContext<'a>,
    docs: impl Iterator<Item = (usize, DocAddress)>,
) -> Result<std::vec::IntoIter<String>> {
    let mut docs = docs.peekable();
    if docs
        .peek()
        .is_some_and(|&(shard, _)| reader(shard).id_only())
    {
        Ok(read_ids(reader, docs)?.into_iter())
    } else {
        Ok(Vec::new().into_iter())
    }
}

fn read_ids<'a>(
    reader: impl Fn(usize) -> HitContext<'a>,
    docs: impl Iterator<Item = (usize, DocAddress)>,
) -> Result<Vec<String>> {
    let mut slots: Vec<_> = docs
        .enumerate()
        .map(|(slot, (shard, addr))| (shard, addr, slot))
        .collect();
    slots.sort_unstable_by_key(|&(shard, addr, _)| (shard, addr.segment_ord));
    let mut ids = vec![String::new(); slots.len()];
    let mut positions = Vec::new();
    for group in slots.chunk_by(|a, b| a.0 == b.0 && a.1.segment_ord == b.1.segment_ord) {
        let (shard, first, _) = group[0];
        let ctx = reader(shard);
        ctx.deadline.check()?;
        let column = ctx.id_column(first.segment_ord)?;
        positions.clear();
        for &(_, addr, slot) in group {
            if let Some(ord) = column
                .as_ref()
                .and_then(|col| col.ords().first(addr.doc_id))
            {
                positions.push((ord, slot));
            } else {
                ctx.deadline.check()?;
                ids[slot] = ctx.stored_id(&ctx.searcher.doc(addr)?)?;
            }
        }
        if let Some(column) = column {
            decode_ids(&column, &mut positions, |slot, id| ids[slot] = id)?;
        }
    }
    Ok(ids)
}

/// Restore input order through the slot numbers after a single dictionary
/// traversal. The same path handles ID-only hits and explicit sort ties.
pub(super) fn decode_ids(
    column: &StrColumn,
    positions: &mut [(u64, usize)],
    mut store: impl FnMut(usize, String),
) -> std::io::Result<()> {
    positions.sort_unstable();
    let ordinals: Vec<_> = positions.iter().map(|&(ord, _)| ord).collect();
    let mut index = 0;
    let mut valid = true;
    let complete = column
        .dictionary()
        .sorted_ords_to_term_cb(&ordinals, |bytes| {
            match std::str::from_utf8(bytes) {
                Ok(id) => store(positions[index].1, id.to_owned()),
                Err(_) => valid = false,
            }
            index += 1;
        })?;
    if !valid || !complete {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid _id dictionary",
        ));
    }
    Ok(())
}

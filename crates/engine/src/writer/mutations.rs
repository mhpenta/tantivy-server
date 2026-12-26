//! Document preconditions and read-modify-write operations are serialized here.
//! Searchers expose only committed data. The overlay supplies newer writes and
//! tombstones until the reader has successfully reloaded.
use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::Arc;

use bytes::Bytes;
use serde_json::{Map, Value};
use tantivy::collector::Count;
use tantivy::query::{EnableScoring, Query, TermSetQuery};
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{
    DocSet, IndexWriter, InvertedIndexReader, Searcher, SegmentReader, TantivyDocument, Term,
    TERMINATED,
};

use super::{BulkItem, Operation, WriteOutcome as Outcome};
use super::{RefreshPolicy, Worker, WriterHandle};
use crate::error::{AppError, Result};
use crate::fast_field_cache::decode_ordinal;
use crate::query::CompiledQuery;
use crate::schema::{CompiledSchema, FIELD_ID};

/// An owned document mutation for a single write or a batch.
#[derive(Debug, Clone)]
pub enum BulkAction {
    /// Insert a document or replace its entire source.
    Index {
        /// Document ID.
        id: String,
        /// Complete source document.
        source: Value,
    },
    /// Insert only when the ID is absent.
    Create {
        /// New document ID.
        id: String,
        /// Complete source document.
        source: Value,
    },
    /// Remove a document if present.
    Delete {
        /// Document ID to remove.
        id: String,
    },
    /// Apply a partial document to an existing source.
    Update {
        /// Document ID to update.
        id: String,
        /// Fields to merge into the source.
        doc: Value,
        /// Insert the partial document when the ID is absent.
        upsert: bool,
    },
}

/// A bulk mutation whose `TantivyDocument` and serialized `_source` have already
/// been constructed off the single writer thread.
pub(crate) enum PreparedAction {
    Index {
        id: String,
        auto_id: bool,
        built: Result<(TantivyDocument, Bytes)>,
    },
    Create {
        id: String,
        auto_id: bool,
        built: Result<(TantivyDocument, Bytes)>,
    },
    Delete {
        id: String,
    },
    Update {
        id: String,
        doc: Value,
        upsert: bool,
    },
}

impl PreparedAction {
    pub(crate) fn from_bulk(action: BulkAction, schema: &CompiledSchema) -> Self {
        match action {
            BulkAction::Index { id, source } => {
                let built = schema.build_document_with_source(&id, &source);
                Self::Index {
                    id,
                    auto_id: false,
                    built,
                }
            }
            BulkAction::Create { id, source } => {
                let built = schema.build_document_with_source(&id, &source);
                Self::Create {
                    id,
                    auto_id: false,
                    built,
                }
            }
            BulkAction::Delete { id } => Self::Delete { id },
            BulkAction::Update { id, doc, upsert } => Self::Update { id, doc, upsert },
        }
    }

    #[cfg(feature = "server-support")]
    pub(crate) fn identity(&self) -> (Operation, &str) {
        match self {
            Self::Index { id, .. } => (Operation::Index, id),
            Self::Create { id, .. } => (Operation::Create, id),
            Self::Delete { id } => (Operation::Delete, id),
            Self::Update { id, .. } => (Operation::Update, id),
        }
    }

    #[cfg(feature = "server-support")]
    pub(crate) fn into_identity(self) -> (Operation, String) {
        match self {
            Self::Index { id, .. } => (Operation::Index, id),
            Self::Create { id, .. } => (Operation::Create, id),
            Self::Delete { id } => (Operation::Delete, id),
            Self::Update { id, .. } => (Operation::Update, id),
        }
    }
}

/// Per-segment `_id` inverted-index reader with lexicographic `[min_id, max_id]`
/// bounds hoisted once per bulk batch to skip non-overlapping historical segments.
struct SegmentIdEntry<'a> {
    segment: &'a SegmentReader,
    inv: Arc<InvertedIndexReader>,
    min_id: Vec<u8>,
    max_id: Vec<u8>,
}

struct SegmentIdLookup<'a> {
    segments: Vec<SegmentIdEntry<'a>>,
}

impl<'a> SegmentIdLookup<'a> {
    fn new(searcher: &'a Searcher, id_field: Field) -> Result<Self> {
        if searcher.num_docs() == 0 {
            return Ok(Self {
                segments: Vec::new(),
            });
        }
        let readers = searcher.segment_readers();
        let mut segments = Vec::with_capacity(readers.len());
        for segment in readers {
            if segment.num_docs() == 0 {
                continue;
            }
            let inv = segment.inverted_index(id_field)?;
            let terms = inv.terms();
            let num_terms = terms.num_terms();
            if num_terms == 0 {
                continue;
            }
            let mut min_id = Vec::new();
            let mut max_id = Vec::new();
            terms.ord_to_term(0, &mut min_id)?;
            terms.ord_to_term((num_terms - 1) as u64, &mut max_id)?;
            segments.push(SegmentIdEntry {
                segment,
                inv,
                min_id,
                max_id,
            });
        }
        Ok(Self { segments })
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }

    fn contains(&self, id: &str, term: &Term) -> Result<bool> {
        let key = id.as_bytes();
        for entry in &self.segments {
            if key < entry.min_id.as_slice() || key > entry.max_id.as_slice() {
                continue;
            }
            if entry.inv.get_term_info(term)?.is_none() {
                continue;
            }
            if !entry.segment.has_deletes() {
                return Ok(true);
            }
            if let Some(mut docs) = entry.inv.read_postings(term, IndexRecordOption::Basic)? {
                while docs.doc() != TERMINATED {
                    if !entry.segment.is_deleted(docs.doc()) {
                        return Ok(true);
                    }
                    docs.advance();
                }
            }
        }
        Ok(false)
    }
}

// Partial updates merge objects recursively. Arrays and scalars (including
// explicit nulls) replace the previous value in full.
fn merge_update(base: &mut Map<String, Value>, changes: Map<String, Value>) {
    for (key, value) in changes {
        match (base.entry(key).or_insert(Value::Null), value) {
            (Value::Object(object), Value::Object(patch)) => merge_update(object, patch),
            (slot, replacement) => *slot = replacement,
        }
    }
}

#[derive(Default)]
pub(super) struct PendingDocuments {
    sources: HashMap<String, Option<Bytes>>,
    // Arbitrary query deletes cannot be represented by ID tombstones.
    query_delete: bool,
}

impl PendingDocuments {
    pub(super) fn clear(&mut self) {
        self.sources.clear();
        self.query_delete = false;
    }

    fn exists(&self, lookup: &SegmentIdLookup<'_>, id: &str, term: &Term) -> Result<bool> {
        if let Some(value) = self.sources.get(id) {
            return Ok(value.is_some());
        }
        if lookup.is_empty() {
            return Ok(false);
        }
        lookup.contains(id, term)
    }

    fn source(
        &self,
        searcher: &Searcher,
        schema: &CompiledSchema,
        id: &str,
    ) -> Result<Option<Value>> {
        match self.sources.get(id) {
            Some(Some(raw)) => serde_json::from_slice(raw)
                .map(Some)
                .map_err(AppError::StoredJson),
            Some(None) => Ok(None),
            None => schema.read_document(searcher, id),
        }
    }

    fn apply_prepared(
        &mut self,
        writer: &IndexWriter,
        searcher: &Searcher,
        lookup: &SegmentIdLookup<'_>,
        schema: &CompiledSchema,
        index: &str,
        action: PreparedAction,
    ) -> Result<MutationResult> {
        match action {
            PreparedAction::Index { id, auto_id, built } => {
                if auto_id {
                    return self.upsert_prepared(writer, Operation::Index, id, None, built);
                }
                let term = Term::from_field_text(schema.id_field, &id);
                let replacement = self.exists(lookup, &id, &term)?.then_some(term);
                self.upsert_prepared(writer, Operation::Index, id, replacement, built)
            }
            PreparedAction::Create { id, auto_id, built } => {
                if !auto_id {
                    let term = Term::from_field_text(schema.id_field, &id);
                    if self.exists(lookup, &id, &term)? {
                        let error = AppError::DocumentExists(index.to_owned(), id.clone());
                        return Ok(MutationResult::rejected(Operation::Create, id, error));
                    }
                }
                self.upsert_prepared(writer, Operation::Create, id, None, built)
            }
            PreparedAction::Delete { id } => {
                let term = Term::from_field_text(schema.id_field, &id);
                let outcome = if self.exists(lookup, &id, &term)? {
                    writer.delete_term(term);
                    self.sources.insert(id.clone(), None);
                    Outcome::Deleted
                } else {
                    Outcome::Missing
                };
                Ok(MutationResult {
                    kind: Operation::Delete,
                    id,
                    outcome: Ok(outcome),
                })
            }
            PreparedAction::Update { id, doc, upsert } => {
                let Some(mut source) = self.source(searcher, schema, &id)? else {
                    if !upsert {
                        let error = AppError::DocumentNotFound(index.to_owned(), id.clone());
                        return Ok(MutationResult::rejected(Operation::Update, id, error));
                    }
                    let built = schema.build_document_with_source(&id, &doc);
                    return self.upsert_prepared(writer, Operation::Update, id, None, built);
                };
                let (Some(base), Value::Object(changes)) = (source.as_object_mut(), doc) else {
                    return Ok(MutationResult::rejected(
                        Operation::Update,
                        id,
                        AppError::Invalid("update doc must be an object".into()),
                    ));
                };
                merge_update(base, changes);
                let built = schema.build_document_with_source(&id, &source);
                let term = Term::from_field_text(schema.id_field, &id);
                self.upsert_prepared(writer, Operation::Update, id, Some(term), built)
            }
        }
    }

    fn upsert_prepared(
        &mut self,
        writer: &IndexWriter,
        kind: Operation,
        id: String,
        replacement: Option<Term>,
        built: Result<(TantivyDocument, Bytes)>,
    ) -> Result<MutationResult> {
        let (doc, raw) = match built {
            Ok(pair) => pair,
            Err(err) => return Ok(MutationResult::rejected(kind, id, err)),
        };
        let outcome = if let Some(term) = replacement {
            writer.delete_term(term);
            Outcome::Updated
        } else {
            Outcome::Created
        };
        writer.add_document(doc)?;
        self.sources.insert(id.clone(), Some(raw));
        Ok(MutationResult {
            kind,
            id,
            outcome: Ok(outcome),
        })
    }
}

pub(crate) struct MutationResult {
    pub(crate) kind: Operation,
    pub(crate) id: String,
    pub(crate) outcome: Result<Outcome>,
}

impl MutationResult {
    fn rejected(kind: Operation, id: String, err: AppError) -> Self {
        Self {
            kind,
            id,
            outcome: Err(err),
        }
    }

    fn bulk(self, index: Arc<str>) -> BulkItem {
        BulkItem {
            action: self.kind,
            index,
            id: self.id,
            outcome: self.outcome.map_err(Arc::new),
        }
    }
}

impl Worker {
    fn mutation_view(&mut self) -> Result<Searcher> {
        // Resolve arbitrary predicate deletes before reading individual IDs.
        if self.pending.query_delete {
            self.commit()?;
        }
        Ok(self.reader.searcher())
    }

    fn mutate_prepared(
        &mut self,
        searcher: &Searcher,
        lookup: &SegmentIdLookup<'_>,
        schema: &CompiledSchema,
        index: &str,
        action: PreparedAction,
    ) -> Result<MutationResult> {
        let item =
            self.pending
                .apply_prepared(&self.writer, searcher, lookup, schema, index, action)?;
        self.dirty |= matches!(
            item.outcome,
            Ok(Outcome::Created | Outcome::Updated | Outcome::Deleted)
        );
        Ok(item)
    }
}

impl WriterHandle {
    pub(crate) async fn mutate(
        &self,
        index: String,
        schema: Arc<CompiledSchema>,
        action: BulkAction,
        refresh: RefreshPolicy,
    ) -> Result<MutationResult> {
        let prepared = PreparedAction::from_bulk(action, &schema);
        self.submit(refresh, move |worker| {
            let searcher = worker.mutation_view()?;
            let lookup = SegmentIdLookup::new(&searcher, schema.id_field)?;
            worker.mutate_prepared(&searcher, &lookup, &schema, &index, prepared)
        })
        .await
    }

    pub(crate) async fn bulk(
        &self,
        index: String,
        schema: Arc<CompiledSchema>,
        actions: Vec<BulkAction>,
        refresh: RefreshPolicy,
    ) -> Result<Vec<BulkItem>> {
        let prepare_schema = Arc::clone(&schema);
        let prepared = crate::blocking(move || {
            Ok(actions
                .into_iter()
                .map(|action| PreparedAction::from_bulk(action, &prepare_schema))
                .collect())
        })
        .await?;
        self.bulk_prepared(index, schema, prepared, refresh).await
    }

    pub(crate) async fn bulk_prepared(
        &self,
        index: String,
        schema: Arc<CompiledSchema>,
        actions: Vec<PreparedAction>,
        refresh: RefreshPolicy,
    ) -> Result<Vec<BulkItem>> {
        self.submit(refresh, move |worker| {
            let searcher = worker.mutation_view()?;
            let lookup = SegmentIdLookup::new(&searcher, schema.id_field)?;
            worker.pending.sources.reserve(actions.len());
            let index: Arc<str> = index.into();
            let mut out = Vec::with_capacity(actions.len());
            for action in actions {
                let item = worker.mutate_prepared(&searcher, &lookup, &schema, &index, action)?;
                out.push(item.bulk(Arc::clone(&index)));
            }
            Ok(out)
        })
        .await
    }

    pub(crate) async fn delete_query(
        &self,
        compiled: CompiledQuery,
        scoring: bool,
        max_docs: Option<NonZeroU64>,
        refresh: RefreshPolicy,
    ) -> Result<u64> {
        self.submit(refresh, move |worker| {
            if worker.dirty {
                worker.commit()?;
            }
            let searcher = worker.reader.searcher();
            // Direct deletes have only a schema. Resolve reader-dependent,
            // scored and capped selections while this writer owns the queue.
            let (target, count) = if compiled.requires_searcher || scoring || max_docs.is_some() {
                compiled.execute(|query| select_delete_ids(&searcher, query, scoring, max_docs))?
            } else {
                let count = compiled.execute(|query| Ok(searcher.search(query, &Count)?))?;
                (compiled.query, count)
            };
            if count > 0 {
                worker.writer.delete_query(target)?;
                worker.pending.query_delete = true;
                worker.dirty = true;
            }
            Ok(count as u64)
        })
        .await
    }
}

// Segment-local addresses can change during a merge. Read only the stable
// _id fast field, and finish all fallible work before queuing a single delete.
fn select_delete_ids(
    searcher: &Searcher,
    query: &dyn Query,
    scoring: bool,
    max_docs: Option<NonZeroU64>,
) -> Result<(Box<dyn Query>, usize)> {
    let weight = query.weight(if scoring {
        EnableScoring::enabled_from_searcher(searcher)
    } else {
        EnableScoring::disabled_from_searcher(searcher)
    })?;
    let field = searcher.schema().get_field(FIELD_ID)?;
    let mut terms = Vec::new();
    'segments: for segment in searcher.segment_readers() {
        let mut scorer = weight.scorer(segment, 1.0)?;
        let mut doc = scorer.doc();
        if doc == TERMINATED {
            continue;
        }
        let ids = segment.fast_fields().str(FIELD_ID)?.ok_or_else(|| {
            AppError::Internal("missing _id column during delete_by_query".into())
        })?;
        while doc != TERMINATED {
            if !segment.is_deleted(doc) {
                let ord = ids.term_ords(doc).next().ok_or_else(|| {
                    AppError::Internal("missing _id during delete_by_query".into())
                })?;
                terms.push(Term::from_field_text(field, &decode_ordinal(&ids, ord)?));
                if max_docs.is_some_and(|limit| terms.len() as u64 >= limit.get()) {
                    break 'segments;
                }
            }
            doc = scorer.advance();
        }
    }
    let count = terms.len();
    let target = TermSetQuery::new(terms);
    // Refuse to broaden the selection on an index with duplicate live IDs.
    if count > 0 && searcher.search(&target, &Count)? != count {
        return Err(AppError::Internal(
            "inconsistent _id index during delete_by_query".into(),
        ));
    }
    Ok((Box::new(target), count))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tantivy::query::AllQuery;
    use tantivy::schema::{Schema, FAST, STORED, STRING};
    use tantivy::Index;

    #[test]
    fn capped_selection_rejects_ids_that_would_delete_extra_documents() -> Result<()> {
        // Bypass normal upserts to simulate a legacy index with duplicate live IDs.
        let mut schema = Schema::builder();
        let id = schema.add_text_field(FIELD_ID, STRING | FAST | STORED);
        let index = Index::create_in_ram(schema.build());
        let mut writer = index.writer_with_num_threads(1, 16_000_000)?;
        for _ in 0..2 {
            writer.add_document(tantivy::doc!(id => "same"))?;
        }
        writer.commit()?;
        let searcher = index.reader()?.searcher();
        let result = select_delete_ids(&searcher, &AllQuery, false, NonZeroU64::new(1));
        assert!(matches!(result, Err(AppError::Internal(msg)) if msg.contains("_id")));
        Ok(())
    }
}

//! Document preconditions and read-modify-write operations are serialized here.
//! Searchers expose only committed data. The overlay supplies newer writes and
//! tombstones until the reader has successfully reloaded.
use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::Arc;

use serde_json::{Map, Value};
use tantivy::collector::Count;
use tantivy::query::{EnableScoring, Query, TermSetQuery};
use tantivy::schema::IndexRecordOption;
use tantivy::{DocSet, IndexWriter, Searcher, Term, TERMINATED};

use super::{RefreshPolicy, Worker, WriterHandle};
use crate::engine::fast_field_cache::decode_ordinal;
use crate::engine::index::{BulkAction, ManagedIndex};
use crate::engine::query::CompiledQuery;
use crate::engine::schema::{CompiledSchema, FIELD_ID};
use crate::engine::{BulkItem, Operation, WriteOutcome as Outcome};
use crate::error::{AppError, Result};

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
    sources: HashMap<String, Option<String>>,
    // Arbitrary query deletes cannot be represented by ID tombstones.
    query_delete: bool,
}

impl PendingDocuments {
    pub(super) fn clear(&mut self) {
        self.sources.clear();
        self.query_delete = false;
    }

    fn exists(&self, searcher: &Searcher, id: &str, term: &Term) -> Result<bool> {
        if let Some(value) = self.sources.get(id) {
            return Ok(value.is_some());
        }
        for segment in searcher.segment_readers() {
            let index = segment.inverted_index(term.field())?;
            if let Some(mut docs) = index.read_postings(term, IndexRecordOption::Basic)? {
                while docs.doc() != TERMINATED {
                    if !segment.is_deleted(docs.doc()) {
                        return Ok(true);
                    }
                    docs.advance();
                }
            }
        }
        Ok(false)
    }

    fn source(
        &self,
        searcher: &Searcher,
        schema: &CompiledSchema,
        id: &str,
    ) -> Result<Option<Value>> {
        match self.sources.get(id) {
            Some(Some(raw)) => Ok(Some(serde_json::from_str(raw)?)),
            Some(None) => Ok(None),
            None => ManagedIndex::read_document(searcher, schema, id),
        }
    }

    fn apply(
        &mut self,
        writer: &IndexWriter,
        searcher: &Searcher,
        schema: &CompiledSchema,
        index: &str,
        action: BulkAction,
    ) -> Result<MutationResult> {
        match action {
            BulkAction::Index { id, source } => {
                let term = Term::from_field_text(schema.id_field, &id);
                let existed = self.exists(searcher, &id, &term)?;
                self.upsert(writer, schema, Operation::Index, id, source, existed)
            }
            BulkAction::Create { id, source } => {
                let term = Term::from_field_text(schema.id_field, &id);
                if self.exists(searcher, &id, &term)? {
                    let error = AppError::DocumentExists(index.to_owned(), id.clone());
                    return Ok(MutationResult::rejected(Operation::Create, id, error));
                }
                self.upsert(writer, schema, Operation::Create, id, source, false)
            }
            BulkAction::Delete { id } => {
                let term = Term::from_field_text(schema.id_field, &id);
                let outcome = if self.exists(searcher, &id, &term)? {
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
            BulkAction::Update { id, doc, upsert } => {
                let Some(mut source) = self.source(searcher, schema, &id)? else {
                    if !upsert {
                        let error = AppError::DocumentNotFound(index.to_owned(), id.clone());
                        return Ok(MutationResult::rejected(Operation::Update, id, error));
                    }
                    return self.upsert(writer, schema, Operation::Update, id, doc, false);
                };
                let (Some(base), Value::Object(changes)) = (source.as_object_mut(), doc) else {
                    return Ok(MutationResult::rejected(
                        Operation::Update,
                        id,
                        AppError::Invalid("update doc must be an object".into()),
                    ));
                };
                merge_update(base, changes);
                self.upsert(writer, schema, Operation::Update, id, source, true)
            }
        }
    }

    fn upsert(
        &mut self,
        writer: &IndexWriter,
        schema: &CompiledSchema,
        kind: Operation,
        id: String,
        source: Value,
        existed: bool,
    ) -> Result<MutationResult> {
        let (doc, raw) = match schema.build_document_with_source(&id, &source) {
            Ok(pair) => pair,
            Err(err) => return Ok(MutationResult::rejected(kind, id, err)),
        };
        if existed {
            writer.delete_term(Term::from_field_text(schema.id_field, &id));
        }
        writer.add_document(doc)?;
        self.sources.insert(id.clone(), Some(raw));
        Ok(MutationResult {
            kind,
            id,
            outcome: Ok(if existed {
                Outcome::Updated
            } else {
                Outcome::Created
            }),
        })
    }
}

pub(in crate::engine) struct MutationResult {
    pub(in crate::engine) kind: Operation,
    pub(in crate::engine) id: String,
    pub(in crate::engine) outcome: Result<Outcome>,
}

impl MutationResult {
    fn rejected(kind: Operation, id: String, err: AppError) -> Self {
        Self {
            kind,
            id,
            outcome: Err(err),
        }
    }

    pub(in crate::engine) fn created(self) -> Result<bool> {
        Ok(self.outcome? == Outcome::Created)
    }

    pub(in crate::engine) fn deleted(self) -> Result<bool> {
        Ok(self.outcome? == Outcome::Deleted)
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

    fn mutate(
        &mut self,
        searcher: &Searcher,
        schema: &CompiledSchema,
        index: &str,
        action: BulkAction,
    ) -> Result<MutationResult> {
        let item = self
            .pending
            .apply(&self.writer, searcher, schema, index, action)?;
        self.dirty |= matches!(
            item.outcome,
            Ok(Outcome::Created | Outcome::Updated | Outcome::Deleted)
        );
        Ok(item)
    }
}

impl WriterHandle {
    pub(in crate::engine) async fn mutate(
        &self,
        index: String,
        schema: Arc<CompiledSchema>,
        action: BulkAction,
        refresh: RefreshPolicy,
    ) -> Result<MutationResult> {
        self.submit(refresh, move |worker| {
            let searcher = worker.mutation_view()?;
            worker.mutate(&searcher, &schema, &index, action)
        })
        .await
    }

    pub(in crate::engine) async fn bulk(
        &self,
        index: String,
        schema: Arc<CompiledSchema>,
        actions: Vec<BulkAction>,
        refresh: RefreshPolicy,
    ) -> Result<Vec<BulkItem>> {
        self.submit(refresh, move |worker| {
            let searcher = worker.mutation_view()?;
            let index: Arc<str> = index.into();
            actions
                .into_iter()
                .map(|action| {
                    let item = worker.mutate(&searcher, &schema, &index, action)?;
                    Ok(item.bulk(index.clone()))
                })
                .collect()
        })
        .await
    }

    pub(in crate::engine) async fn delete_query(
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
            // Tantivy disables scoring when applying a delete. Freeze scored
            // and capped selections by ID while this writer owns the queue.
            let (target, count) = if scoring || max_docs.is_some() {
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

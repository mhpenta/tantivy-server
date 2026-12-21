//! Document preconditions and read-modify-write operations are serialized here.
//! Searchers expose only committed data. The overlay supplies newer writes and
//! tombstones until the reader has successfully reloaded.
use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{json, Value};
use tantivy::schema::IndexRecordOption;
use tantivy::{DocSet, IndexWriter, Searcher, Term, TERMINATED};

use super::{RefreshPolicy, Worker, WriterHandle};
use crate::engine::index::{BulkAction, BulkItemResult, ManagedIndex};
use crate::engine::query::CompiledQuery;
use crate::engine::schema::CompiledSchema;
use crate::engine::search::ScoringCollector;
use crate::error::{AppError, Result};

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
                self.upsert(writer, schema, "index", id, source, existed)
            }
            BulkAction::Create { id, source } => {
                let term = Term::from_field_text(schema.id_field, &id);
                if self.exists(searcher, &id, &term)? {
                    let error = AppError::DocumentExists(index.to_owned(), id.clone());
                    return Ok(MutationResult::rejected("create", id, error));
                }
                self.upsert(writer, schema, "create", id, source, false)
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
                    kind: "delete",
                    id,
                    outcome: Ok(outcome),
                })
            }
            BulkAction::Update { id, doc, upsert } => {
                let Some(mut source) = self.source(searcher, schema, &id)? else {
                    if !upsert {
                        let error = AppError::DocumentNotFound(index.to_owned(), id.clone());
                        return Ok(MutationResult::rejected("update", id, error));
                    }
                    return self.upsert(writer, schema, "update", id, doc, false);
                };
                let (Some(base), Value::Object(changes)) = (source.as_object_mut(), doc) else {
                    return Ok(MutationResult::rejected(
                        "update",
                        id,
                        AppError::Invalid("update doc must be an object".into()),
                    ));
                };
                base.extend(changes);
                self.upsert(writer, schema, "update", id, source, true)
            }
        }
    }

    fn upsert(
        &mut self,
        writer: &IndexWriter,
        schema: &CompiledSchema,
        kind: &'static str,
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Created,
    Updated,
    Deleted,
    Missing,
}

pub(in crate::engine) struct MutationResult {
    kind: &'static str,
    id: String,
    outcome: Result<Outcome>,
}

impl MutationResult {
    fn rejected(kind: &'static str, id: String, err: AppError) -> Self {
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

    fn bulk(self, index: &str) -> BulkItemResult {
        let (status, result, error) = match self.outcome {
            Ok(Outcome::Created) => (201, Some("created"), None),
            Ok(Outcome::Updated) => (200, Some("updated"), None),
            Ok(Outcome::Deleted) => (200, Some("deleted"), None),
            Ok(Outcome::Missing) => (404, Some("not_found"), None),
            Err(err) => {
                let (status, ty, reason) = match &err {
                    AppError::DocumentExists(..) => (
                        409,
                        "version_conflict_engine_exception",
                        "document already exists".to_string(),
                    ),
                    AppError::DocumentNotFound(..) => (
                        404,
                        "document_missing_exception",
                        "document missing".to_string(),
                    ),
                    _ => (400, "mapper_parsing_exception", err.to_string()),
                };
                (status, None, Some(json!({"type":ty,"reason":reason})))
            }
        };
        BulkItemResult {
            action: self.kind.into(),
            index: index.into(),
            id: self.id,
            status,
            result: result.map(String::from),
            error,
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
    ) -> Result<Vec<BulkItemResult>> {
        self.submit(refresh, move |worker| {
            let searcher = worker.mutation_view()?;
            actions
                .into_iter()
                .map(|action| {
                    let item = worker.mutate(&searcher, &schema, &index, action)?;
                    Ok(item.bulk(&index))
                })
                .collect()
        })
        .await
    }

    pub(in crate::engine) async fn delete_query(
        &self,
        compiled: CompiledQuery,
        scoring: bool,
        refresh: RefreshPolicy,
    ) -> Result<u64> {
        self.submit(refresh, move |worker| {
            if worker.dirty {
                worker.commit()?;
            }
            let searcher = worker.reader.searcher();
            let count = if scoring {
                searcher.search(
                    &*compiled.query,
                    &ScoringCollector(tantivy::collector::Count),
                )?
            } else {
                searcher.search(&*compiled.query, &tantivy::collector::Count)?
            };
            compiled.check_runtime_error()?;
            if count > 0 {
                worker.writer.delete_query(compiled.query)?;
                worker.pending.query_delete = true;
                worker.dirty = true;
            }
            Ok(count as u64)
        })
        .await
    }
}

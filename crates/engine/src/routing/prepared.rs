//! Server-side bulk requests arrive with documents already parsed and built.
use std::collections::BTreeMap;
use std::sync::Arc;

use super::{ordered_items, CompletedBatch, Receipt};
use crate::error::{AppError, Result};
use crate::{
    catalog::Registry, index::BulkFailure, writer::PreparedAction, BulkItem, Engine, ManagedIndex,
    Operation, RefreshPolicy,
};
use bytes::Bytes;
use serde_json::Value;

impl Engine {
    /// Capture a single view of names and aliases for the entire batch.
    pub async fn prepare_bulk(&self) -> PreparedBulkBuilder {
        PreparedBulkBuilder {
            engine: self.clone(),
            registry: self.inner.catalog.registry.read().await.clone(),
            single_target: None,
            multi_by_target: BTreeMap::new(),
            multi_batches: Vec::new(),
            count: 0,
        }
    }
}

impl PreparedBulkPlan {
    /// Dispatch to the original engine and preserve the input order in the results.
    ///
    /// # Errors
    ///
    /// Returns an error if the engine has stopped or dispatch or result collection fails.
    pub async fn execute(self, refresh: RefreshPolicy) -> Result<Vec<BulkItem>> {
        self.engine.inner.catalog.ensure_running()?;
        match self.plan {
            Plan::SingleOpen { index, actions } => {
                match index.bulk_prepared(actions, refresh).await {
                    Ok(items) => Ok(items),
                    Err(BulkFailure::BeforeDispatch { error, actions }) => {
                        let name: Arc<str> = index.name.as_str().into();
                        let error = Arc::new(error);
                        Ok(actions
                            .into_iter()
                            .map(PreparedAction::into_identity)
                            .map(|(action, id)| BulkItem {
                                index: Arc::clone(&name),
                                action,
                                id,
                                outcome: Err(Arc::clone(&error)),
                            })
                            .collect())
                    }
                    Err(BulkFailure::Writer(error)) => Err(error),
                }
            }
            Plan::Multi { count, batches } => {
                let mut completed = Vec::with_capacity(batches.len());
                for batch in batches {
                    completed.push(batch.execute(refresh).await);
                }
                if completed.len() == 1 {
                    return ordered_items(completed, count);
                }
                crate::blocking(move || ordered_items(completed, count)).await
            }
        }
    }
}

struct PreparedBatch {
    target: Result<Arc<ManagedIndex>>,
    name: Arc<str>,
    actions: Vec<PreparedAction>,
    receipts: Vec<Receipt>,
}

impl PreparedBatch {
    async fn execute(self, refresh: RefreshPolicy) -> CompletedBatch {
        let result = match self.target {
            Ok(index) => index
                .bulk_prepared(self.actions, refresh)
                .await
                .map_err(|failure| match failure {
                    BulkFailure::BeforeDispatch { error, .. } | BulkFailure::Writer(error) => error,
                }),
            Err(error) => Err(error),
        };
        CompletedBatch {
            name: self.name,
            receipts: self.receipts,
            result,
        }
    }
}

/// HTTP handlers can return this plan without accessing the writer or its actions.
pub struct PreparedBulkPlan {
    engine: Engine,
    plan: Plan,
}

enum Plan {
    SingleOpen {
        index: Arc<ManagedIndex>,
        actions: Vec<PreparedAction>,
    },
    Multi {
        count: usize,
        batches: Vec<PreparedBatch>,
    },
}

struct SingleTarget {
    requested_name: String,
    index: Arc<ManagedIndex>,
    actions: Vec<PreparedAction>,
}

/// How to handle an existing ID when preparing a full document.
#[derive(Clone, Copy)]
pub enum DocumentWrite {
    /// Insert or replace the document.
    Index,
    /// Fail this item if the ID already exists.
    Create,
}

/// Builds a batch against a pinned registry without holding a catalog lock.
pub struct PreparedBulkBuilder {
    engine: Engine,
    registry: Arc<Registry>,
    single_target: Option<SingleTarget>,
    multi_by_target: BTreeMap<Arc<str>, usize>,
    multi_batches: Vec<PreparedBatch>,
    count: usize,
}

impl PreparedBulkBuilder {
    pub(crate) fn resolve(&self, requested_name: &str) -> Result<Arc<ManagedIndex>> {
        if let Some(target) = &self.single_target {
            if target.requested_name == requested_name {
                return Ok(Arc::clone(&target.index));
            }
        }
        self.registry.single(requested_name)
    }

    /// Queue a delete by ID against the captured catalog view.
    pub fn push_delete(&mut self, name: &str, id: String) {
        match self.resolve(name) {
            Ok(target) => self.push_open(name, target, PreparedAction::Delete { id }),
            Err(error) => self.push_unresolved(name, error, Operation::Delete, id),
        }
    }

    /// Queue a partial update, optionally inserting the document if absent.
    pub fn push_update(&mut self, name: &str, id: String, doc: Value, upsert: bool) {
        match self.resolve(name) {
            Ok(target) => self.push_open(name, target, PreparedAction::Update { id, doc, upsert }),
            Err(error) => self.push_unresolved(name, error, Operation::Update, id),
        }
    }

    /// Validate the document and retain its original bytes without copying.
    /// Omit the ID to generate a fresh one. Mapping failures are per-item errors.
    ///
    /// # Panics
    /// Panics if `raw` is not a slice of `body`.
    ///
    /// # Errors
    ///
    /// Returns a decoding error for malformed document JSON.
    pub fn push_document(
        &mut self,
        name: &str,
        write: DocumentWrite,
        id: Option<String>,
        raw: &str,
        body: &Bytes,
    ) -> serde_json::Result<()> {
        let auto_id = id.is_none();
        let id = id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        match self.resolve(name) {
            Ok(target) => {
                let built = target
                    .schema
                    .build_document_from_json_str(&id, raw)?
                    .map(|doc| (doc, body.slice_ref(raw.as_bytes())));
                let action = match write {
                    DocumentWrite::Index => PreparedAction::Index { id, auto_id, built },
                    DocumentWrite::Create => PreparedAction::Create { id, auto_id, built },
                };
                self.push_open(name, target, action);
            }
            Err(error) => {
                crate::schema::validate_document_json(raw)?;
                let op = match write {
                    DocumentWrite::Index => Operation::Index,
                    DocumentWrite::Create => Operation::Create,
                };
                self.push_unresolved(name, error, op, id);
            }
        }
        Ok(())
    }

    fn push_open(
        &mut self,
        requested_name: &str,
        target: Arc<ManagedIndex>,
        action: PreparedAction,
    ) {
        if self.multi_batches.is_empty() {
            match &mut self.single_target {
                None => {
                    let mut actions = Vec::with_capacity(64);
                    actions.push(action);
                    self.single_target = Some(SingleTarget {
                        requested_name: requested_name.to_owned(),
                        index: target,
                        actions,
                    });
                    self.count += 1;
                    return;
                }
                Some(batch) if batch.index.name == target.name => {
                    batch.actions.push(action);
                    self.count += 1;
                    return;
                }
                Some(_) => {
                    self.promote_to_multi();
                }
            }
        }
        let position = self.count;
        self.count += 1;
        let batch = self.batch_for(requested_name, Ok(target));
        let (op, id) = action.identity();
        batch.receipts.push(Receipt {
            position,
            action: op,
            id: id.to_owned(),
        });
        batch.actions.push(action);
    }

    fn push_unresolved(
        &mut self,
        requested_name: &str,
        error: AppError,
        op: Operation,
        id: String,
    ) {
        if self.single_target.is_some() {
            self.promote_to_multi();
        }
        let position = self.count;
        self.count += 1;
        self.batch_for(requested_name, Err(error))
            .receipts
            .push(Receipt {
                position,
                action: op,
                id,
            });
    }

    fn batch_for(
        &mut self,
        requested_name: &str,
        target: Result<Arc<ManagedIndex>>,
    ) -> &mut PreparedBatch {
        let name = match &target {
            Ok(index) => index.name.as_str(),
            Err(_) => requested_name,
        };
        if let Some(&slot) = self.multi_by_target.get(name) {
            return &mut self.multi_batches[slot];
        }
        let name: Arc<str> = name.into();
        let slot = self.multi_batches.len();
        self.multi_by_target.insert(Arc::clone(&name), slot);
        self.multi_batches.push(PreparedBatch {
            target,
            name,
            actions: Vec::new(),
            receipts: Vec::new(),
        });
        &mut self.multi_batches[slot]
    }

    fn promote_to_multi(&mut self) {
        if let Some(SingleTarget { index, actions, .. }) = self.single_target.take() {
            let key: Arc<str> = index.name.as_str().into();
            let receipts = actions
                .iter()
                .enumerate()
                .map(|(position, action)| {
                    let (op, id) = action.identity();
                    Receipt {
                        position,
                        action: op,
                        id: id.to_owned(),
                    }
                })
                .collect();
            self.multi_by_target.insert(Arc::clone(&key), 0);
            self.multi_batches.push(PreparedBatch {
                target: Ok(index),
                name: key,
                actions,
                receipts,
            });
        }
    }

    /// Consume the builder and prepare the queued actions for dispatch.
    pub fn finish(self) -> PreparedBulkPlan {
        PreparedBulkPlan {
            engine: self.engine,
            plan: if let Some(SingleTarget { index, actions, .. }) = self.single_target {
                Plan::SingleOpen { index, actions }
            } else {
                Plan::Multi {
                    count: self.count,
                    batches: self.multi_batches,
                }
            },
        }
    }
}

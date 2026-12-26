//! Resolve names under one registry read, then execute without a registry guard.
#[cfg(feature = "server-support")]
mod prepared;
#[cfg(feature = "server-support")]
pub use prepared::{DocumentWrite, PreparedBulkBuilder, PreparedBulkPlan};

use std::collections::BTreeMap;
use std::sync::Arc;

use super::{BulkAction, BulkItem, Engine, ManagedIndex, Operation, RefreshPolicy};
use crate::error::{AppError, Result};

impl BulkAction {
    fn identity(&self) -> (Operation, &str) {
        match self {
            Self::Index { id, .. } => (Operation::Index, id),
            Self::Create { id, .. } => (Operation::Create, id),
            Self::Delete { id } => (Operation::Delete, id),
            Self::Update { id, .. } => (Operation::Update, id),
        }
    }
}

/// Intern requested names, preserving the input order until aliases have been
/// resolved against one registry view.
#[derive(Debug, Default)]
pub struct BulkRequest {
    names: BTreeMap<String, usize>,
    actions: Vec<(usize, BulkAction)>,
}

impl BulkRequest {
    /// Append an action targeting a physical name or single-index alias.
    pub fn push(&mut self, name: &str, action: BulkAction) {
        let slot = match self.names.get(name) {
            Some(&slot) => slot,
            None => {
                let slot = self.names.len();
                self.names.insert(name.to_owned(), slot);
                slot
            }
        };
        self.actions.push((slot, action));
    }
}

struct Batch {
    target: Result<Arc<ManagedIndex>>,
    name: Arc<str>,
    actions: Vec<BulkAction>,
    // Keep enough information to return per-item errors if the writer
    // closes after routing, even when its message has already been consumed.
    receipts: Vec<Receipt>,
}

struct Receipt {
    position: usize,
    action: Operation,
    id: String,
}

struct CompletedBatch {
    name: Arc<str>,
    receipts: Vec<Receipt>,
    result: Result<Vec<BulkItem>>,
}

impl Batch {
    async fn execute(self, refresh: RefreshPolicy) -> CompletedBatch {
        let result = match self.target {
            Ok(index) => index.bulk_items(self.actions, refresh).await,
            Err(error) => Err(error),
        };
        CompletedBatch {
            name: self.name,
            receipts: self.receipts,
            result,
        }
    }
}

fn ordered_items(completed: Vec<CompletedBatch>, count: usize) -> Result<Vec<BulkItem>> {
    let mut output = Vec::new();
    for CompletedBatch {
        name,
        receipts,
        result,
    } in completed
    {
        // One physical target already yields items in request order.
        if receipts.len() == count && result.as_ref().is_ok_and(|items| items.len() == count) {
            return result;
        }
        if output.is_empty() {
            output.resize_with(count, || None);
        }
        match result {
            Ok(items) => {
                for (receipt, item) in receipts.into_iter().zip(items) {
                    output[receipt.position] = Some(item);
                }
            }
            Err(error) => {
                let error = Arc::new(error);
                for Receipt {
                    position,
                    action,
                    id,
                } in receipts
                {
                    output[position] = Some(BulkItem {
                        index: Arc::clone(&name),
                        action,
                        id,
                        outcome: Err(Arc::clone(&error)),
                    });
                }
            }
        }
    }
    output
        .into_iter()
        .collect::<Option<_>>()
        .ok_or_else(|| AppError::Internal("bulk writer omitted an item".into()))
}

impl Engine {
    async fn route_bulk(&self, request: BulkRequest) -> Result<Vec<Batch>> {
        self.inner.catalog.ensure_running()?;
        let BulkRequest { names, actions } = request;
        let mut slots = vec![0; names.len()];
        let mut batches = Vec::new();
        {
            let registry = self.inner.catalog.registry.read().await;
            let mut by_target = BTreeMap::new();
            for (name, slot) in names {
                let target = registry.single(&name);
                let key: Arc<str> = match &target {
                    Ok(index) => index.name.as_str().into(),
                    Err(_) => name.into(),
                };
                slots[slot] = *by_target.entry(Arc::clone(&key)).or_insert_with(|| {
                    batches.push(Batch {
                        target,
                        name: key,
                        actions: Vec::new(),
                        receipts: Vec::new(),
                    });
                    batches.len() - 1
                });
            }
        }
        crate::blocking(move || {
            for (position, (slot, action)) in actions.into_iter().enumerate() {
                let batch = &mut batches[slots[slot]];
                let (op, id) = action.identity();
                batch.receipts.push(Receipt {
                    position,
                    action: op,
                    id: id.to_owned(),
                });
                if batch.target.is_ok() {
                    batch.actions.push(action);
                }
            }
            Ok(batches)
        })
        .await
    }

    /// Route actions by physical index and return one outcome per action in input order.
    ///
    /// # Errors
    ///
    /// Returns an error if routing or collecting results fails. Inspect each item for individual failures.
    pub async fn bulk(
        &self,
        request: BulkRequest,
        refresh: RefreshPolicy,
    ) -> Result<Vec<BulkItem>> {
        let count = request.actions.len();
        let batches = self.route_bulk(request).await?;
        let mut completed = Vec::with_capacity(batches.len());
        for batch in batches {
            completed.push(batch.execute(refresh).await);
        }
        crate::blocking(move || ordered_items(completed, count)).await
    }
}

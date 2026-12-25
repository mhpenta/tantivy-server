//! Resolve names under one registry read, then execute without a registry guard.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::{
    catalog::Registry,
    index::{BulkAction, BulkFailure, ManagedIndex},
    writer::{PreparedAction, RefreshPolicy},
    BulkItem, Engine, Operation,
};
use crate::error::{AppError, Result};

/// The indexes or aliases to resolve for an operation.
///
/// Only `All` selects every index. `Names` requires a nonempty list, and
/// overlapping aliases and concrete names are resolved only once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexSelection<'a> {
    All,
    One(&'a str),
    Names(&'a [String]),
}

impl Registry {
    fn single(&self, name: &str) -> Result<Arc<ManagedIndex>> {
        if let Some(index) = self.indexes.get(name) {
            return Ok(index.clone());
        }
        let targets = self
            .aliases
            .get(name)
            .ok_or_else(|| AppError::IndexNotFound(name.into()))?;
        if targets.len() != 1 {
            return Err(AppError::AmbiguousAlias(name.into()));
        }
        targets
            .first()
            .and_then(|t| self.indexes.get(t))
            .cloned()
            .ok_or_else(|| AppError::IndexNotFound(name.into()))
    }

    fn named_targets(&self, name: &str) -> Result<Vec<Arc<ManagedIndex>>> {
        if let Some(index) = self.indexes.get(name) {
            return Ok(vec![Arc::clone(index)]);
        }
        let targets = self
            .aliases
            .get(name)
            .ok_or_else(|| AppError::IndexNotFound(name.into()))?;
        targets
            .iter()
            .map(|target| {
                self.indexes
                    .get(target)
                    .cloned()
                    .ok_or_else(|| AppError::IndexNotFound(target.clone()))
            })
            .collect()
    }

    fn targets(&self, selection: IndexSelection<'_>) -> Result<Vec<Arc<ManagedIndex>>> {
        let names = match selection {
            IndexSelection::All => return Ok(self.indexes.values().cloned().collect()),
            IndexSelection::One(name) => return self.named_targets(name),
            IndexSelection::Names([]) => {
                return Err(AppError::Invalid(
                    "index selection requires at least one name".into(),
                ))
            }
            IndexSelection::Names([name]) => return self.named_targets(name),
            IndexSelection::Names(names) => names,
        };

        let mut resolved = Vec::new();
        let mut seen = BTreeSet::new();
        for name in names {
            if let Some(index) = self.indexes.get(name) {
                if seen.insert(&index.name) {
                    resolved.push(index.clone());
                }
            } else if let Some(targets) = self.aliases.get(name) {
                for target in targets {
                    if seen.insert(target) {
                        let index = self
                            .indexes
                            .get(target)
                            .ok_or_else(|| AppError::IndexNotFound(target.clone()))?;
                        resolved.push(index.clone());
                    }
                }
            } else {
                return Err(AppError::IndexNotFound(name.clone()));
            }
        }
        Ok(resolved)
    }
}

impl Engine {
    pub async fn get_index(&self, name: &str) -> Result<Arc<ManagedIndex>> {
        self.catalog.registry.read().await.single(name)
    }

    pub(super) async fn search_targets(
        &self,
        selection: IndexSelection<'_>,
    ) -> Result<Vec<Arc<ManagedIndex>>> {
        self.catalog.registry.read().await.targets(selection)
    }

    /// True if all names resolve and at least one index matches.
    pub async fn index_exists(&self, selection: IndexSelection<'_>) -> bool {
        let registry = self.catalog.registry.read().await;
        match selection {
            IndexSelection::All => !registry.indexes.is_empty(),
            _ => registry
                .targets(selection)
                .is_ok_and(|targets| !targets.is_empty()),
        }
    }

    pub async fn resolve_index_names(&self, selection: IndexSelection<'_>) -> Result<Vec<String>> {
        Ok(self
            .search_targets(selection)
            .await?
            .into_iter()
            .map(|idx| idx.name.clone())
            .collect())
    }
}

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
                        index: name.clone(),
                        action,
                        id,
                        outcome: Err(error.clone()),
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
        let BulkRequest { names, actions } = request;
        let mut slots = vec![0; names.len()];
        let mut batches = Vec::new();
        {
            let registry = self.catalog.registry.read().await;
            let mut by_target = BTreeMap::new();
            for (name, slot) in names {
                let target = registry.single(&name);
                let key: Arc<str> = match &target {
                    Ok(index) => index.name.as_str().into(),
                    Err(_) => name.into(),
                };
                slots[slot] = *by_target.entry(key.clone()).or_insert_with(|| {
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

    pub(crate) async fn bulk_resolver(&self) -> BulkResolver {
        let registry = self.catalog.registry.read().await.clone();
        BulkResolver { registry }
    }

    pub(crate) async fn execute_prepared_bulk(
        &self,
        plan: PreparedBulkPlan,
        refresh: RefreshPolicy,
    ) -> Result<Vec<BulkItem>> {
        match plan {
            PreparedBulkPlan::SingleOpen { index, actions } => {
                match index.bulk_prepared(actions, refresh).await {
                    Ok(items) => Ok(items),
                    Err(BulkFailure::BeforeDispatch { error, actions }) => {
                        let name: Arc<str> = index.name.as_str().into();
                        let error = Arc::new(error);
                        Ok(actions
                            .into_iter()
                            .map(PreparedAction::into_identity)
                            .map(|(action, id)| BulkItem {
                                index: name.clone(),
                                action,
                                id,
                                outcome: Err(error.clone()),
                            })
                            .collect())
                    }
                    Err(BulkFailure::Writer(error)) => Err(error),
                }
            }
            PreparedBulkPlan::Multi { count, batches } => {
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

pub(crate) struct BulkResolver {
    registry: Arc<Registry>,
}

impl BulkResolver {
    pub(crate) fn resolve(&self, name: &str) -> Result<Arc<ManagedIndex>> {
        self.registry.single(name)
    }
}

pub(crate) struct PreparedBatch {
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

pub(crate) enum PreparedBulkPlan {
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

pub(crate) struct PreparedBulkBuilder {
    resolver: BulkResolver,
    single_target: Option<SingleTarget>,
    multi_by_target: BTreeMap<Arc<str>, usize>,
    multi_batches: Vec<PreparedBatch>,
    count: usize,
}

impl PreparedBulkBuilder {
    pub(crate) fn new(resolver: BulkResolver) -> Self {
        Self {
            resolver,
            single_target: None,
            multi_by_target: BTreeMap::new(),
            multi_batches: Vec::new(),
            count: 0,
        }
    }

    /// Resolve the index for a bulk line, returning its `ManagedIndex` if it exists.
    pub(crate) fn resolve_target(&self, requested_name: &str) -> Result<Arc<ManagedIndex>> {
        if let Some(target) = &self.single_target {
            if target.requested_name == requested_name {
                return Ok(Arc::clone(&target.index));
            }
        }
        self.resolver.resolve(requested_name)
    }

    pub(crate) fn push_open(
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

    pub(crate) fn push_unresolved(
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
            self.multi_by_target.insert(key.clone(), 0);
            self.multi_batches.push(PreparedBatch {
                target: Ok(index),
                name: key,
                actions,
                receipts,
            });
        }
    }

    pub(crate) fn finish(self) -> PreparedBulkPlan {
        if let Some(SingleTarget { index, actions, .. }) = self.single_target {
            PreparedBulkPlan::SingleOpen { index, actions }
        } else {
            PreparedBulkPlan::Multi {
                count: self.count,
                batches: self.multi_batches,
            }
        }
    }
}

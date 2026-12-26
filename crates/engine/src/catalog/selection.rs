//! Resolve names against one registry view. Each physical index appears at most once.
use super::Registry;
use crate::error::{AppError, Result};
use crate::{Engine, ManagedIndex};
use std::collections::BTreeSet;
use std::sync::Arc;

/// The indexes or aliases to resolve for an operation.
///
/// Only `All` selects every index. `Names` requires a nonempty list, and
/// overlapping aliases and concrete names are resolved only once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexSelection<'a> {
    /// Select every physical index in the catalog.
    All,
    /// Resolve a single name, which may be an alias.
    One(&'a str),
    /// Resolve a nonempty list of names and deduplicate physical targets.
    Names(&'a [String]),
}

impl Registry {
    pub(crate) fn single(&self, name: &str) -> Result<Arc<ManagedIndex>> {
        if let Some(index) = self.indexes.get(name) {
            return Ok(Arc::clone(index));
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
                    resolved.push(Arc::clone(index));
                }
            } else if let Some(targets) = self.aliases.get(name) {
                for target in targets {
                    if seen.insert(target) {
                        let index = self
                            .indexes
                            .get(target)
                            .ok_or_else(|| AppError::IndexNotFound(target.clone()))?;
                        resolved.push(Arc::clone(index));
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
    /// Metadata remains available for inspection after shutdown. Stopped
    /// handles cannot search, write or reopen an index.
    ///
    /// # Errors
    ///
    /// Returns an error for an unknown name or an alias with multiple targets.
    pub async fn get_index(&self, name: &str) -> Result<Arc<ManagedIndex>> {
        self.inner.catalog.registry.read().await.single(name)
    }

    pub(crate) async fn search_targets(
        &self,
        selection: IndexSelection<'_>,
    ) -> Result<Vec<Arc<ManagedIndex>>> {
        self.inner.catalog.ensure_running()?;
        self.inner.catalog.registry.read().await.targets(selection)
    }

    /// True if all names resolve and at least one index matches.
    pub async fn index_exists(&self, selection: IndexSelection<'_>) -> bool {
        let registry = self.inner.catalog.registry.read().await;
        match selection {
            IndexSelection::All => !registry.indexes.is_empty(),
            _ => registry
                .targets(selection)
                .is_ok_and(|targets| !targets.is_empty()),
        }
    }

    /// Resolve the selection to unique physical index names.
    ///
    /// # Errors
    ///
    /// Returns an error if the engine has stopped or a requested name cannot be resolved.
    pub async fn resolve_index_names(&self, selection: IndexSelection<'_>) -> Result<Vec<String>> {
        Ok(self
            .search_targets(selection)
            .await?
            .into_iter()
            .map(|idx| idx.name.clone())
            .collect())
    }
}

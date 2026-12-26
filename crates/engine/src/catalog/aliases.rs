//! Stage all affected alias metadata before publishing a single new registry view.
use super::{validate_index_name, AliasOp, IndexSelection, Registry};
use crate::index::{self, save_metadata, META_FILE_NAME};
use crate::{AppError, Engine, Result};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;
use std::fs;
use std::sync::Arc;

impl Engine {
    /// Change alias membership in one batch. This updates the routing registry
    /// and the affected indexes' metadata together.
    ///
    /// # Errors
    ///
    /// Returns an error if the changes are invalid or the updated metadata cannot be persisted.
    pub async fn update_aliases(&self, ops: Vec<AliasOp>) -> Result<()> {
        // Delete and restore hold the index state before updating the registry.
        // Use that order here too, locking multiple indexes in name order.
        let names: BTreeSet<_> = ops
            .iter()
            .map(|op| match op {
                AliasOp::Add { index, .. } | AliasOp::Remove { index, .. } => index,
            })
            .collect();
        let mut locked = Vec::with_capacity(names.len());
        for name in names {
            let idx = self.lookup_index(name).await?;
            let state = idx.writable_state().await?;
            locked.push((idx, state));
        }
        let permit = self.inner.catalog.publication_permit().await?;
        let engine = self.clone();
        crate::blocking(move || {
            let _permit = permit;
            let registry = engine.inner.catalog.registry.blocking_read();
            for op in &ops {
                if let AliasOp::Add { alias, .. } = op {
                    validate_index_name(alias)?;
                    if registry.indexes.contains_key(alias) {
                        return Err(AppError::Invalid(format!(
                            "alias '{alias}' conflicts with existing index"
                        )));
                    }
                }
            }

            let mut aliases_map = registry.aliases.clone();
            drop(registry);
            for op in ops {
                match op {
                    AliasOp::Add { index, alias } => {
                        aliases_map.entry(alias).or_default().insert(index);
                    }
                    AliasOp::Remove { index, alias } => {
                        if let Some(set) = aliases_map.get_mut(&alias) {
                            set.remove(&index);
                            if set.is_empty() {
                                aliases_map.remove(&alias);
                            }
                        }
                    }
                }
            }

            // No other publisher can change the registry while we prepare
            // the files. All affected index states stay locked until publication.
            let mut staged = Vec::with_capacity(locked.len());
            for (idx, state) in &locked {
                let mut meta = state.meta.clone();
                meta.aliases = aliases_map
                    .iter()
                    .filter(|(_, targets)| targets.contains(&idx.name))
                    .map(|(name, _)| name.clone())
                    .collect();
                let file = index::stage_metadata(&idx.dir, &meta)?;
                staged.push((meta, file));
            }
            for (i, (_, file)) in staged.iter().enumerate() {
                if let Err(error) = fs::rename(file, locked[i].0.dir.join(META_FILE_NAME)) {
                    for (idx, state) in &locked[..i] {
                        if let Err(rollback) = save_metadata(&idx.dir, &state.meta) {
                            tracing::error!(index = %idx.name, %rollback, "failed to roll back aliases");
                        }
                    }
                    return Err(error.into());
                }
            }
            let mut registry = engine.inner.catalog.registry.blocking_write();
            for ((_, state), (meta, _)) in locked.iter_mut().zip(staged) {
                state.meta = meta;
            }
            // The replacement aliases are already staged. If a bulk request
            // holds the old view, only the index map needs copying.
            if let Some(current) = Arc::get_mut(&mut registry) {
                current.aliases = aliases_map;
            } else {
                *registry = Arc::new(Registry {
                    indexes: registry.indexes.clone(),
                    aliases: aliases_map,
                });
            }
            Ok(())
        })
        .await
    }

    /// List alias memberships by index, optionally restricting the alias names.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid selection, an empty filter or a filter with no matches.
    pub async fn get_aliases(
        &self,
        selection: IndexSelection<'_>,
        alias_filter: Option<&[String]>,
    ) -> Result<Map<String, Value>> {
        if matches!(alias_filter, Some([])) {
            return Err(AppError::Invalid(
                "alias filter requires at least one name".into(),
            ));
        }
        let handles = self.search_targets(selection).await?;
        let mut out = Map::new();
        for h in handles {
            let mut alias_obj = Map::new();
            for a in h.aliases().await {
                if alias_filter.is_none_or(|names| names.iter().any(|x| x == "*" || x == &a)) {
                    alias_obj.insert(a, json!({}));
                }
            }
            if alias_filter.is_none() || !alias_obj.is_empty() {
                out.insert(h.name.clone(), json!({ "aliases": alias_obj }));
            }
        }

        if alias_filter.is_some() && out.is_empty() {
            return Err(AppError::NotFound("alias not found".into()));
        }
        Ok(out)
    }
}

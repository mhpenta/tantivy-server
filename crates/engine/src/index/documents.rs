//! Public point reads and writes against a concrete index.

use super::ManagedIndex;
use crate::error::{AppError, Result};
use crate::{BulkAction, RefreshPolicy, WriteOutcome};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::sync::Arc;

impl ManagedIndex {
    /// Read the source visible to the current reader. An absent ID returns
    /// `Ok(None)`. Call [`Self::flush`] first to include buffered writes.
    ///
    /// # Errors
    /// Returns an error if the index is unavailable or the stored source
    /// cannot be read or decoded.
    pub async fn get_document(&self, id: &str) -> Result<Option<Value>> {
        self.get_document_typed(id).await
    }

    /// Decode a stored document directly into an owned Rust value.
    /// A missing ID returns `Ok(None)`.
    ///
    /// # Errors
    /// Returns [`AppError::DocumentDecode`] for a type mismatch, or an error
    /// if the index or stored document cannot be read.
    pub async fn get_document_typed<T: DeserializeOwned + Send + 'static>(
        &self,
        id: &str,
    ) -> Result<Option<T>> {
        let searcher = self.read_handle().await?.reader.searcher();
        // Avoid queueing a second task for short point lookups when Tokio
        // can hand the worker's other tasks to a replacement thread.
        let result = if matches!(
            tokio::runtime::Handle::current().runtime_flavor(),
            tokio::runtime::RuntimeFlavor::MultiThread
        ) {
            tokio::task::block_in_place(|| self.schema.read_document(&searcher, id))
        } else {
            let schema = Arc::clone(&self.schema);
            let id = id.to_owned();
            crate::blocking(move || schema.read_document(&searcher, &id)).await
        };
        match result {
            Err(AppError::StoredJson(source)) if source.is_data() => {
                Err(AppError::DocumentDecode {
                    index: self.name.clone(),
                    id: id.to_owned(),
                    source,
                })
            }
            other => other,
        }
    }

    /// Create a document or replace the entire source of an existing document.
    ///
    /// # Errors
    /// Returns an error if the source violates the mapping, the index is
    /// unavailable, or the write or requested refresh fails.
    pub async fn put_document(
        &self,
        id: &str,
        source: Value,
        refresh: RefreshPolicy,
    ) -> Result<WriteOutcome> {
        self.mutate(
            BulkAction::Index {
                id: id.to_owned(),
                source,
            },
            refresh,
        )
        .await?
        .outcome
    }

    /// Create a document only if the ID is unused, including pending writes.
    ///
    /// # Errors
    /// Returns [`AppError::DocumentExists`](crate::error::AppError::DocumentExists)
    /// for a duplicate ID. Other failures are the same as for [`Self::put_document`].
    pub async fn create_document(
        &self,
        id: &str,
        source: Value,
        refresh: RefreshPolicy,
    ) -> Result<WriteOutcome> {
        self.mutate(
            BulkAction::Create {
                id: id.to_owned(),
                source,
            },
            refresh,
        )
        .await?
        .outcome
    }

    /// Delete by ID. Returns [`WriteOutcome::Deleted`] or [`WriteOutcome::Missing`].
    ///
    /// # Errors
    /// Returns an error if the index is unavailable or the ID lookup,
    /// deletion or requested refresh fails.
    pub async fn delete_document(&self, id: &str, refresh: RefreshPolicy) -> Result<WriteOutcome> {
        self.mutate(BulkAction::Delete { id: id.to_owned() }, refresh)
            .await?
            .outcome
    }

    /// Merge an object into the latest source, including pending writes.
    ///
    /// # Errors
    /// Returns [`AppError::DocumentNotFound`](crate::error::AppError::DocumentNotFound)
    /// for a missing ID. Reading the source, merging an invalid patch or
    /// writing the result can also fail.
    pub async fn update_document(
        &self,
        id: &str,
        patch: Value,
        refresh: RefreshPolicy,
    ) -> Result<WriteOutcome> {
        self.mutate(
            BulkAction::Update {
                id: id.to_owned(),
                doc: patch,
                upsert: false,
            },
            refresh,
        )
        .await?
        .outcome
    }

    /// Merge a patch into an existing document or create a new one from the patch.
    ///
    /// # Errors
    /// Returns an error if the source cannot be read, the patch or resulting
    /// document is invalid, or the write or requested refresh fails.
    pub async fn upsert_document(
        &self,
        id: &str,
        patch: Value,
        refresh: RefreshPolicy,
    ) -> Result<WriteOutcome> {
        self.mutate(
            BulkAction::Update {
                id: id.to_owned(),
                doc: patch,
                upsert: true,
            },
            refresh,
        )
        .await?
        .outcome
    }
}

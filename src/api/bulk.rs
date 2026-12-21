use crate::engine::{
    index::{BulkAction, BulkItemResult, ManagedIndex},
    writer::RefreshPolicy,
    BulkItem, BulkRequest, Engine, Operation, WriteOutcome,
};
use crate::error::{AppError, Result};
use crate::metrics::Metrics;
use serde_json::json;

fn bulk_metric_label(operation: Operation) -> &'static str {
    match operation {
        Operation::Index => "bulk_index",
        Operation::Create => "bulk_create",
        Operation::Update => "bulk_update",
        Operation::Delete => "bulk_delete",
    }
}

pub(super) fn record_bulk_operation(metrics: &Metrics, item: &BulkItem) {
    if item.outcome.is_ok() {
        metrics.record_index_operation(&item.index, bulk_metric_label(item.action));
    }
}

impl From<BulkItem> for BulkItemResult {
    fn from(item: BulkItem) -> Self {
        let action = match item.action {
            Operation::Index => "index",
            Operation::Create => "create",
            Operation::Update => "update",
            Operation::Delete => "delete",
        };
        let (status, result, error) = match item.outcome {
            Ok(WriteOutcome::Created) => (201, Some("created"), None),
            Ok(WriteOutcome::Updated) => (200, Some("updated"), None),
            Ok(WriteOutcome::Deleted) => (200, Some("deleted"), None),
            Ok(WriteOutcome::Missing) => (404, Some("not_found"), None),
            Err(err) => {
                let (status, kind, _, internal) = err.status_and_type();
                let (kind, reason) = match err.as_ref() {
                    AppError::DocumentExists(..) => (
                        "version_conflict_engine_exception",
                        "document already exists".to_owned(),
                    ),
                    AppError::DocumentNotFound(..) => (kind, "document missing".to_owned()),
                    AppError::Invalid(_)
                        if matches!(
                            item.action,
                            Operation::Index | Operation::Create | Operation::Update
                        ) =>
                    {
                        ("mapper_parsing_exception", err.to_string())
                    }
                    _ if internal => {
                        tracing::error!(index=%item.index,error=%err,"bulk operation failed");
                        (kind, "internal server error".to_owned())
                    }
                    _ => (kind, err.to_string()),
                };
                (
                    status.as_u16(),
                    None,
                    Some(json!({"type":kind,"reason":reason})),
                )
            }
        };
        Self {
            action: action.into(),
            index: item.index.to_string(),
            id: item.id,
            status,
            result: result.map(String::from),
            error,
        }
    }
}

// Compatibility for existing library callers that consume ES-style items.
impl ManagedIndex {
    pub async fn bulk(
        &self,
        actions: Vec<BulkAction>,
        refresh: RefreshPolicy,
    ) -> Result<Vec<BulkItemResult>> {
        let items = self.bulk_items(actions, refresh).await?;
        crate::blocking(move || Ok(items.into_iter().map(Into::into).collect())).await
    }
}
impl Engine {
    pub async fn bulk_multi(
        &self,
        grouped: Vec<(String, Vec<BulkAction>)>,
        refresh: RefreshPolicy,
    ) -> Result<Vec<BulkItemResult>> {
        let request = crate::blocking(move || {
            let mut request = BulkRequest::default();
            for (name, actions) in grouped {
                for action in actions {
                    request.push(&name, action);
                }
            }
            Ok(request)
        })
        .await?;
        let items = self.bulk(request, refresh).await?;
        crate::blocking(move || Ok(items.into_iter().map(Into::into).collect())).await
    }
}

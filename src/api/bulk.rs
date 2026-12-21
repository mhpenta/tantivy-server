use std::sync::Arc;

use serde::Serialize;
use serde_json::{json, Value};

use super::write_result_label;
use crate::engine::{
    index::{BulkAction, BulkItemResult, ManagedIndex},
    writer::RefreshPolicy,
    BulkItem, BulkRequest, Engine, Operation, WriteOutcome,
};
use crate::error::{AppError, Result};
use crate::metrics::Metrics;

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

// Serde uses the action name as the single key of each Elasticsearch bulk item.
#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum EsBulkItem {
    Index(BulkDetail),
    Create(BulkDetail),
    Update(BulkDetail),
    Delete(BulkDetail),
}

impl From<BulkItem> for EsBulkItem {
    fn from(item: BulkItem) -> Self {
        match item.action {
            Operation::Index => Self::Index(item.into()),
            Operation::Create => Self::Create(item.into()),
            Operation::Update => Self::Update(item.into()),
            Operation::Delete => Self::Delete(item.into()),
        }
    }
}

#[derive(Serialize)]
pub(super) struct BulkDetail {
    #[serde(rename = "_index")]
    index: Arc<str>,
    #[serde(rename = "_id")]
    id: String,
    status: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<Value>,
}

impl From<BulkItem> for BulkDetail {
    fn from(item: BulkItem) -> Self {
        let (status, result, error) = match item.outcome {
            Ok(outcome) => {
                let status = match outcome {
                    WriteOutcome::Created => 201,
                    WriteOutcome::Updated | WriteOutcome::Deleted => 200,
                    WriteOutcome::Missing => 404,
                };
                (status, Some(write_result_label(outcome)), None)
            }
            Err(err) => {
                let info = err.info();
                let (kind, reason) = match err.as_ref() {
                    AppError::DocumentExists(..) => (
                        "version_conflict_engine_exception",
                        "document already exists".to_owned(),
                    ),
                    AppError::DocumentNotFound(..) => (info.kind, "document missing".to_owned()),
                    AppError::Invalid(_)
                        if matches!(
                            item.action,
                            Operation::Index | Operation::Create | Operation::Update
                        ) =>
                    {
                        ("mapper_parsing_exception", err.to_string())
                    }
                    _ if info.internal => {
                        tracing::error!(index=%item.index,error=%err,"bulk operation failed");
                        (info.kind, "internal server error".to_owned())
                    }
                    _ => (info.kind, err.to_string()),
                };
                (
                    info.status.as_u16(),
                    None,
                    Some(json!({"type":kind,"reason":reason})),
                )
            }
        };
        Self {
            index: item.index,
            id: item.id,
            status,
            result,
            error,
        }
    }
}

// V1 and library callers use a flat item with owned strings.
impl From<BulkItem> for BulkItemResult {
    fn from(item: BulkItem) -> Self {
        let action = match item.action {
            Operation::Index => "index",
            Operation::Create => "create",
            Operation::Update => "update",
            Operation::Delete => "delete",
        };
        let detail = BulkDetail::from(item);
        Self {
            action: action.into(),
            index: detail.index.to_string(),
            id: detail.id,
            status: detail.status,
            result: detail.result.map(String::from),
            error: detail.error,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bulk_errors_preserve_mapping_failures_and_redact_internal_details() {
        for (error, status, kind, reason) in [
            (
                AppError::Invalid("bad date".into()),
                400,
                "mapper_parsing_exception",
                "bad date",
            ),
            (
                AppError::Internal("private details".into()),
                500,
                "internal_server_error",
                "internal server error",
            ),
        ] {
            let error = Arc::new(error);
            let item = || BulkItem {
                action: Operation::Index,
                index: Arc::from("docs"),
                id: "x".into(),
                outcome: Err(Arc::clone(&error)),
            };
            let expected = json!({"type": kind, "reason": reason});
            assert_eq!(
                serde_json::to_value(EsBulkItem::from(item())).unwrap(),
                json!({"index": {"_index":"docs", "_id":"x", "status":status, "error":expected}})
            );
            let flat = BulkItemResult::from(item());
            assert_eq!(flat.status, status);
            assert_eq!(flat.error, Some(expected));
            assert_eq!(flat.result, None);
        }
    }
}

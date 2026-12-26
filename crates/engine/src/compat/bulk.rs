//! Elasticsearch bulk item rendering for compatibility clients.
use crate::{
    AppError, BulkAction, BulkItem, BulkRequest, Engine, ManagedIndex, Operation, RefreshPolicy,
    Result, WriteOutcome,
};
use serde::Serialize;
use serde_json::{json, Value};

impl WriteOutcome {
    pub fn label(self) -> &'static str {
        match self {
            WriteOutcome::Created => "created",
            WriteOutcome::Updated => "updated",
            WriteOutcome::Deleted => "deleted",
            WriteOutcome::Missing => "not_found",
        }
    }
}

impl Operation {
    pub fn label(self) -> &'static str {
        match self {
            Self::Index => "index",
            Self::Create => "create",
            Self::Update => "update",
            Self::Delete => "delete",
        }
    }
}

#[derive(Serialize)]
pub struct BulkDetailRef<'a> {
    #[serde(rename = "_index")]
    index: &'a str,
    #[serde(rename = "_id")]
    id: &'a str,
    status: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<Value>,
}

impl<'a> From<&'a BulkItem> for BulkDetailRef<'a> {
    fn from(item: &'a BulkItem) -> Self {
        let index = &item.index;
        let id = &item.id;
        match &item.outcome {
            Ok(outcome) => {
                let status = match outcome {
                    WriteOutcome::Created => 201,
                    WriteOutcome::Updated | WriteOutcome::Deleted => 200,
                    WriteOutcome::Missing => 404,
                };
                Self {
                    index,
                    id,
                    status,
                    result: Some(outcome.label()),
                    error: None,
                }
            }
            Err(err) => {
                let info = err.status_and_type();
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
                Self {
                    index,
                    id,
                    status: info.status.as_u16(),
                    result: None,
                    error: Some(json!({"type":kind,"reason":reason})),
                }
            }
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct BulkItemResult {
    pub action: String,
    pub index: String,
    pub id: String,
    pub status: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<Value>,
}

// V1 and library callers use a flat item with owned strings.
impl From<BulkItem> for BulkItemResult {
    fn from(item: BulkItem) -> Self {
        let BulkDetailRef {
            status,
            result,
            error,
            ..
        } = BulkDetailRef::from(&item);
        Self {
            action: item.action.label().into(),
            index: item.index.to_string(),
            id: item.id,
            status,
            result: result.map(String::from),
            error,
        }
    }
}

impl ManagedIndex {
    /// Apply actions to this concrete index and return flat per-item results.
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
    /// Resolve the groups together and return flat results in request order.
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

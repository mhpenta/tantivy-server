use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};

use super::json::{DefaultJson, EsQuery, QueryValue};
use super::{index_selection, split_index_names, SharedState};
use crate::engine::analysis::Analysis;
use crate::engine::IndexSelection;
use crate::error::{AppError, Result};

#[derive(Deserialize)]
#[serde(untagged)]
enum Strings {
    One(String),
    Many(Vec<String>),
}

impl Strings {
    fn into_vec(self) -> Vec<String> {
        match self {
            Self::One(value) => vec![value],
            Self::Many(values) => values,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FieldParams {
    fields: Option<String>,
    #[serde(default)]
    include_unmapped: bool,
    filters: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FieldBody {
    fields: Option<Strings>,
}

pub(super) async fn field_caps(
    State(state): State<SharedState>,
    index: Option<Path<String>>,
    EsQuery(params): EsQuery<FieldParams>,
    DefaultJson(body): DefaultJson<FieldBody>,
) -> Result<Json<Value>> {
    let metadata = match params.filters.as_deref() {
        None => true,
        Some("-metadata") => false,
        Some(filter) => {
            return Err(AppError::IllegalArgument(format!(
                "unsupported field capabilities filter [{filter}]"
            )))
        }
    };
    let patterns = match (params.fields, body.fields) {
        (Some(_), Some(_)) => {
            return Err(AppError::IllegalArgument(
                "specify [fields] in the URL or request body, only once".into(),
            ))
        }
        (Some(csv), None) => csv.split(',').map(|s| s.trim().to_owned()).collect(),
        (None, Some(fields)) => fields.into_vec(),
        (None, None) => vec![],
    };
    if patterns.is_empty() || patterns.iter().any(String::is_empty) {
        return Err(AppError::RequestValidation("no fields specified".into()));
    }
    let names = index.map(|Path(i)| split_index_names(&i)).transpose()?;
    let selection = names
        .as_deref()
        .map_or(IndexSelection::All, index_selection);
    Ok(Json(
        state
            .engine
            .field_caps(selection, &patterns, params.include_unmapped, metadata)
            .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NoParams {}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AnalyzeBody {
    text: Option<Strings>,
    field: Option<String>,
    analyzer: Option<String>,
    normalizer: Option<String>,
    #[serde(default)]
    explain: bool,
}

pub(super) async fn analyze(
    State(state): State<SharedState>,
    index: Option<Path<String>>,
    EsQuery(_): EsQuery<NoParams>,
    DefaultJson(body): DefaultJson<AnalyzeBody>,
) -> Result<Json<Value>> {
    let text = body.text.map(Strings::into_vec).unwrap_or_default();
    if text.is_empty() {
        return Err(AppError::RequestValidation("text is missing".into()));
    }
    if body.explain {
        return Err(AppError::IllegalArgument(
            "_analyze does not support explain=true".into(),
        ));
    }
    let analysis = if let Some(Path(index)) = index {
        state
            .engine
            .get_index(&index)
            .await?
            .analysis(
                body.field.as_deref(),
                body.analyzer.as_deref(),
                body.normalizer.as_deref(),
            )
            .await?
    } else {
        if body.field.is_some() || body.normalizer.is_some() {
            return Err(AppError::IllegalArgument(
                "analysis by field or normalizer requires an index".into(),
            ));
        }
        Analysis::global(body.analyzer.as_deref())?
    };
    crate::blocking(move || analysis.tokens(&text).map(Json)).await
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
pub(super) struct ValidateParams {
    q: Option<String>,
    explain: bool,
    all_shards: bool,
    rewrite: bool,
}

fn invalid_query(error: String, explain: bool) -> Json<Value> {
    let mut response = json!({"valid":false});
    if explain {
        response["error"] = error.into();
    }
    Json(response)
}

pub(super) async fn validate(
    State(state): State<SharedState>,
    index: Option<Path<String>>,
    EsQuery(params): EsQuery<ValidateParams>,
    body: Bytes,
) -> Result<Json<Value>> {
    if params.rewrite {
        return Err(AppError::IllegalArgument(
            "query rewriting is unsupported, use explain=true".into(),
        ));
    }
    let query = if body.is_empty() {
        params
            .q
            .map(super::search::query_string)
            .unwrap_or_else(|| json!({"match_all":{}}))
    } else {
        if params.q.is_some() {
            return Err(AppError::IllegalArgument(
                "specify a query body or q, only once".into(),
            ));
        }
        // The validate API reports DSL parse failures in a successful HTTP
        // response. Use search's duplicate-key checks for the entire object.
        let mut body = match serde_json::from_slice::<QueryValue>(&body) {
            Ok(QueryValue(Value::Object(obj))) => obj,
            Ok(_) => {
                return Ok(invalid_query(
                    "expected a query object".into(),
                    params.explain,
                ))
            }
            Err(err) => return Ok(invalid_query(err.to_string(), params.explain)),
        };
        if let Some(key) = body.keys().find(|k| *k != "query") {
            return Ok(invalid_query(
                format!("request does not support [{key}]"),
                params.explain,
            ));
        }
        body.remove("query")
            .ok_or_else(|| AppError::RequestValidation("query cannot be null".into()))?
    };
    if query.as_object().is_none_or(|obj| obj.is_empty()) {
        return Ok(invalid_query(
            "expected a nonempty query clause".into(),
            params.explain,
        ));
    }

    let names = index.map(|Path(i)| split_index_names(&i)).transpose()?;
    let selection = names
        .as_deref()
        .map_or(IndexSelection::All, index_selection);
    match state
        .engine
        .validate_query(selection, query, params.explain, params.all_shards)
        .await
    {
        Ok(result) => Ok(Json(result)),
        Err(AppError::Invalid(message)) => Ok(invalid_query(message, params.explain)),
        Err(error) => Err(error),
    }
}

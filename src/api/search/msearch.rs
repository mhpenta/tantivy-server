//! Bounded NDJSON batches. Parsing the envelope before starting work keeps
//! incomplete pairs from accidentally running a default all-index search.
use std::io::{self, Write};
use std::time::Instant;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::header;
use axum::response::{IntoResponse, Response};
use futures_util::{stream, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{merge_search_body, EsSearchResponse};
use crate::api::{
    json::{EsQuery, QueryValue},
    ApiResult, SharedState,
};
use crate::engine::IndexSelection;
use crate::error::{AppError, Result};

const MAX_ITEMS: usize = 32;
const MAX_CONCURRENT: usize = 4;
const MAX_BYTES: usize = 32 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::api) struct Params {
    max_concurrent_searches: Option<usize>,
}

pub(in crate::api) async fn all(
    State(state): State<SharedState>,
    EsQuery(params): EsQuery<Params>,
    body: Bytes,
) -> ApiResult<Response> {
    batch(state, IndexSelection::All, params, body)
        .await
        .map_err(Into::into)
}
pub(in crate::api) async fn indexed(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    EsQuery(params): EsQuery<Params>,
    body: Bytes,
) -> ApiResult<Response> {
    let names = targets(&Value::String(index))?;
    batch(state, crate::api::index_selection(&names), params, body)
        .await
        .map_err(Into::into)
}

fn targets(value: &Value) -> Result<Vec<String>> {
    let mut names = Vec::<String>::new();
    let bad =
        || AppError::Invalid("msearch index requires a name or nonempty array of names".into());
    for item in value
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_else(|| std::slice::from_ref(value))
    {
        let raw = item.as_str().ok_or_else(bad)?;
        for part in raw.split(',') {
            if part.trim().is_empty() || names.len() >= 128 {
                return Err(bad());
            }
            if !names.iter().any(|name| name == part.trim()) {
                names.push(part.trim().to_owned());
            }
        }
    }
    if names.is_empty() {
        return Err(bad());
    }
    Ok(names)
}

fn pairs(body: &Bytes) -> Result<Vec<(Bytes, Bytes)>> {
    let raw = body
        .strip_suffix(b"\n")
        .ok_or_else(|| AppError::Invalid("msearch requires a final newline".into()))?;
    let mut lines = raw.split(|&b| b == b'\n');
    let mut pairs = vec![];
    while let Some(metadata) = lines.next() {
        if pairs.len() == MAX_ITEMS {
            return Err(AppError::Invalid(format!(
                "msearch accepts at most {MAX_ITEMS} searches"
            )));
        }
        let search = lines
            .next()
            .filter(|s| !s.trim_ascii().is_empty())
            .ok_or_else(|| AppError::Invalid("msearch requires header and body pairs".into()))?;
        pairs.push((body.slice_ref(metadata), body.slice_ref(search)));
    }
    Ok(pairs)
}

#[derive(Serialize)]
struct Success {
    status: u16,
    #[serde(flatten)]
    response: EsSearchResponse,
}

async fn item(
    state: &SharedState,
    default: IndexSelection<'_>,
    pair: (Bytes, Bytes),
) -> Result<Success> {
    let (metadata, body) = pair;
    let names = if metadata.trim_ascii().is_empty() {
        None
    } else {
        let QueryValue(Value::Object(header)) =
            serde_json::from_slice(&metadata).map_err(AppError::invalid_json)?
        else {
            return Err(AppError::Invalid("msearch header must be an object".into()));
        };
        if let Some(k) = header.keys().find(|k| *k != "index") {
            return Err(AppError::Invalid(format!(
                "unsupported msearch header '{k}'"
            )));
        }
        header.get("index").map(targets).transpose()?
    };
    let QueryValue(Value::Object(obj)) =
        serde_json::from_slice(&body).map_err(AppError::invalid_json)?
    else {
        return Err(AppError::Invalid("msearch body must be an object".into()));
    };
    if obj.contains_key("scroll") {
        return Err(AppError::Invalid("scroll is unsupported in msearch".into()));
    }
    let req = merge_search_body(Default::default(), obj)?;
    let selection = names
        .as_deref()
        .map_or(default, crate::api::index_selection);
    let response = state.engine.search(selection, req).await?;
    state.metrics.record_search(selection);
    Ok(Success {
        status: 200,
        response: response.into(),
    })
}

// Serialize in order and release each result before admitting another.
// Keep a single capped output buffer, including for large _source values.
struct Output(Vec<u8>);
impl Write for Output {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if self.0.len() + data.len() > MAX_BYTES {
            return Err(io::Error::other("msearch response limit"));
        }
        self.0.extend_from_slice(data);
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
fn overflow() -> AppError {
    AppError::PayloadTooLarge(
        "msearch response exceeds 32 MiB, reduce size or filter _source".into(),
    )
}

async fn batch(
    state: SharedState,
    default: IndexSelection<'_>,
    params: Params,
    body: Bytes,
) -> Result<Response> {
    let started = Instant::now();
    let concurrency = params
        .max_concurrent_searches
        .unwrap_or(MAX_CONCURRENT)
        .min(MAX_CONCURRENT);
    if concurrency == 0 {
        return Err(AppError::Invalid(
            "max_concurrent_searches must be positive".into(),
        ));
    }
    let mut pending = stream::iter(pairs(&body)?)
        .map(|pair| item(&state, default, pair))
        .buffered(concurrency);
    let mut out = Output(br#"{"responses":["#.to_vec());
    let mut first = true;
    while let Some(result) = pending.next().await {
        if !first {
            out.write_all(b",").map_err(|_| overflow())?;
        }
        first = false;
        match result {
            Ok(success) => serde_json::to_writer(&mut out, &success),
            Err(err) => serde_json::to_writer(&mut out, &crate::api::error::es_body(&err)),
        }
        .map_err(|err| {
            if err.is_io() {
                overflow()
            } else {
                AppError::Internal(err.to_string())
            }
        })?;
    }
    write!(out, "],\"took\":{}}}", started.elapsed().as_millis()).map_err(|_| overflow())?;
    Ok(([(header::CONTENT_TYPE, "application/json")], out.0).into_response())
}

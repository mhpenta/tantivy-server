use axum::body::Bytes;
use axum::extract::{rejection::JsonRejection, FromRequest, FromRequestParts, Query, Request};
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::de::{DeserializeOwned, Error, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::{map::Entry, Map, Value};

use super::ApiError;
use crate::error::AppError;

// Value normally keeps only the last occurrence of a key. A repeated bound
// can therefore widen a query before the compiler sees it. Decode the query
// tree once, checking keys during insertion, including inside bool arrays.
pub(super) struct QueryValue(pub Value);

impl<'de> Deserialize<'de> for QueryValue {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(QueryVisitor).map(Self)
    }
}

struct QueryVisitor;

impl<'de> Visitor<'de> for QueryVisitor {
    type Value = Value;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a JSON query value")
    }

    fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<Value, M::Error> {
        read_query_map(map, false).map(Value::Object)
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Value, S::Error> {
        let mut values = Vec::new();
        while let Some(QueryValue(value)) = seq.next_element()? {
            values.push(value);
        }
        Ok(Value::Array(values))
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_string<E>(self, v: String) -> Result<Value, E> {
        Ok(v.into())
    }
}

#[derive(Default)]
pub(super) struct SearchBody(pub Map<String, Value>);

impl<'de> Deserialize<'de> for SearchBody {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct BodyVisitor;
        impl<'de> Visitor<'de> for BodyVisitor {
            type Value = SearchBody;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON search body")
            }
            fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<SearchBody, M::Error> {
                read_query_map(map, true).map(SearchBody)
            }
        }
        d.deserialize_map(BodyVisitor)
    }
}

fn read_query_map<'de, M: MapAccess<'de>>(
    mut map: M,
    search_body: bool,
) -> Result<Map<String, Value>, M::Error> {
    let mut obj = Map::new();
    while let Some(key) = map.next_key::<String>()? {
        if search_body && !matches!(key.as_str(), "query" | "post_filter") {
            obj.insert(key, map.next_value()?);
            continue;
        }
        match obj.entry(key) {
            Entry::Occupied(e) => {
                return Err(M::Error::custom(format!(
                    "duplicate query key '{}'",
                    e.key()
                )))
            }
            Entry::Vacant(e) => {
                e.insert(map.next_value::<QueryValue>()?.0);
            }
        }
    }
    Ok(obj)
}

/// Keep invalid URL parameters in the same error envelope as invalid JSON.
pub(super) struct EsQuery<T>(pub(super) T);

impl<S: Send + Sync, T: DeserializeOwned> FromRequestParts<S> for EsQuery<T> {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, ApiError> {
        Query::try_from_uri(&parts.uri)
            .map(|Query(params)| Self(params))
            .map_err(|err| ApiError(AppError::Invalid(err.body_text())))
    }
}

// Serde also accepts positional arrays for structs. Require a JSON object,
// particularly for mutations such as delete-by-query.
pub(super) struct AppJson<T>(pub(super) T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for AppJson<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor<T>(std::marker::PhantomData<T>);
        impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for Visitor<T> {
            type Value = AppJson<T>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<M: serde::de::MapAccess<'de>>(
                self,
                map: M,
            ) -> Result<Self::Value, M::Error> {
                T::deserialize(serde::de::value::MapAccessDeserializer::new(map)).map(AppJson)
            }
        }
        deserializer.deserialize_map(Visitor(std::marker::PhantomData))
    }
}

/// Preserve Axum's JSON content type and size checks on document and alias routes.
pub(super) struct EsJson<T>(pub(super) T);

impl<S: Send + Sync, T: DeserializeOwned> FromRequest<S> for EsJson<T> {
    type Rejection = Response;

    async fn from_request(req: Request, state: &S) -> Result<Self, Response> {
        match Json::<AppJson<T>>::from_request(req, state).await {
            Ok(Json(AppJson(body))) => Ok(Self(body)),
            Err(e @ (JsonRejection::JsonDataError(_) | JsonRejection::JsonSyntaxError(_))) => {
                Err(ApiError(AppError::Invalid(e.body_text())).into_response())
            }
            Err(e) => Err(e.into_response()),
        }
    }
}

// Some routes also accept a JSON body without a Content-Type header.
async fn read_body<S: Send + Sync, T: DeserializeOwned>(
    req: Request,
    state: &S,
) -> Result<Option<AppJson<T>>, Response> {
    let bytes = Bytes::from_request(req, state)
        .await
        .map_err(IntoResponse::into_response)?;
    if bytes.is_empty() {
        return Ok(None);
    }
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|e| ApiError(AppError::invalid_json(e)).into_response())
}

impl<S: Send + Sync, T: DeserializeOwned> FromRequest<S> for AppJson<T> {
    type Rejection = Response;

    async fn from_request(req: Request, state: &S) -> Result<Self, Response> {
        read_body(req, state).await?.ok_or_else(|| {
            ApiError(AppError::Invalid("JSON body is required".into())).into_response()
        })
    }
}

/// Endpoints where an absent body has the same meaning as an empty object.
pub(super) struct DefaultJson<T>(pub(super) T);

impl<S: Send + Sync, T: DeserializeOwned + Default> FromRequest<S> for DefaultJson<T> {
    type Rejection = Response;

    async fn from_request(req: Request, state: &S) -> Result<Self, Response> {
        let body = read_body(req, state).await?;
        Ok(Self(body.map(|AppJson(value)| value).unwrap_or_default()))
    }
}

/// Request fields that accept either a single value or an array.
#[derive(serde::Deserialize)]
#[serde(untagged)]
pub(super) enum OneOrMany<T> {
    One(T),
    Many(Vec<T>),
}

impl<T> OneOrMany<T> {
    pub(super) fn into_vec(self) -> Vec<T> {
        match self {
            Self::One(value) => vec![value],
            Self::Many(values) => values,
        }
    }
}

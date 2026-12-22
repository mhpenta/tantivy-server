use axum::body::Bytes;
use axum::extract::{rejection::JsonRejection, FromRequest, FromRequestParts, Query, Request};
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{de::DeserializeOwned, Deserialize};

use crate::error::AppError;

/// Keep invalid URL parameters in the same error envelope as invalid JSON.
pub(super) struct EsQuery<T>(pub(super) T);

impl<S: Send + Sync, T: DeserializeOwned> FromRequestParts<S> for EsQuery<T> {
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, AppError> {
        Query::try_from_uri(&parts.uri)
            .map(|Query(params)| Self(params))
            .map_err(|err| AppError::Invalid(err.body_text()))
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
                Err(AppError::Invalid(e.body_text()).into_response())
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
        .map_err(|e| AppError::from(e).into_response())
}

impl<S: Send + Sync, T: DeserializeOwned> FromRequest<S> for AppJson<T> {
    type Rejection = Response;

    async fn from_request(req: Request, state: &S) -> Result<Self, Response> {
        read_body(req, state)
            .await?
            .ok_or_else(|| AppError::Invalid("JSON body is required".into()).into_response())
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

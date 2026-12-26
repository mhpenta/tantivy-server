//! One access policy and one request budget shared by all router clones.
use std::sync::Arc;
use std::time::Instant;

use axum::extract::{MatchedPath, Request, State};
use axum::http::{header, HeaderValue, Method};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use subtle::{Choice, ConstantTimeEq};
use tokio::sync::{Semaphore, SemaphorePermit};

use super::ApiError;
use crate::config::Config;
use crate::engine::ScrollAccess;
use crate::error::{AppError, Result};

pub(super) struct Access {
    keys: Option<Keys>,
    rate: Option<Mutex<Bucket>>,
    concurrent: Option<Semaphore>,
}

impl Access {
    pub(super) fn new(cfg: &Config) -> Self {
        let rate = cfg.server.requests_per_second;
        let concurrent = cfg.server.max_concurrent_requests;
        Self {
            keys: cfg.auth.enabled.then(|| Keys {
                admins: digests(&cfg.auth.api_keys),
                readers: digests(&cfg.auth.read_only_api_keys),
            }),
            rate: (rate > 0).then(|| Mutex::new(Bucket::new(rate, Instant::now()))),
            concurrent: (concurrent > 0).then(|| Semaphore::new(concurrent)),
        }
    }

    fn check(&self, req: &mut Request) -> Result<Option<SemaphorePermit<'_>>> {
        let access = match &self.keys {
            Some(keys) => keys.authorize(req)?,
            None => ScrollAccess::Unrestricted,
        };
        // Probes still require authorization, even when the shared budget is exhausted.
        if is_probe(req) {
            return Ok(None);
        }
        req.extensions_mut().insert(access);
        let permit = self
            .concurrent
            .as_ref()
            .map(Semaphore::try_acquire)
            .transpose()
            .map_err(|_| AppError::RequestLimit("concurrent request limit reached"))?;
        if let Some(rate) = &self.rate {
            let mut bucket = rate.lock();
            if !bucket.take(Instant::now()) {
                return Err(AppError::RequestLimit("request rate limit reached"));
            }
        }
        Ok(permit)
    }
}

pub(super) async fn admit(
    State(access): State<Arc<Access>>,
    mut req: Request,
    next: Next,
) -> Response {
    // Release on handler completion, timeout, panic or cancellation. Never queue.
    let _permit = match access.check(&mut req) {
        Ok(permit) => permit,
        Err(err @ AppError::RequestLimit(_)) => {
            let mut response = ApiError(err).into_response();
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
            return response;
        }
        Err(err) => return ApiError(err).into_response(),
    };
    next.run(req).await
}

struct Bucket {
    rate: f64,
    available: f64,
    last: Instant,
}

impl Bucket {
    fn new(rate: u32, now: Instant) -> Self {
        Self {
            rate: rate.into(),
            available: rate.into(),
            last: now,
        }
    }

    fn take(&mut self, now: Instant) -> bool {
        let refill = now.saturating_duration_since(self.last).as_secs_f64() * self.rate;
        self.last = self.last.max(now);
        self.available = (self.available + refill).min(self.rate);
        if self.available < 1.0 {
            return false;
        }
        self.available -= 1.0;
        true
    }
}

type Key = [u8; 32];

struct Keys {
    admins: Vec<Key>,
    readers: Vec<Key>,
}

fn digests(keys: &[String]) -> Vec<Key> {
    keys.iter()
        .map(|key| Sha256::digest(key.as_bytes()).into())
        .collect()
}

impl Keys {
    fn authorize(&self, req: &Request) -> Result<ScrollAccess> {
        let mut values = req.headers().get_all(header::AUTHORIZATION).iter();
        let token = values
            .next()
            .and_then(|v| v.to_str().ok())
            .and_then(|s| {
                s.strip_prefix("Bearer ")
                    .or_else(|| s.strip_prefix("ApiKey "))
            })
            .map(str::trim)
            .filter(|s| !s.is_empty() && values.next().is_none())
            .ok_or(AppError::Unauthorized)?;

        // Always scan both lists of fixed-size digests, independent of match position.
        let candidate: Key = Sha256::digest(token.as_bytes()).into();
        let matches = |keys: &[Key]| {
            keys.iter()
                .fold(Choice::from(0), |found, key| found | key.ct_eq(&candidate))
        };
        let admin = matches(&self.admins);
        let reader = matches(&self.readers);
        // Require exactly one role even for routers built without Config::validate.
        if !bool::from(admin ^ reader) {
            return Err(AppError::Unauthorized);
        }
        if bool::from(admin) {
            return Ok(ScrollAccess::Unrestricted);
        }
        if is_read(req) {
            Ok(ScrollAccess::Reader(candidate))
        } else {
            Err(AppError::Forbidden)
        }
    }
}

fn is_probe(req: &Request) -> bool {
    matches!(*req.method(), Method::GET | Method::HEAD)
        && matches!(
            req.extensions()
                .get::<MatchedPath>()
                .map(MatchedPath::as_str),
            Some("/_live" | "/_ready" | "/_health" | "/_metrics")
        )
}

// Match the router's template, never a user-provided suffix or the HTTP verb alone.
// New routes require admin access by default. Even GET /_disk_usage can flush writes.
fn is_read(req: &Request) -> bool {
    let Some(path) = req.extensions().get::<MatchedPath>() else {
        return false;
    };
    match path.as_str() {
        // The scroll manager checks ownership and reserves _all for administrators.
        "/_search/scroll" | "/_search/scroll/{scroll_id}" if req.method() == Method::DELETE => true,
        "/_search"
        | "/{index}/_search"
        | "/_search/scroll"
        | "/_msearch"
        | "/{index}/_msearch"
        | "/_count"
        | "/{index}/_count"
        | "/_field_caps"
        | "/{index}/_field_caps"
        | "/_analyze"
        | "/{index}/_analyze"
        | "/_validate/query"
        | "/{index}/_validate/query" => {
            matches!(*req.method(), Method::GET | Method::HEAD | Method::POST)
        }
        "/v1/search" => req.method() == Method::POST,
        "/"
        | "/_live"
        | "/_ready"
        | "/_health"
        | "/_metrics"
        | "/_cluster/health"
        | "/_cluster/health/{index}"
        | "/_nodes"
        | "/_cat/indices"
        | "/_stats"
        | "/{index}/_stats"
        | "/_alias"
        | "/_aliases"
        | "/_alias/{alias}"
        | "/{index}/_alias"
        | "/{index}/_aliases"
        | "/{index}/_alias/{alias}"
        | "/{index}/_aliases/{alias}"
        | "/{index}"
        | "/{index}/_doc/{*id}"
        | "/v1/indexes"
        | "/v1/indexes/{index}"
        | "/v1/indexes/{index}/documents/{*id}" => {
            matches!(*req.method(), Method::GET | Method::HEAD)
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn bucket_refills_continuously_but_never_exceeds_one_second_of_credit() {
        let start = Instant::now();
        let mut bucket = Bucket::new(2, start);
        assert!(bucket.take(start));
        assert!(bucket.take(start));
        assert!(!bucket.take(start + Duration::from_millis(250)));
        assert!(bucket.take(start + Duration::from_millis(500)));
        let later = start + Duration::from_secs(100);
        assert!(bucket.take(later));
        assert!(bucket.take(later));
        assert!(!bucket.take(start));
        assert!(!bucket.take(later));
    }

    #[test]
    fn ambiguous_role_fails_closed_even_without_config_validation() {
        let mut cfg = Config::default();
        cfg.auth.enabled = true;
        cfg.auth.api_keys.push("duplicate".into());
        cfg.auth.read_only_api_keys.push("duplicate".into());
        let access = Access::new(&cfg);
        let mut req = axum::http::Request::delete("/books")
            .header(header::AUTHORIZATION, "Bearer duplicate")
            .body(axum::body::Body::empty())
            .unwrap();
        assert!(matches!(
            access.check(&mut req),
            Err(AppError::Unauthorized)
        ));
    }
}

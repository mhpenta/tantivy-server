use std::backtrace::Backtrace;

use tracing_subscriber::EnvFilter;

use crate::config::LogFormat;

/// Response extension attached by `AppError` or panic recovery so the HTTP request
/// logging middleware records the internal error reason alongside request metadata.
#[derive(Clone, Debug)]
pub struct LoggedError(pub String);

/// Request extension carrying the resolved `X-Request-Id` across middleware layers.
#[derive(Clone, Debug)]
pub struct RequestId(pub String);

/// Initializes the global tracing subscriber. JSON logs use flat top-level
/// event fields, while text output is compact and disables ANSI escapes.
pub fn init(level: &str, format: LogFormat) {
    let filter = build_filter(level);
    if format == LogFormat::Text {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_ansi(false)
            .init();
    } else {
        tracing_subscriber::fmt()
            .json()
            .flatten_event(true)
            .with_current_span(false)
            .with_span_list(false)
            .with_env_filter(filter)
            .init();
    }
}

/// Builds a non-global subscriber writing to `writer` (useful for tests).
pub fn build_subscriber<W>(
    level: &str,
    format: LogFormat,
    writer: W,
) -> Box<dyn tracing::Subscriber + Send + Sync>
where
    W: for<'a> tracing_subscriber::fmt::writer::MakeWriter<'a> + Send + Sync + 'static,
{
    let filter = build_filter(level);
    if format == LogFormat::Text {
        Box::new(
            tracing_subscriber::fmt()
                .with_env_filter(filter)
                .with_ansi(false)
                .with_writer(writer)
                .finish(),
        )
    } else {
        Box::new(
            tracing_subscriber::fmt()
                .json()
                .flatten_event(true)
                .with_current_span(false)
                .with_span_list(false)
                .with_env_filter(filter)
                .with_writer(writer)
                .finish(),
        )
    }
}

fn build_filter(level: &str) -> EnvFilter {
    EnvFilter::try_new(level).unwrap_or_else(|_| EnvFilter::new("info"))
}

/// Installs a panic hook that emits structured `tracing::error!` records instead of
/// raw multi-line stderr text.
pub fn install_panic_hook() {
    std::panic::set_hook(Box::new(|info| {
        let payload = if let Some(s) = info.payload().downcast_ref::<&str>() {
            (*s).to_string()
        } else if let Some(s) = info.payload().downcast_ref::<String>() {
            s.clone()
        } else {
            "unknown panic payload".to_string()
        };
        let location = info
            .location()
            .map(|l| format!("{}:{}:{}", l.file(), l.line(), l.column()))
            .unwrap_or_else(|| "unknown".to_string());
        let backtrace = Backtrace::force_capture();
        tracing::error!(
            panic = %payload,
            location = %location,
            backtrace = %backtrace,
            "panic occurred"
        );
    }));
}

/// Returns `true` for high-frequency operational probe paths whose successful
/// responses should log at `DEBUG` rather than `INFO`.
pub fn is_quiet_path(path: &str) -> bool {
    matches!(path, "/_live" | "/_ready" | "/_health" | "/_metrics")
}

/// Best-effort extraction of the target index name from an ES or `/v1` request path.
pub fn extract_index_name(path: &str) -> Option<&str> {
    let mut parts = path.trim_start_matches('/').split('/');
    match parts.next()? {
        "" => None,
        "v1" => match parts.next()? {
            "indexes" => parts.next().filter(|s| !s.is_empty()),
            _ => None,
        },
        first if first.starts_with('_') => None,
        first => Some(first),
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::{Arc, Mutex};

    use serde_json::Value;
    use tracing_subscriber::fmt::writer::MakeWriter;

    use super::*;

    #[derive(Clone, Default)]
    struct BufWriter(Arc<Mutex<Vec<u8>>>);

    impl io::Write for BufWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for BufWriter {
        type Writer = BufWriter;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    #[test]
    fn json_logging_emits_flat_top_level_fields() {
        let buf = BufWriter::default();
        let sub = build_subscriber("info", LogFormat::Json, buf.clone());
        tracing::subscriber::with_default(sub, || {
            tracing::error!(
                request_id = "req-123",
                status = 500u16,
                error = "disk full",
                "http request"
            );
        });

        let raw = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        let line = raw.trim();
        let parsed: Value = serde_json::from_str(line).expect("valid json line");

        assert!(parsed.get("timestamp").and_then(Value::as_str).is_some());
        assert_eq!(parsed["level"], "ERROR");
        assert_eq!(parsed["message"], "http request");
        assert_eq!(parsed["request_id"], "req-123");
        assert_eq!(parsed["status"], 500);
        assert_eq!(parsed["error"], "disk full");
        // Must be flattened (no nested "fields" wrapper).
        assert!(parsed.get("fields").is_none());
    }

    #[test]
    fn text_logging_disables_ansi_and_includes_fields() {
        let buf = BufWriter::default();
        let sub = build_subscriber("info", LogFormat::Text, buf.clone());
        tracing::subscriber::with_default(sub, || {
            tracing::info!(addr = "0.0.0.0:9200", "tantivy-server listening");
        });

        let raw = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        assert!(
            !raw.contains('\x1b'),
            "unexpected ANSI escape in text log: {raw}"
        );
        assert!(raw.contains("tantivy-server listening"));
        assert!(raw.contains("0.0.0.0:9200"));
    }

    #[test]
    fn quiet_paths_and_index_extraction() {
        assert!(is_quiet_path("/_live"));
        assert!(is_quiet_path("/_ready"));
        assert!(is_quiet_path("/_health"));
        assert!(is_quiet_path("/_metrics"));
        assert!(!is_quiet_path("/_search"));
        assert!(!is_quiet_path("/docs/_search"));

        assert_eq!(extract_index_name("/"), None);
        assert_eq!(extract_index_name("/_search"), None);
        assert_eq!(extract_index_name("/_cluster/health"), None);
        assert_eq!(extract_index_name("/docs/_search"), Some("docs"));
        assert_eq!(extract_index_name("/docs/_doc/123"), Some("docs"));
        assert_eq!(
            extract_index_name("/v1/indexes/docs/documents/1"),
            Some("docs")
        );
        assert_eq!(extract_index_name("/v1/search"), None);
    }
}

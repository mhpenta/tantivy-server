use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use std::fmt::{self, Write};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;

use crate::engine::{IndexInfo, IndexSelection};

const HTTP_BUCKETS: [f64; 11] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];
const BACKUP_BUCKETS: [f64; 11] = [
    1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1200.0, 1800.0,
];

#[derive(Debug, Clone)]
struct HistogramData<const N: usize> {
    buckets: [u64; N],
    sum: f64,
    count: u64,
}

impl<const N: usize> HistogramData<N> {
    fn new() -> Self {
        Self {
            buckets: [0; N],
            sum: 0.0,
            count: 0,
        }
    }

    fn observe(&mut self, value: f64, bounds: &[f64; N]) {
        self.sum += value;
        self.count += 1;
        for (i, &b) in bounds.iter().enumerate() {
            if value <= b {
                self.buckets[i] += 1;
            }
        }
    }

    fn write(
        &self,
        out: &mut String,
        name: &str,
        labels: fmt::Arguments<'_>,
        bounds: &[f64; N],
    ) -> fmt::Result {
        for (bound, count) in bounds.iter().zip(&self.buckets) {
            writeln!(out, "{name}_bucket{{{labels},le=\"{bound}\"}} {count}")?;
        }
        writeln!(out, "{name}_bucket{{{labels},le=\"+Inf\"}} {}", self.count)?;
        writeln!(out, "{name}_sum{{{labels}}} {}", self.sum)?;
        writeln!(out, "{name}_count{{{labels}}} {}", self.count)
    }
}

// Scrape snapshots share immutable label text with the live counters.
type LabelMap<T> = BTreeMap<Arc<str>, T>;
type Counters = LabelMap<u64>;

fn increment(counters: &mut Counters, label: &str) {
    if let Some(count) = counters.get_mut(label) {
        *count += 1;
    } else {
        counters.insert(label.into(), 1);
    }
}

#[derive(Debug, Default, Clone)]
struct MetricsInner {
    http: LabelMap<LabelMap<RouteMetrics>>,
    index_ops: LabelMap<Counters>,
    searches: Counters,
    backup_runs: Counters,
    backup_latency: LabelMap<HistogramData<{ BACKUP_BUCKETS.len() }>>,
}

#[derive(Debug, Clone)]
struct RouteMetrics {
    requests: BTreeMap<u16, u64>,
    latency: HistogramData<{ HTTP_BUCKETS.len() }>,
}

/// Prometheus metrics collector for HTTP, index, search, and backup telemetry.
#[derive(Debug, Default)]
pub struct Metrics {
    inner: Mutex<MetricsInner>,
}

impl Metrics {
    /// Create an empty collector.
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a response status and latency using a route template as the label.
    pub fn observe_request(&self, method: &str, route: &str, status: u16, duration: Duration) {
        let method = normalize_method(method);
        let mut g = self.inner.lock();
        let routes = match g.http.get_mut(method) {
            Some(routes) => routes,
            None => g.http.entry(method.into()).or_default(),
        };
        let metrics = match routes.get_mut(route) {
            Some(metrics) => metrics,
            None => routes.entry(route.into()).or_insert_with(|| RouteMetrics {
                requests: BTreeMap::new(),
                latency: HistogramData::new(),
            }),
        };
        *metrics.requests.entry(status).or_default() += 1;
        metrics
            .latency
            .observe(duration.as_secs_f64(), &HTTP_BUCKETS);
    }

    /// Count one operation on an index.
    pub fn record_index_operation(&self, index: &str, operation: &str) {
        self.record_index_operations(index, operation, 1);
    }

    /// Add a batch of operations to an index counter.
    pub fn record_index_operations(&self, index: &str, operation: &str, count: u64) {
        if count == 0 {
            return;
        }
        self.record_index_operation_batch([(index, operation, count)]);
    }

    pub(crate) fn record_index_operation_batch<'a>(
        &self,
        entries: impl IntoIterator<Item = (&'a str, &'a str, u64)>,
    ) {
        let mut g = self.inner.lock();
        for (index, operation, count) in entries {
            if count == 0 {
                continue;
            }
            let operations = match g.index_ops.get_mut(index) {
                Some(operations) => operations,
                None => g.index_ops.entry(index.into()).or_default(),
            };
            if let Some(slot) = operations.get_mut(operation) {
                *slot += count;
            } else {
                operations.insert(operation.into(), count);
            }
        }
    }

    /// Count a search once per distinct requested name, or once for `_all`.
    pub fn record_search(&self, indexes: IndexSelection<'_>) {
        match indexes {
            IndexSelection::All => increment(&mut self.inner.lock().searches, "_all"),
            IndexSelection::One(index) => increment(&mut self.inner.lock().searches, index),
            IndexSelection::Names(indexes) => {
                let unique: HashSet<_> = indexes.iter().map(String::as_str).collect();
                let mut g = self.inner.lock();
                for index in unique {
                    increment(&mut g.searches, index);
                }
            }
        }
    }

    /// Record the outcome and duration of a backup attempt.
    pub fn record_backup(&self, status: &str, duration: Duration) {
        let secs = duration.as_secs_f64();
        let mut g = self.inner.lock();
        increment(&mut g.backup_runs, status);
        g.backup_latency
            .entry(status.into())
            .or_insert_with(HistogramData::new)
            .observe(secs, &BACKUP_BUCKETS);
    }

    /// Render Prometheus text exposition format (version 0.0.4).
    pub fn render_prometheus(&self, index_infos: &[IndexInfo], active_scrolls: usize) -> String {
        let snapshot = self.inner.lock().clone();
        let mut out = String::with_capacity(2048);
        // String's fmt::Write implementation is infallible.
        let _ = snapshot.write_prometheus(&mut out, index_infos, active_scrolls);
        out
    }
}

impl MetricsInner {
    fn write_prometheus(
        &self,
        out: &mut String,
        index_infos: &[IndexInfo],
        active_scrolls: usize,
    ) -> fmt::Result {
        out.push_str("# HELP tantivy_server_http_requests_total Total number of HTTP requests.\n");
        out.push_str("# TYPE tantivy_server_http_requests_total counter\n");
        let routes = || {
            self.http.iter().flat_map(|(method, routes)| {
                routes
                    .iter()
                    .map(move |(route, data)| (method, route, data))
            })
        };
        for (method, route, data) in routes() {
            let method = esc(method);
            let route = esc(route);
            for (status, count) in &data.requests {
                writeln!(
                    out,
                    "tantivy_server_http_requests_total{{method=\"{method}\",route=\"{route}\",status=\"{status}\"}} {count}"
                )?;
            }
        }

        out.push_str(
            "# HELP tantivy_server_http_request_duration_seconds HTTP request duration by route.\n",
        );
        out.push_str("# TYPE tantivy_server_http_request_duration_seconds histogram\n");
        for (method, route, data) in routes() {
            data.latency.write(
                out,
                "tantivy_server_http_request_duration_seconds",
                format_args!("method=\"{}\",route=\"{}\"", esc(method), esc(route)),
                &HTTP_BUCKETS,
            )?;
        }

        out.push_str("# HELP tantivy_server_index_operations_total Index operation counts by index and operation.\n");
        out.push_str("# TYPE tantivy_server_index_operations_total counter\n");
        for (index, operations) in &self.index_ops {
            let index = esc(index);
            for (operation, count) in operations {
                let operation = esc(operation);
                writeln!(
                    out,
                    "tantivy_server_index_operations_total{{index=\"{index}\",operation=\"{operation}\"}} {count}"
                )?;
            }
        }

        out.push_str("# HELP tantivy_server_search_total Successful search requests per searched index (_all for all open indexes).\n");
        out.push_str("# TYPE tantivy_server_search_total counter\n");
        for (idx, cnt) in &self.searches {
            writeln!(
                out,
                "tantivy_server_search_total{{index=\"{}\"}} {}",
                esc(idx),
                cnt
            )?;
        }

        out.push_str("# HELP tantivy_server_index_document_count Document count per index.\n");
        out.push_str("# TYPE tantivy_server_index_document_count gauge\n");
        for info in index_infos {
            writeln!(
                out,
                "tantivy_server_index_document_count{{index=\"{}\"}} {}",
                esc(&info.name),
                info.doc_count
            )?;
        }

        out.push_str("# HELP tantivy_server_index_disk_size_bytes Disk size per index.\n");
        out.push_str("# TYPE tantivy_server_index_disk_size_bytes gauge\n");
        for info in index_infos {
            writeln!(
                out,
                "tantivy_server_index_disk_size_bytes{{index=\"{}\"}} {}",
                esc(&info.name),
                info.disk_size_bytes
            )?;
        }

        out.push_str("# HELP tantivy_server_active_scrolls Currently active scroll contexts.\n");
        out.push_str("# TYPE tantivy_server_active_scrolls gauge\n");
        writeln!(out, "tantivy_server_active_scrolls {active_scrolls}")?;

        out.push_str("# HELP tantivy_server_backup_runs_total Backup runs by status.\n");
        out.push_str("# TYPE tantivy_server_backup_runs_total counter\n");
        for (st, cnt) in &self.backup_runs {
            writeln!(
                out,
                "tantivy_server_backup_runs_total{{status=\"{}\"}} {}",
                esc(st),
                cnt
            )?;
        }

        out.push_str("# HELP tantivy_server_backup_duration_seconds Backup duration by status.\n");
        out.push_str("# TYPE tantivy_server_backup_duration_seconds histogram\n");
        for (status, histogram) in &self.backup_latency {
            histogram.write(
                out,
                "tantivy_server_backup_duration_seconds",
                format_args!("status=\"{}\"", esc(status)),
                &BACKUP_BUCKETS,
            )?;
        }

        Ok(())
    }
}

fn normalize_method(m: &str) -> &str {
    match m {
        "GET" | "HEAD" | "POST" | "PUT" | "PATCH" | "DELETE" | "OPTIONS" | "CONNECT" | "TRACE" => m,
        _ => "OTHER",
    }
}

fn esc(s: &str) -> Cow<'_, str> {
    if !s.contains(['\\', '"', '\n']) {
        return Cow::Borrowed(s);
    }
    let mut escaped = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            _ => escaped.push(c),
        }
    }
    Cow::Owned(escaped)
}

#[cfg(test)]
mod tests {
    use super::{IndexSelection, Metrics};
    use std::time::Duration;

    #[test]
    fn scrape_escapes_labels_and_preserves_cumulative_histograms() {
        let metrics = Metrics::new();
        metrics.observe_request("GET", "/café\\\"\n", 200, Duration::from_millis(10));
        metrics.record_backup("ok", Duration::from_secs(2));
        metrics.record_backup("ok", Duration::from_secs(3));
        let text = metrics.render_prometheus(&[], 7);
        for expected in [
            r#"tantivy_server_http_requests_total{method="GET",route="/café\\\"\n",status="200"} 1"#,
            r#"tantivy_server_http_request_duration_seconds_bucket{method="GET",route="/café\\\"\n",le="0.01"} 1"#,
            r#"tantivy_server_backup_duration_seconds_bucket{status="ok",le="1"} 0"#,
            r#"tantivy_server_backup_duration_seconds_bucket{status="ok",le="2.5"} 1"#,
            r#"tantivy_server_backup_duration_seconds_bucket{status="ok",le="+Inf"} 2"#,
            r#"tantivy_server_backup_duration_seconds_sum{status="ok"} 5"#,
            r#"tantivy_server_backup_duration_seconds_count{status="ok"} 2"#,
            "tantivy_server_active_scrolls 7",
        ] {
            assert!(text.lines().any(|line| line == expected), "{expected}");
        }
    }

    #[test]
    fn index_operations_are_counted_and_sorted_by_index_then_operation() {
        let metrics = Metrics::new();
        metrics.record_index_operation("logs", "bulk_index");
        metrics.record_index_operation("docs", "delete");
        metrics.record_index_operation("docs", "bulk_index");
        metrics.record_index_operation("docs", "bulk_index");

        let output = metrics.render_prometheus(&[], 0);
        let counters: Vec<_> = output
            .lines()
            .filter(|line| line.starts_with("tantivy_server_index_operations_total{"))
            .collect();
        assert_eq!(
            counters,
            [
                r#"tantivy_server_index_operations_total{index="docs",operation="bulk_index"} 2"#,
                r#"tantivy_server_index_operations_total{index="docs",operation="delete"} 1"#,
                r#"tantivy_server_index_operations_total{index="logs",operation="bulk_index"} 1"#,
            ]
        );
    }

    #[test]
    fn search_counts_each_index_once_per_request() {
        let metrics = Metrics::new();
        let docs = ["docs".to_owned()];
        for _ in 0..2 {
            metrics.record_search(IndexSelection::All);
            metrics.record_search(IndexSelection::Names(&docs));
        }
        metrics.record_search(IndexSelection::Names(&[
            "docs".into(),
            "logs".into(),
            "docs".into(),
        ]));

        let output = metrics.render_prometheus(&[], 0);
        let counters: Vec<_> = output
            .lines()
            .filter(|line| line.starts_with("tantivy_server_search_total{"))
            .collect();
        assert_eq!(
            counters,
            [
                r#"tantivy_server_search_total{index="_all"} 2"#,
                r#"tantivy_server_search_total{index="docs"} 3"#,
                r#"tantivy_server_search_total{index="logs"} 1"#,
            ]
        );
    }
}

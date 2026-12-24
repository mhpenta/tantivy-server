use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use parking_lot::Mutex;

use crate::engine::index::IndexInfo;

const HTTP_BUCKETS: [f64; 11] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];
const BACKUP_BUCKETS: [f64; 11] = [
    1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1200.0, 1800.0,
];

#[derive(Debug, Default)]
struct HistogramData {
    buckets: Vec<u64>,
    sum: f64,
    count: u64,
}

impl HistogramData {
    fn new(num_buckets: usize) -> Self {
        Self {
            buckets: vec![0; num_buckets],
            sum: 0.0,
            count: 0,
        }
    }

    fn observe(&mut self, value: f64, bounds: &[f64]) {
        self.sum += value;
        self.count += 1;
        for (i, &b) in bounds.iter().enumerate() {
            if value <= b {
                self.buckets[i] += 1;
            }
        }
    }
}

type Counters = BTreeMap<String, u64>;

fn increment(counters: &mut Counters, label: &str) {
    if let Some(count) = counters.get_mut(label) {
        *count += 1;
    } else {
        counters.insert(label.to_owned(), 1);
    }
}

#[derive(Debug, Default)]
struct MetricsInner {
    http: BTreeMap<String, BTreeMap<String, RouteMetrics>>,
    index_ops: BTreeMap<String, Counters>,
    searches: Counters,
    backup_runs: Counters,
    backup_latency: BTreeMap<String, HistogramData>,
}

#[derive(Debug)]
struct RouteMetrics {
    requests: BTreeMap<u16, u64>,
    latency: HistogramData,
}

/// Prometheus metrics collector for HTTP, index, search, and backup telemetry.
#[derive(Debug, Default)]
pub struct Metrics {
    inner: Mutex<MetricsInner>,
}

impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn observe_request(&self, method: &str, route: &str, status: u16, duration: Duration) {
        let method = normalize_method(method);
        let mut g = self.inner.lock();
        let routes = match g.http.get_mut(method) {
            Some(routes) => routes,
            None => g.http.entry(method.to_owned()).or_default(),
        };
        let metrics = match routes.get_mut(route) {
            Some(metrics) => metrics,
            None => routes
                .entry(route.to_owned())
                .or_insert_with(|| RouteMetrics {
                    requests: BTreeMap::new(),
                    latency: HistogramData::new(HTTP_BUCKETS.len()),
                }),
        };
        *metrics.requests.entry(status).or_default() += 1;
        metrics
            .latency
            .observe(duration.as_secs_f64(), &HTTP_BUCKETS);
    }

    pub fn record_index_operation(&self, index: &str, operation: &str) {
        self.record_index_operations(index, operation, 1);
    }

    pub fn record_index_operations(&self, index: &str, operation: &str, count: u64) {
        if count == 0 {
            return;
        }
        let mut g = self.inner.lock();
        let operations = match g.index_ops.get_mut(index) {
            Some(operations) => operations,
            None => g.index_ops.entry(index.to_owned()).or_default(),
        };
        if let Some(slot) = operations.get_mut(operation) {
            *slot += count;
        } else {
            operations.insert(operation.to_owned(), count);
        }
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
                None => g.index_ops.entry(index.to_owned()).or_default(),
            };
            if let Some(slot) = operations.get_mut(operation) {
                *slot += count;
            } else {
                operations.insert(operation.to_owned(), count);
            }
        }
    }

    pub fn record_search(&self, indexes: &[String]) {
        match indexes {
            [] => increment(&mut self.inner.lock().searches, "_all"),
            [index] => increment(&mut self.inner.lock().searches, index),
            indexes => {
                let unique: HashSet<_> = indexes.iter().map(String::as_str).collect();
                let mut g = self.inner.lock();
                for index in unique {
                    increment(&mut g.searches, index);
                }
            }
        }
    }

    pub fn record_backup(&self, status: &str, duration: Duration) {
        let secs = duration.as_secs_f64();
        let mut g = self.inner.lock();
        increment(&mut g.backup_runs, status);
        g.backup_latency
            .entry(status.to_string())
            .or_insert_with(|| HistogramData::new(BACKUP_BUCKETS.len()))
            .observe(secs, &BACKUP_BUCKETS);
    }

    /// Render Prometheus text exposition format (version 0.0.4).
    pub fn render_prometheus(&self, index_infos: &[IndexInfo], active_scrolls: usize) -> String {
        let g = self.inner.lock();
        let mut out = String::with_capacity(2048);

        out.push_str("# HELP tantivy_server_http_requests_total Total number of HTTP requests.\n");
        out.push_str("# TYPE tantivy_server_http_requests_total counter\n");
        let routes = || {
            g.http.iter().flat_map(|(method, routes)| {
                routes
                    .iter()
                    .map(move |(route, data)| (method, route, data))
            })
        };
        for (m, r, data) in routes() {
            for (s, cnt) in &data.requests {
                out.push_str(&format!(
                "tantivy_server_http_requests_total{{method=\"{}\",route=\"{}\",status=\"{}\"}} {}\n",
                esc(m),
                esc(r),
                s,
                cnt
            ));
            }
        }

        out.push_str(
            "# HELP tantivy_server_http_request_duration_seconds HTTP request duration by route.\n",
        );
        out.push_str("# TYPE tantivy_server_http_request_duration_seconds histogram\n");
        for (m, r, data) in routes() {
            let h = &data.latency;
            let em = esc(m);
            let er = esc(r);
            for (i, &b) in HTTP_BUCKETS.iter().enumerate() {
                out.push_str(&format!(
                    "tantivy_server_http_request_duration_seconds_bucket{{method=\"{em}\",route=\"{er}\",le=\"{b}\"}} {}\n",
                    h.buckets[i]
                ));
            }
            out.push_str(&format!(
                "tantivy_server_http_request_duration_seconds_bucket{{method=\"{em}\",route=\"{er}\",le=\"+Inf\"}} {}\n",
                h.count
            ));
            out.push_str(&format!(
                "tantivy_server_http_request_duration_seconds_sum{{method=\"{em}\",route=\"{er}\"}} {}\n",
                h.sum
            ));
            out.push_str(&format!(
                "tantivy_server_http_request_duration_seconds_count{{method=\"{em}\",route=\"{er}\"}} {}\n",
                h.count
            ));
        }

        out.push_str("# HELP tantivy_server_index_operations_total Index operation counts by index and operation.\n");
        out.push_str("# TYPE tantivy_server_index_operations_total counter\n");
        for (index, operations) in &g.index_ops {
            let index = esc(index);
            for (operation, count) in operations {
                out.push_str(&format!(
                    "tantivy_server_index_operations_total{{index=\"{index}\",operation=\"{}\"}} {count}\n",
                    esc(operation)
                ));
            }
        }

        out.push_str("# HELP tantivy_server_search_total Successful search requests per searched index (_all for all open indexes).\n");
        out.push_str("# TYPE tantivy_server_search_total counter\n");
        for (idx, cnt) in &g.searches {
            out.push_str(&format!(
                "tantivy_server_search_total{{index=\"{}\"}} {}\n",
                esc(idx),
                cnt
            ));
        }

        out.push_str("# HELP tantivy_server_index_document_count Document count per index.\n");
        out.push_str("# TYPE tantivy_server_index_document_count gauge\n");
        for info in index_infos {
            out.push_str(&format!(
                "tantivy_server_index_document_count{{index=\"{}\"}} {}\n",
                esc(&info.name),
                info.doc_count
            ));
        }

        out.push_str("# HELP tantivy_server_index_disk_size_bytes Disk size per index.\n");
        out.push_str("# TYPE tantivy_server_index_disk_size_bytes gauge\n");
        for info in index_infos {
            out.push_str(&format!(
                "tantivy_server_index_disk_size_bytes{{index=\"{}\"}} {}\n",
                esc(&info.name),
                info.disk_size_bytes
            ));
        }

        out.push_str("# HELP tantivy_server_active_scrolls Currently active scroll contexts.\n");
        out.push_str("# TYPE tantivy_server_active_scrolls gauge\n");
        out.push_str(&format!("tantivy_server_active_scrolls {active_scrolls}\n"));

        out.push_str("# HELP tantivy_server_backup_runs_total Backup runs by status.\n");
        out.push_str("# TYPE tantivy_server_backup_runs_total counter\n");
        for (st, cnt) in &g.backup_runs {
            out.push_str(&format!(
                "tantivy_server_backup_runs_total{{status=\"{}\"}} {}\n",
                esc(st),
                cnt
            ));
        }

        out.push_str("# HELP tantivy_server_backup_duration_seconds Backup duration by status.\n");
        out.push_str("# TYPE tantivy_server_backup_duration_seconds histogram\n");
        for (st, h) in &g.backup_latency {
            let es = esc(st);
            for (i, &b) in BACKUP_BUCKETS.iter().enumerate() {
                out.push_str(&format!(
                    "tantivy_server_backup_duration_seconds_bucket{{status=\"{es}\",le=\"{b}\"}} {}\n",
                    h.buckets[i]
                ));
            }
            out.push_str(&format!(
                "tantivy_server_backup_duration_seconds_bucket{{status=\"{es}\",le=\"+Inf\"}} {}\n",
                h.count
            ));
            out.push_str(&format!(
                "tantivy_server_backup_duration_seconds_sum{{status=\"{es}\"}} {}\n",
                h.sum
            ));
            out.push_str(&format!(
                "tantivy_server_backup_duration_seconds_count{{status=\"{es}\"}} {}\n",
                h.count
            ));
        }

        out
    }
}

fn normalize_method(m: &str) -> &str {
    match m {
        "GET" | "HEAD" | "POST" | "PUT" | "PATCH" | "DELETE" | "OPTIONS" | "CONNECT" | "TRACE" => m,
        _ => "OTHER",
    }
}

fn esc(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::Metrics;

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
            metrics.record_search(&[]);
            metrics.record_search(&docs);
        }
        metrics.record_search(&["docs".into(), "logs".into(), "docs".into()]);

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

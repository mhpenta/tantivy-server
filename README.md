# tantivy-server

A single-binary, single-node search server written in Rust on top of [Tantivy](https://github.com/quickwit-oss/tantivy). It implements a practical subset of the Elasticsearch v8 HTTP API alongside a native `/v1` API, designed for fast full-text research, passage retrieval, and aggregations without JVM overhead or cluster management.

> Independent project; not affiliated with or endorsed by Quickwit or Elastic. Elasticsearch is a trademark of Elasticsearch B.V., used here only to describe API compatibility.

## Features

- **Indexes & writes:** Index lifecycle, unfiltered aliases, document CRUD and partial updates, `_bulk` with full JSON validation and group commits, `_delete_by_query` (with optional `max_docs`), index-time sorting (`index.sort`), `_forcemerge`, and `_disk_usage`.
- **Search & Query DSL:** `_search`, `_msearch` (NDJSON batches up to 32 queries), and `_count` supporting `match`, `multi_match`, `match_phrase`, `match_phrase_prefix`, `query_string`, `term`/`terms`, `prefix`, `wildcard`, `exists`, `ids`, `range` (with date math), `bool` (`minimum_should_match`), [`dis_max`](docs/architecture.md#ranking-alternatives-with-dis_max) (`tie_breaker`), `function_score`, `post_filter`, `more_like_this`, named queries (`_name` / `matched_queries`), and nested positional `intervals`.
- **Results & pagination:** Multi-field sorting with pre-sorted top-K early termination, `from`/`size`, `search_after`, `scroll`, field `collapse` with `inner_hits`, `_source` filtering, and rarity-weighted passage highlighting.
- **Aggregations:** `terms`, `cardinality`, `histogram`, DST-aware `date_histogram`, `range`, `date_range`, `filter`, `filters`, `composite`, `significant_text`, `top_hits`, and numeric metrics (`min`, `max`, `avg`, `sum`, `stats`, `value_count`).
- **Diagnostics:** `_field_caps`, `_analyze` (mapped pipelines and UTF-16 offsets), and `_validate/query`.
- **Access and transport** include read-only and administrative keys, global request limits, CORS, gzip, and HTTPS with supplied certificates or automatic Let's Encrypt renewal.
- **Operations** include scheduled snapshots and staged restore (local, GCS, S3), liveness/readiness probes (`/_live`, `/_ready`), and Prometheus metrics (`/_metrics`).

See the [changelog](CHANGELOG.md) for release and upgrade notes, and the [architecture guide](docs/architecture.md) for API details, query semantics, and limits.

## Quick Start

```bash
cargo build --release
cp config.example.yaml config.yaml
./target/release/tantivy-server --config config.yaml
```

The server listens on `127.0.0.1:9200` by default. Create an index, index a document, and search:

```bash
curl -X PUT localhost:9200/books -H 'Content-Type: application/json' -d '{
  "mappings": {
    "properties": {
      "title": { "type": "text" },
      "year": { "type": "integer" }
    }
  }
}'

curl -X PUT 'localhost:9200/books/_doc/1?refresh=true' -H 'Content-Type: application/json' -d '{
  "title": "The Rust Programming Language",
  "year": 2018
}'

curl localhost:9200/books/_search -H 'Content-Type: application/json' -d '{
  "query": { "match": { "title": "rust" } }
}'
```

Define mappings for fields you want to search or aggregate by value. Unmapped fields remain in `_source` and can still be tested with `exists`.

## Embed the engine

This Cargo workspace builds a standalone search engine and a server that uses it. For a new adapter or embedded application, depend directly on the [engine](crates/engine). Adjust the path to this checkout.

```toml
[dependencies]
tantivy-server-engine = { path = "../tantivycloud/crates/engine", version = "0.2" }
```

Open `tantivy_server_engine::Engine` inside a Tokio runtime. Cloning the handle is cheap. Call `shutdown().await` when the application is finished with all clones. The [adapter test](crates/engine/tests/adapter.rs) shows typed writes, highlighted results and reader-scoped scrolls.

Create a mapped index once, then build searches directly in Rust. The [typed search tests](crates/engine/tests/typed_search.rs) also show grouping, nested aggregations and error handling.

```rust
use tantivy_server_engine::{
    aggregation::Stats, Aggregation, CreateIndexRequest, FieldMapping, HighlightRequest,
    IndexSelection, Mapping, Query, SearchRequest,
};

let fields = Mapping::new()
    .field("title", FieldMapping::text())
    .field("year", FieldMapping::long());
let books = CreateIndexRequest::default().with_mapping(fields);
engine.create_index("books", books).await?;

// After indexing books and refreshing the reader
let query = Query::boolean()
    .must(Query::matches("title", "rust"))
    .filter(Query::range("year", 2018..));
let request = SearchRequest::new(query)
    .with_size(5)
    .with_aggregation("years", Aggregation::stats("year"))
    .with_highlight(HighlightRequest::new("title"));
let response = engine.search(IndexSelection::One("books"), request).await?;
let years: Option<Stats> = response.aggregation("years")?;
```

For an owned type that implements `serde::Deserialize`, use `engine.search_typed::<Book>(selection, request)` or `index.get_document_typed::<Book>("1")`. Each call chooses its own document type. The existing JSON methods and HTTP responses keep their original formats. See [typed document retrieval](docs/architecture.md#typed-document-retrieval).

Existing applications can keep the root package, their `tantivy_server::engine` imports and the [Elasticsearch compatibility methods](docs/architecture.md#rust-library-api). Disable the root's default `server` feature to leave out the executable, Axum, TLS and backup jobs.

```toml
[dependencies]
tantivy-server = { path = "../tantivycloud", version = "0.2", default-features = false }
```

Version 0.2 replaces public `SearchRequest` fields with builders. See [migrating embedded searches](docs/architecture.md#migrating-embedded-searches-to-02) for cursors, counts, deletes and raw JSON clauses.

## Configuration

[config.example.yaml](config.example.yaml) documents the full YAML schema and defaults. Unset environment variables leave those settings unchanged. If a text override contains invalid Unicode, startup fails with an error naming the variable. Data and TLS paths accept native filesystem paths.

| Variable | Setting |
|---|---|
| `TANTIVY_SERVER_CONFIG` | Config file path (when `--config` is omitted) |
| `TANTIVY_SERVER_HOST`, `TANTIVY_SERVER_PORT` | `server.host`, `server.port` |
| `TANTIVY_SERVER_REQUEST_TIMEOUT_SECS` | `server.request_timeout_secs` |
| `TANTIVY_SERVER_REQUESTS_PER_SECOND`, `TANTIVY_SERVER_MAX_CONCURRENT_REQUESTS` | `server.requests_per_second`, `server.max_concurrent_requests` |
| `TANTIVY_SERVER_TLS_MODE` | `tls.mode` (`off`, `manual`, `acme`) |
| `TANTIVY_SERVER_TLS_CERT_PATH`, `TANTIVY_SERVER_TLS_KEY_PATH`, `TANTIVY_SERVER_TLS_RELOAD_INTERVAL_SECS` | Manual HTTPS certificate chain, private key and reload interval |
| `TANTIVY_SERVER_TLS_DOMAIN`, `TANTIVY_SERVER_TLS_EMAIL`, `TANTIVY_SERVER_TLS_CACHE_DIR`, `TANTIVY_SERVER_TLS_STAGING` | ACME domain, contact, persistent cache and staging flag |
| `TANTIVY_SERVER_DATA_DIR`, `TANTIVY_SERVER_DATA_REQUIRED_FILE` | `data.dir`, `data.required_file` |
| `TANTIVY_SERVER_AUTH_ENABLED`, `TANTIVY_SERVER_AUTH_API_KEYS` | `auth.enabled`, `auth.api_keys` (comma-separated) |
| `TANTIVY_SERVER_AUTH_READ_ONLY_API_KEYS` | `auth.read_only_api_keys` (comma-separated) |
| `TANTIVY_SERVER_WRITER_HEAP_MB`, `TANTIVY_SERVER_WRITER_NUM_THREADS`, `TANTIVY_SERVER_WRITER_COMMIT_INTERVAL_MS` | `writer.*` |
| `TANTIVY_SERVER_LOGGING_LEVEL`, `TANTIVY_SERVER_LOGGING_FORMAT` | `logging.level`, `logging.format` |

### API keys

The default listener is plain HTTP on `127.0.0.1:9200` with authentication disabled. **Enable authentication before allowing remote access**, including through a proxy. HTTPS alone gives every reachable client full access if authentication is disabled.

Set `auth.enabled: true` and supply at least one key across the two lists. Generate each key separately with `openssl rand -hex 32` and store it in a secret manager. Both roles accept `Authorization: Bearer <key>` and `Authorization: ApiKey <key>`.

| Setting | Permissions |
|---|---|
| `auth.api_keys` (also accepts `admin_api_keys` in YAML) | Full administrative access. Existing keys retain their permissions. |
| `auth.read_only_api_keys` | Search, multi-search, scrolls, counts, diagnostics, document reads, index and alias metadata, health, stats and metrics across **all indexes**. |

The server rejects a key assigned to both roles. It returns `401` for invalid or missing credentials and `403` for insufficient permissions. Writes, index administration, snapshots and `_disk_usage` require an administrator. Even a GET to `_disk_usage` can request a flush.

A read-only key can continue or clear only the scrolls it created. Pass specific IDs to `DELETE /_search/scroll` in the body or to `DELETE /_search/scroll/{scroll_id}` in the path. A request containing another key’s scroll fails with `403` before any IDs are cleared. Administrators can manage all scrolls and clear `_all`. Close scrolls promptly to release the shared capacity of 64 active contexts.

Keep keys out of public client code. For cross-origin browser requests, configure exact origins in `cors.allowed_origins`.

### HTTP and HTTPS

Choose `tls.mode` in YAML or set `TANTIVY_SERVER_TLS_MODE`. Environment variables override YAML before validation. Switching modes discards the previous mode’s YAML settings. Environment variables for a different TLS mode cause a startup error. Each mode uses the same `server.host`, `server.port`, API routes and access controls.

**Plain HTTP** is the default (`tls: {mode: off}`). Use it locally, through an SSH tunnel, or behind a TLS proxy. With a same-host proxy keep the backend on loopback and forward to `127.0.0.1:9200`.

**Supplied certificates** use a PEM chain (leaf first) and matching unencrypted PEM private key. Invalid or missing files prevent startup. The server checks both files every 30 seconds by default. A valid replacement takes effect on new connections. A failed reload leaves the previous pair in service. Your certificate provider handles renewals.

```yaml
tls:
  mode: manual
  cert_path: /etc/tantivy/fullchain.pem
  key_path: /etc/tantivy/privkey.pem
  reload_interval_secs: 30
```

**Automatic HTTPS** uses [Let's Encrypt TLS-ALPN-01](https://letsencrypt.org/docs/challenge-types/#tls-alpn-01). Point one DNS hostname at this server and allow outbound HTTPS. For the example below, supply API keys via the environment and forward public TCP port 443 to 8443 without terminating TLS upstream. You can also set `server.port: 443` if the process can bind that port directly.

```yaml
server:
  host: "0.0.0.0"
  port: 8443
auth:
  enabled: true
tls:
  mode: acme
  domain: search.example.com
  email: ops@example.com
  cache_dir: ./data/acme
  staging: true
```

Replace the example domain and optional email. Test with `staging: true` first. Staging certificates are untrusted. Set `staging: false` (the default) and restart to obtain a publicly trusted certificate. Enabling ACME registers an account and agrees to the [Let's Encrypt subscriber agreement](https://letsencrypt.org/repository/). The server handles issuance and renewal. Persist the private cache across restarts, separate from index data. It holds account and certificate keys. On Unix the server creates it with mode `0700` and refuses to use a directory accessible to the group or others. For an existing dedicated cache, use `chmod 700` on that directory. The first HTTPS requests can fail until issuance succeeds. Check the server logs for ACME events. Neither TLS mode falls back to HTTP.

### Request limits

Both settings default to zero (unlimited). For example, set `server.requests_per_second: 100` for a continuously refilled bucket holding up to 100 requests and `server.max_concurrent_requests: 16` for up to 16 simultaneous handlers. Both APIs share these budgets across keys and connections, including long-running maintenance routes. Failed authorization and CORS preflights do not consume the budget.

GET and HEAD requests to `/_live`, `/_ready`, `/_health` and `/_metrics` bypass both limits so monitoring continues during overload. When authentication is enabled, these endpoints still require a valid key.

Excess requests get `429` with `Retry-After: 1` immediately. A batch counts as one request. A concurrency slot covers request handling through response creation and is released on timeout or cancellation. Background work and response transmission can continue after that.

## Development

Local development and CI use the Rust, rustfmt and Clippy versions pinned in [rust-toolchain.toml](rust-toolchain.toml). Update that file to upgrade them together. The minimum supported Rust version is declared separately in [Cargo.toml](Cargo.toml).

```bash
rustup toolchain install
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo test --locked -p tantivy-server-engine --no-default-features
cargo test --locked -p tantivy-server --no-default-features
```

The default suite checks concurrent search results and cache reuse. On a quiet multicore machine, run the throughput and latency checks separately.

```bash
cargo test --locked --release -p tantivy-server-engine --lib benchmark_concurrent_mixed_workload -- --ignored --nocapture
```

For repeatable embedded-engine comparisons, run the latency and allocation benchmarks separately on a quiet machine.

```bash
cargo bench --locked -p tantivy-server-engine --bench search
cargo bench --locked -p tantivy-server-engine --bench search_alloc
```

Both commands build temporary indexes and warm the [same workloads](crates/engine/benches/support/mod.rs). They cover full, hidden and filtered source highlighting, multi-index pagination, ID retrieval, count thresholds, two sorted scroll pages with cleanup, and collapse with inner hits. The timing benchmark reports mean nanoseconds per operation and four-client throughput in queries per second. The allocation benchmark counts process-wide calls and requested bytes per operation, including reallocations and background work. It does not measure peak memory.

For before-and-after comparisons, use the same harness and locked dependencies on both versions. Alternate run order and compare medians over several pairs. The fixture exercises the public engine API locally and excludes HTTP overhead.

## License

[Apache License 2.0](LICENSE)

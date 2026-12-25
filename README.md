# tantivy-server

A single-binary, single-node search server written in Rust on top of [Tantivy](https://github.com/quickwit-oss/tantivy). It implements a practical subset of the Elasticsearch v8 HTTP API alongside a native `/v1` API, designed for fast full-text research, passage retrieval, and aggregations without JVM overhead or cluster management.

> Independent project; not affiliated with or endorsed by Quickwit or Elastic. Elasticsearch is a trademark of Elasticsearch B.V., used here only to describe API compatibility.

## Features

- **Indexes & writes:** Index lifecycle, unfiltered aliases, document CRUD and partial updates, `_bulk` with full JSON validation and group commits, `_delete_by_query` (with optional `max_docs`), index-time sorting (`index.sort`), `_forcemerge`, and `_disk_usage`.
- **Search & Query DSL:** `_search`, `_msearch` (NDJSON batches up to 32 queries), and `_count` supporting `match`, `multi_match`, `match_phrase`, `match_phrase_prefix`, `query_string`, `term`/`terms`, `prefix`, `wildcard`, `exists`, `ids`, `range` (with date math), `bool` (`minimum_should_match`), [`dis_max`](docs/architecture.md#ranking-alternatives-with-dis_max) (`tie_breaker`), `function_score`, `post_filter`, `more_like_this`, named queries (`_name` / `matched_queries`), and nested positional `intervals`.
- **Results & pagination:** Multi-field sorting with pre-sorted top-K early termination, `from`/`size`, `search_after`, `scroll`, field `collapse` with `inner_hits`, `_source` filtering, and rarity-weighted passage highlighting.
- **Aggregations:** `terms`, `cardinality`, `histogram`, DST-aware `date_histogram`, `range`, `date_range`, `filter`, `filters`, `composite`, `significant_text`, `top_hits`, and numeric metrics (`min`, `max`, `avg`, `sum`, `stats`, `value_count`).
- **Diagnostics:** `_field_caps`, `_analyze` (mapped pipelines and UTF-16 offsets), and `_validate/query`.
- **Operations:** API key and Bearer auth, CORS, gzip, scheduled snapshots and staged restore (local, GCS, S3), liveness/readiness probes (`/_live`, `/_ready`), and Prometheus metrics (`/_metrics`).

For API details, query semantics, and limits, see [docs/architecture.md](docs/architecture.md).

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

## Configuration

[config.example.yaml](config.example.yaml) documents the full YAML schema and defaults. Common environment overrides:

| Variable | Setting |
|---|---|
| `TANTIVY_SERVER_CONFIG` | Config file path (when `--config` is omitted) |
| `TANTIVY_SERVER_HOST`, `TANTIVY_SERVER_PORT` | `server.host`, `server.port` |
| `TANTIVY_SERVER_REQUEST_TIMEOUT_SECS` | `server.request_timeout_secs` |
| `TANTIVY_SERVER_DATA_DIR`, `TANTIVY_SERVER_DATA_REQUIRED_FILE` | `data.dir`, `data.required_file` |
| `TANTIVY_SERVER_AUTH_ENABLED`, `TANTIVY_SERVER_AUTH_API_KEYS` | `auth.enabled`, `auth.api_keys` (comma-separated) |
| `TANTIVY_SERVER_WRITER_HEAP_MB`, `TANTIVY_SERVER_WRITER_NUM_THREADS`, `TANTIVY_SERVER_WRITER_COMMIT_INTERVAL_MS` | `writer.*` |
| `TANTIVY_SERVER_LOGGING_LEVEL`, `TANTIVY_SERVER_LOGGING_FORMAT` | `logging.level`, `logging.format` |

### Exposing the Server

The server binds to `127.0.0.1` with authentication disabled by default and logs a warning if bound to a non-loopback address without auth. Before accepting remote traffic, enable authentication and place the server behind a TLS-terminating reverse proxy:

```bash
export TANTIVY_SERVER_AUTH_ENABLED=true
export TANTIVY_SERVER_AUTH_API_KEYS="$(openssl rand -hex 32)"
TANTIVY_SERVER_HOST=0.0.0.0 ./target/release/tantivy-server --config config.yaml
```

Clients authenticate with `Authorization: Bearer <key>` or `Authorization: ApiKey <key>`. To allow browser cross-origin reads, list exact origins in `cors.allowed_origins` (empty denies all cross-origin reads).

## Development

```bash
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

The default suite checks concurrent search results and cache reuse. On a quiet multicore machine, run the throughput and latency checks separately.

```bash
cargo test --locked --release --lib benchmark_concurrent_mixed_workload -- --ignored --nocapture
```

## License

[Apache License 2.0](LICENSE)

# tantivy-server

A single-binary, single-node search server written in Rust on top of [Tantivy](https://github.com/quickwit-oss/tantivy). It exposes a subset of the Elasticsearch v8 HTTP API alongside a native `/v1` API.

> Independent project; not affiliated with, or endorsed by, Quickwit or Elastic. Elasticsearch is a trademark of Elasticsearch B.V., used here only to describe API compatibility.

## What It Supports

- **Indexes & writes:** Index lifecycle, unfiltered aliases, document CRUD, `_bulk`, and `_delete_by_query` (with optional `max_docs`). Concurrent writes per index are batched into group commits.
- **Queries:** `_search` and `_count` with full-text, phrase, prefix, wildcard, range, `bool`, `query_string`, `function_score`, `post_filter`, and positional `intervals`.
- **Results & pagination:** Multi-field sorting, `from`/`size`, `search_after`, `scroll`, field `collapse` with `inner_hits`, `_source` filtering, and passage highlighting.
- **Aggregations:** `terms`, `cardinality`, `histogram`, `date_histogram`, `range`, `filter`, `top_hits`, and numeric metrics.
- **Operations:** API key and Bearer auth, CORS, gzip, health checks (`/_live`, `/_ready`), and Prometheus metrics (`/_metrics`).

See [API compatibility and limits](docs/architecture.md#api-compatibility-and-limits) and [Elasticsearch client identification](docs/architecture.md#elasticsearch-client-identification). If you already run the server, review the [upgrade notes](CHANGELOG.md#upgrade-notes).

## Quick Start

```bash
cargo build --release
cp config.example.yaml config.yaml
./target/release/tantivy-server --config config.yaml
```

The server listens on `127.0.0.1:9200`. In another terminal, create an index, add a document, and search for it:

```bash
curl -X PUT localhost:9200/books -H 'Content-Type: application/json' -d '{
  "mappings": {"properties": {"title": {"type": "text"}, "year": {"type": "integer"}}}
}'

curl -X PUT 'localhost:9200/books/_doc/1?refresh=true' -H 'Content-Type: application/json' -d '{
  "title": "The Rust Programming Language", "year": 2018
}'

curl localhost:9200/books/_search -H 'Content-Type: application/json' -d '{
  "query": {"match": {"title": "rust"}}
}'
```

Define mappings for fields you want to search by value. Unmapped fields stay in `_source`, and an `exists` query can still match their paths.

## Configuration

[config.example.yaml](config.example.yaml) lists the main settings and their defaults. These environment variables override the file:

| Variable | Setting |
|---|---|
| `TANTIVY_SERVER_CONFIG` | Config file path, if `--config` is not given |
| `TANTIVY_SERVER_HOST`, `TANTIVY_SERVER_PORT` | `server.host`, `server.port` |
| `TANTIVY_SERVER_REQUEST_TIMEOUT_SECS` | `server.request_timeout_secs` |
| `TANTIVY_SERVER_DATA_DIR`, `TANTIVY_SERVER_DATA_REQUIRED_FILE` | `data.dir`, `data.required_file` |
| `TANTIVY_SERVER_AUTH_ENABLED`, `TANTIVY_SERVER_AUTH_API_KEYS` | `auth.enabled`, `auth.api_keys` (comma-separated) |
| `TANTIVY_SERVER_WRITER_HEAP_MB`, `TANTIVY_SERVER_WRITER_NUM_THREADS`, `TANTIVY_SERVER_WRITER_COMMIT_INTERVAL_MS` | `writer.*` |
| `TANTIVY_SERVER_LOGGING_LEVEL`, `TANTIVY_SERVER_LOGGING_FORMAT` | `logging.level`, `logging.format` |

### Exposing the server

The default bind address is `127.0.0.1`. Authentication is a separate setting and defaults to off. The server logs a warning if you bind to a non-loopback address without authentication. Enable authentication before accepting remote connections.

```bash
export TANTIVY_SERVER_AUTH_ENABLED=true
export TANTIVY_SERVER_AUTH_API_KEYS="$(openssl rand -hex 32)"
TANTIVY_SERVER_HOST=0.0.0.0 ./target/release/tantivy-server --config config.yaml
```

Clients send the key as `Authorization: Bearer <key>` or `Authorization: ApiKey <key>`. The server does not terminate TLS, so put it behind a reverse proxy on untrusted networks.

To let a browser application on another origin read responses, add its exact origin to `cors.allowed_origins`. An empty list allows no cross-origin reads. CORS does not prevent all writes, so use authentication to control access.

## Testing

```bash
cargo test
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for the other checks CI runs, and [SECURITY.md](SECURITY.md) to report a vulnerability.

## License

[Apache License 2.0](LICENSE)

# tantivy-server

A single-binary, single-node search server written in Rust on top of [Tantivy](https://github.com/quickwit-oss/tantivy). It exposes a subset of the Elasticsearch v8 HTTP API alongside a native `/v1` API.

> Independent project; not affiliated with Quickwit or Elastic.

## What It Supports

- **Indexes & writes:** Index lifecycle, unfiltered aliases, document CRUD, `_bulk`, and `_delete_by_query` (with optional `max_docs`). Concurrent writes per index are batched into group commits.
- **Queries:** `_search` and `_count` with full-text, phrase, prefix, wildcard, range, `bool`, `query_string`, `function_score`, `post_filter`, and positional `intervals`.
- **Results & pagination:** Multi-field sorting, `from`/`size`, `search_after`, `scroll`, field `collapse` with `inner_hits`, `_source` filtering, and passage highlighting.
- **Aggregations:** `terms`, `cardinality`, `histogram`, `date_histogram`, `range`, `filter`, `top_hits`, and numeric metrics.
- **Operations:** API key and Bearer auth, CORS, gzip, health checks (`/_live`, `/_ready`), and Prometheus metrics (`/_metrics`).

See [API compatibility and limits](docs/architecture.md#api-compatibility-and-limits) for full details, including [upgrade notes for older aliases](docs/architecture.md#aliases-and-delete-by-query).

## Quick Start

```bash
cargo build --release
cp config.example.yaml config.yaml
TANTIVY_SERVER_HOST=127.0.0.1 ./target/release/tantivy-server --config config.yaml
```

By default, [config.example.yaml](config.example.yaml) listens on port `9200` with auth disabled; setting `TANTIVY_SERVER_HOST=127.0.0.1` keeps it bound to localhost. See [src/config.rs](src/config.rs) for supported environment variable overrides.

## Testing

```bash
cargo test
```

## License

[Apache License 2.0](LICENSE)

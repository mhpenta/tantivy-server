# tantivy-server

A single-binary, single-node Elasticsearch v8-compatible HTTP search server built in Rust on [Tantivy](https://github.com/quickwit-oss/tantivy).

> Unofficial project built on Tantivy; not affiliated with Quickwit or Elastic.

## Features

- **Elasticsearch v8 HTTP API** — Index management, aliases, CRUD, `_bulk`, `_search`, `_msearch`, `_count`, `_delete_by_query`, scroll, and a native `/v1` API.
- **Search & Query DSL** — Full-text, phrase, prefix, wildcard, range, `bool`, `query_string`, `function_score`, and positional `intervals`.
- **Sorting, pagination & highlighting** — Multi-field sort, `from`/`size`, `search_after`, `scroll`, field `collapse` with `inner_hits`, and boundary-aware highlighting.
- **Aggregations** — `terms`, `cardinality`, `histogram`, `date_histogram`, `range`, `filter`, `top_hits`, and numeric metrics.
- **High-throughput indexing** — Async group-commit writers coalesce concurrent writes per index.
- **Snapshots & operations** — Incremental snapshots and restore (`file://`, `gs://`, `s3://`), scheduled backups, API-key/Bearer auth, CORS, gzip, and Prometheus `/_metrics`.

See [docs/architecture.md](docs/architecture.md) for design notes and module layout.

## Quick Start

```bash
cargo build --release
cp config.example.yaml config.yaml
./target/release/tantivy-server --config config.yaml
```

Override settings via `TANTIVY_SERVER_<SECTION>_<KEY>` environment variables (see [config.example.yaml](config.example.yaml)).

## Testing

```bash
cargo test
```

## License

Apache-2.0

# tantivy-server

A single-binary, single-node Elasticsearch v8-compatible HTTP search server built in Rust on [Tantivy](https://github.com/quickwit-oss/tantivy).

> Unofficial project built on Tantivy; not affiliated with Quickwit or Elastic.

## Features

- **Elasticsearch v8-compatible HTTP API**: `X-Elastic-Product: Elasticsearch`, standard ES error envelopes, index lifecycle, aliases, CRUD, `_bulk`, `_delete_by_query`, `_count`, `_search`, `_msearch`, `_search/scroll`, `_cat/indices`, `_cluster/health`, and a native `/v1` API.
- **Query DSL**: `bool`, `term`, `terms`, `ids`, `range`, `exists`, `prefix`, `wildcard`, `match`, `match_phrase`, `match_phrase_prefix`, `multi_match` (including dismax/tie-breaker), `query_string`, `nested` (flattened), `function_score` (weight, `field_value_factor`, `exp`/`gauss`/`linear` decay), `min_score`, and custom positional `intervals` (ordered phrases and unordered proximity).
- **Sorting, pagination & collapse**: multi-field sort, `_score`/`_doc`/`_id`, `missing: _first/_last`, `track_scores`, `track_total_hits: false` (Block-Max WAND), `from`/`size`, `search_after`, `scroll`, `collapse` + `inner_hits`, and a per-segment fast-field column cache to avoid repeated `BlockwiseLinear` footer deserialization.
- **Aggregations**: `terms`, `cardinality`, `histogram`, `date_histogram` (including IANA DST-aware `calendar_interval` + Java date formats), `range`, `date_range`, `filter`, `top_hits`, `min`/`max`/`avg`/`sum`/`stats`/`extended_stats`/`percentiles`/`value_count`.
- **Highlighting**: sentence/word/char boundary-aware passage fragmenter and formatter (`pre_tags`/`post_tags`, HTML encoding).
- **Group-commit writer**: dedicated async writer actor per index that coalesces concurrent `refresh=wait_for/true` writes and periodically commits `refresh=false` writes.
- **Snapshots & ops**: incremental SHA-256 deduplicated snapshots and point-in-time restore (`file://`, `gs://`, `s3://`), UTC cron backup scheduler, API-key/Bearer auth, CORS, gzip, and Prometheus `/_metrics`.

See [docs/architecture.md](docs/architecture.md) for module layout and design notes.

## Quick Start

```bash
cargo build --release
cp config.example.yaml config.yaml
./target/release/tantivy-server --config config.yaml
```

Configuration can also be overridden via `TANTIVY_SERVER_<SECTION>_<KEY>` environment variables (see `src/config.rs` and `config.example.yaml`).

## Testing

```bash
cargo test
```

## License

Apache-2.0

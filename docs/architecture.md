# tantivy-server Architecture

`tantivy-server` is a single-binary, single-node full-text search server in Rust built on [Tantivy](https://github.com/quickwit-oss/tantivy), designed as a drop-in Elasticsearch v8-compatible sidecar for passage retrieval, document search, and agentic tools.

## Design Goals

1. **Drop-in ES v8 compatibility**: Emits `X-Elastic-Product: Elasticsearch`, speaks standard ES error envelopes (`{"error":{"type","reason"},"status"}`), and supports `go-elasticsearch/v8` (including dual-write shadow traffic).
2. **High throughput without GC pauses**: Leverages Tantivy's columnar fast fields, bitpacked postings, Block-Max WAND pruning (when `track_total_hits: false`), and lock-free `Searcher` snapshots for linear multi-core read scaling.
3. **Group-commit writer architecture**: Tantivy's `IndexWriter::commit()` fsyncs per-thread segments and updates `meta.json`. Each open index runs a dedicated async writer actor that:
   - Coalesces concurrent `_bulk` / `_doc` / `_delete_by_query` writes into a single commit + `reader.reload()`.
   - Buffers `refresh=false` writes and flushes them on a periodic timer (`writer.commit_interval_ms`).
   - Honors `refresh=true` / `refresh=wait_for` barriers cleanly without serializing fsyncs one-by-one.
4. **Exact `_id`, `_source`, multi-field, and flattened `nested` fidelity**:
   - Every index schema stores `_id` (`STRING | FAST | STORED`), raw `_source` JSON (`STORED`), and `_exists` field-presence markers (`STRING`).
   - ES multi-fields (e.g. `category` + `category.keyword`, `name` + `name.keyword_case_insensitive`) and single-field `nested` mappings (e.g. `tickers.ticker`, `former_names.name`) compile cleanly into dotted Tantivy fields.
5. **First-class `intervals` & boundary-aware highlighting**:
   - Custom Tantivy `IntervalsQuery` (`src/engine/query/intervals.rs`) evaluates ordered phrases (`max_gaps: 0`), unordered multi-term proximity (`all_of` with `max_gaps`), and prefix leaves directly over `SegmentPostings::positions()`.
   - Sentence/word/char boundary highlighter (`src/engine/highlight.rs`) mirrors ES unified highlighting (`boundary_scanner: "sentence"`, custom tags, HTML/default encoding).

## Module Layout

| Module | Responsibility |
|---|---|
| `src/config.rs` | YAML config + `TANTIVY_SERVER_<SECTION>_<KEY>` environment overrides |
| `src/logging.rs` | Flat structured JSON / text `tracing` initialization, panic hook, and HTTP log helpers |
| `src/error.rs` | Typed `AppError` mapped to ES HTTP statuses and error types |
| `src/engine/schema.rs` | ES mapping JSON -> Tantivy `Schema`, analyzers (`verbatim`, `standard`, `en`, `keyword_lowercase`), document flattening |
| `src/engine/writer.rs` | Async group-commit `IndexWriter` actor per index |
| `src/engine/index.rs` | `ManagedIndex` lifecycle, persisted `tantivy_server_meta.json`, CRUD/bulk/`_delete_by_query` |
| `src/engine/query/` | ES Query DSL compiler + custom `IntervalsQuery` (`Query`/`Weight`/`Scorer`) |
| `src/engine/highlight.rs` | Boundary-aware passage fragmenter & formatter |
| `src/engine/agg.rs` | `terms`, `cardinality`, `range`/`date_range`, and `filter` + `top_hits` aggregations |
| `src/engine/mod.rs` | Engine construction, shutdown, and readiness |
| `src/engine/catalog.rs` | Registry, index lifecycle, atomic publication, and persisted aliases |
| `src/engine/routing.rs` | Single-target resolution, read fan-out, and ordered bulk results |
| `src/engine/documents.rs` | Document reads and mutations, count, and delete by query |
| `src/engine/request.rs` and `result.rs` | Typed search options, hits, and total hit counts |
| `src/engine/coordinator.rs` | Reader pinning, scroll setup, multi-index ordering, and global pagination |
| `src/engine/search.rs` | Collectors, sort keys, collapse groups, Block-Max WAND, and source projection |
| `src/api/` | Axum router, middleware, and separate Elasticsearch and V1 response formats |

## Routing and search

HTTP handlers call `Engine` with logical index names. The catalog holds physical indexes and alias memberships in one registry. Routing resolves names under a shared lock, clones the selected handles, and releases the lock before any writer or search runs. An alias spanning multiple indexes can serve a search or count. An operation requiring exactly one target rejects it with HTTP 400. Bulk requests group actions by physical index and return results in input order, including individual routing failures.

The coordinator pins local readers for hits and aggregations. A single index runs its plan directly. For multiple indexes it checks sort compatibility, merges hits, and applies the requested page globally. Collapsed groups include members from all participating readers before `inner_hits` pagination. V1 omits `total` when total tracking is disabled.

For an explicitly sorted multi-index search without a scroll, pass the **entire** `sort` array from the last hit back as `search_after`. The server appends an ascending document ID if the sort does not already include `_id`, then the index name. This distinguishes equal values even if indexes share document IDs. For example, sorting on `rank` may return `[7, "doc42", "east"]`. Start a new page sequence when upgrading from shorter multi-index cursors or changing the set of indexes. Single-index cursors keep their existing shape. Include `_id` in a single-index sort when other keys can tie.

## Roadmap

- **Phase 1 (Current)**: Core engine, ES mapping/schema, group-commit writer, full ES query DSL + custom `intervals`, boundary highlighting, core aggregations (`terms`, `cardinality`, `range`, `filter`+`top_hits`), multi-field sort, `search_after`, `_source` projection, ES v8 HTTP API, unit + integration tests.
- **Phase 2**: GCS/S3 snapshots & staged restore, Prometheus `/_metrics`, native `/v1` API, `scroll` / `collapse` / `function_score`, dual-write shadow verification.

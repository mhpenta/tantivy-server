# Changelog

The server and embedded engine share a [workspace version](Cargo.toml).

## Unreleased (target 0.3.0)

## 0.2.0 — 2026-12-27

### Embedded Rust API

- Applications can depend directly on `tantivy-server-engine` without bringing in the HTTP server, TLS, or backup jobs. The `tantivy-server` crate still re-exports the engine.
- Added typed builders for mappings, aggregations, field collapse, and inner hits. Use `SearchResponse::aggregation` to deserialize a named aggregation.
- Added `get_document_typed`, `search_typed`, and `scroll_page_typed` for deserializing documents into application types. Existing JSON methods remain available. A failed decode leaves the scroll position unchanged.

### Search and highlighting

- Multi-index searches and `top_hits` now select the global page before loading stored sources and computing highlights. ID-only requests read the ID column in batches.
- Highlighting can extract text from nested arrays and dotted fields even when the response omits those fields or the entire source.
- Positive `track_total_hits` thresholds can stop counting once the engine has proved the lower bound. A result exactly equal to the threshold still reports an exact total.
- Sorted scrolls skip integer values outside the current page range while preserving cursor order across ties and deletions.
- Explicit search timeouts now stop blocking workers at checkpoints during query execution and hit decoding. A timed-out initial request leaves no active scroll.
- Added [latency, throughput, and allocation benchmarks](README.md#development) for the embedded engine.

### Upgrade notes

- Both packages require Rust 1.91 or newer. Existing embedded clients can retain their imports and disable the root crate's default features. See the [Rust library guide](docs/architecture.md#rust-library-api).
- Custom Axum handlers that converted `AppError` directly into a response should wrap it in `tantivy_server::api::ApiError`. Exhaustive error matches should handle `AppError::DocumentDecode`.
- `FieldMapping::with_subfield` returns `MultiFieldMapping`. Pass the result directly to `Mapping::field` or update explicit type annotations. Subfields must be scalar.

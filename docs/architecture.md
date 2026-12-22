# tantivy-server architecture

`tantivy-server` runs one [Tantivy](https://github.com/quickwit-oss/tantivy) index per physical index directory. The Elasticsearch-compatible HTTP handlers and the native `/v1` handlers share the same engine. All indexes, readers, and writers run on one node.

## API compatibility and limits

The server supports a subset of the Elasticsearch v8 API. It sends the `X-Elastic-Product: Elasticsearch` response header and maps application errors to Elasticsearch-style JSON. The [router](../src/api/mod.rs) defines the available methods and paths. The [HTTP integration tests](../tests/es_compat.rs) show example requests and expected responses.

| Area | Current behavior |
|---|---|
| Search and count | `/_search` and `/_count` accept a query body or a `q` URL parameter. A supplied `q` takes precedence. Use `/{index}/_search` or `/{index}/_count` to target specific indexes. |
| Multiple searches | `/_msearch` and `/{index}/_msearch` are unsupported. Send a separate `_search` request for each query. One query can target several indexes with `/east,west/_search`. |
| Pagination | `from + size` is limited to 10,000. Use `search_after` for deeper pages or a scroll for a fixed view of the results. |
| Scroll | Each keep-alive is limited to five minutes. The server rejects scroll requests with `from > 0`, `search_after`, `collapse`, or aggregations. |
| Nested documents | The engine flattens objects into dotted fields. Conditions on different fields can match different objects in the same array. |
| Native API | `/v1/indexes`, `/v1/bulk`, and `/v1/search` use their own request and response formats. |
| Operations | `/_live` reports liveness, `/_ready` checks readiness, and `/_metrics` exposes Prometheus metrics. |

### Elasticsearch client identification

Some Elasticsearch clients check the product identity before sending requests. For compatibility, the server adds `X-Elastic-Product: Elasticsearch` to responses that pass through the request logging middleware. CORS preflight responses bypass that middleware. `GET /` reports version `8.13.0` with the Elasticsearch tagline. To identify this independent implementation, check `version.build_flavor` for `tantivy-server`. The `version.build_hash` field contains this server's own version.

### Aliases and delete by query

Aliases represent index membership only. Creating an alias with a filter or another unsupported option returns HTTP 400. The server validates the entire alias batch before making changes.

**Upgrading existing indexes** — Older versions discarded filters when saving aliases. Those aliases expose the entire index, including for deletes. Check their original definitions before using them and put any required filter in the query itself.

Both `POST /{index}/_delete_by_query` and `POST /v1/indexes/{index}/delete_by_query` require a query. To delete at most one matching document, send `{"query":{"term":{"company_id":42}},"max_docs":1}`. The limit must be a positive integer. It can appear in the body or the URL. Conflicting values and unsupported request options return HTTP 400.

The writer commits pending changes before selecting matches. For a capped or score-dependent delete, it collects the matching IDs in index scan order, checks for scoring errors, and queues a single deletion targeting those IDs. The reported count comes from that selection. Memory use grows with the selected IDs. Ordinary uncapped queries that do not need scores use Tantivy's direct query deletion.

## Writes and visibility

Each open index owns a writer thread. It serializes mutations and tracks pending changes so that successive writes to the same ID see earlier changes before the next commit. A partial update merges nested objects recursively. Arrays, scalars, and explicit nulls replace the previous field value.

Document and bulk writes default to waiting for a commit and reader reload. With `refresh=true` or `refresh=wait_for`, concurrent requests can share a commit during `writer.group_commit_window_ms`. With `refresh=false`, requests can return before the changes are searchable. The writer commits pending changes periodically according to `writer.commit_interval_ms`.

## Indexing and query execution

The schema stores `_id` as an exact, sortable string and `_source` as JSON. The `_exists` field records which paths are present. A multi-field mapping can index a single source value as both analyzed text and an exact keyword, such as `category` and `category.keyword`.

The query compiler resolves fields against each index's schema. The custom `intervals` query uses token positions for ordered phrases and proximity matches. Highlighting reads the original text before source filtering, so a response can include a highlighted passage while omitting the full text from `_source`.

Highlight selection is independent of BM25 document scoring. For a text field with multiple literal terms or phrases, each candidate passage earns `1 / (1 + doc_freq)^RARITY_EXPONENT` once per distinct matched word. The highlighter looks up document frequencies for that field in the same index snapshot used for the search. A single term, a single phrase, or a field with prefix or wildcard patterns skips rarity weighting. Ties favor more complete exact phrases, then more matching tokens, then earlier passages. The selected fragments appear in reading order.

The Rust constant `RARITY_EXPONENT` in `src/engine/highlight.rs` defaults to `1.0`. Setting it to `0.5` softens the preference for rare words. At `0.0`, each distinct matched word carries equal weight.

## Module layout

| Module | Responsibility |
|---|---|
| `src/config.rs` | YAML configuration and supported environment overrides |
| `src/logging.rs` | Flat structured JSON / text `tracing` initialization, panic hook, and HTTP log helpers |
| `src/error.rs` | Typed `AppError` mapped to ES HTTP statuses and error types |
| `src/engine/schema.rs` | Mapping compilation, analyzers, multi-fields, and document flattening |
| `src/engine/writer.rs` | Per-index writer thread, commit deadlines, and reader reloads |
| `src/engine/writer/mutations.rs` | Document preconditions, pending writes, partial updates, and deletions |
| `src/engine/index.rs` | Index lifecycle, metadata, reader handles, and per-index search plans |
| `src/engine/query/` | ES Query DSL compiler + custom `IntervalsQuery` (`Query`/`Weight`/`Scorer`) |
| `src/engine/highlight.rs` | Boundary-aware passage fragmenter & formatter |
| `src/engine/agg.rs` | `terms`, `cardinality`, `range`/`date_range`, and `filter` + `top_hits` aggregations |
| `src/engine/mod.rs` | Engine construction, shutdown, and readiness |
| `src/engine/catalog.rs` | Registry, index lifecycle, atomic publication, and persisted aliases |
| `src/engine/routing.rs` | Single-target resolution, read fan-out, and ordered bulk results |
| `src/engine/documents.rs` | Document reads and mutations, count, and delete by query |
| `src/engine/request.rs` and `result.rs` | Typed search options, hits, and total hit counts |
| `src/engine/coordinator.rs` | Reader pinning, scroll setup, multi-index ordering, and global pagination |
| `src/engine/search.rs` | Collectors, sort keys, collapse groups, and hit retrieval |
| `src/engine/search/source.rs` | Source projection for stored JSON and highlighted hits |
| `src/engine/scroll.rs` | Scroll cursors, pinned readers, and expiration |
| `src/backup/` | Scheduled backups and staged restore using local storage, GCS, or S3 |
| `src/api/` | Axum router, middleware, and separate Elasticsearch and V1 response formats |

## Routing and search

HTTP handlers call `Engine` with logical index names. The catalog holds physical indexes and alias memberships in one registry. Routing resolves names under a shared lock, clones the selected handles, and releases the lock before any writer or search runs. An alias spanning multiple indexes can serve a search or count. An operation requiring exactly one target rejects it with HTTP 400. Bulk requests group actions by physical index and return results in input order, including individual routing failures.

The coordinator pins local readers for hits and aggregations. A single index runs its plan directly. For multiple indexes it checks sort compatibility, merges hits, and applies the requested page globally. Collapsed groups include members from all participating readers before `inner_hits` pagination. A `post_filter` narrows hits and their total while aggregations still use the main query. V1 omits `total` when total tracking is disabled.

For an explicitly sorted multi-index search without a scroll, pass the **entire** `sort` array from the last hit back as `search_after`. The server appends an ascending document ID if the sort does not already include `_id`, then the index name. This distinguishes equal values even if indexes share document IDs. For example, sorting on `rank` may return `[7, "doc42", "east"]`. Start a new page sequence when upgrading from shorter multi-index cursors or changing the set of indexes. Single-index cursors keep their existing shape. Include `_id` in a single-index sort when other keys can tie.

# tantivy-server architecture

`tantivy-server` runs one [Tantivy](https://github.com/quickwit-oss/tantivy) index per physical index directory. The Elasticsearch-compatible HTTP handlers and the native `/v1` handlers share the same engine. All indexes, readers, and writers run on one node.

## API compatibility and limits

The server supports a subset of the Elasticsearch v8 API. It sends the `X-Elastic-Product: Elasticsearch` response header and maps application errors to Elasticsearch-style JSON. The [router](../src/api/routes.rs) defines the available methods and paths. The [HTTP integration tests](../tests/es_compat/) show example requests and expected responses by feature.

| Area | Current behavior |
|---|---|
| Search and count | `/_search` and `/_count` accept a query body or a `q` URL parameter. A supplied `q` takes precedence. Use `/{index}/_search` or `/{index}/_count` to target specific indexes. |
| Multiple searches | GET or POST to `/_msearch` or `/{index}/_msearch` with up to 32 NDJSON header and body pairs. See [batch searches and passage discovery](#batch-searches-and-passage-discovery). |
| Pagination | `from + size` is limited to 10,000. Use `search_after` for deeper pages. With a cursor, `from` skips additional matches after that cursor. A scroll pins a fixed view of the results. |
| Scroll | Each page honors the original `track_total_hits` setting. Each keep-alive is limited to five minutes. A read-only key may continue or clear only its own scrolls. Clearing `_all` requires an administrator. The server rejects scroll requests with `from > 0`, `search_after`, `collapse`, or aggregations. |
| Nested documents | The engine flattens objects into dotted fields. Conditions on different fields can match different objects in the same array. |
| Native API | `/v1/indexes`, `/v1/bulk`, and `/v1/search` use their own request and response formats. |
| Index maintenance | `POST /{index}/_forcemerge` (or `/_forcemerge`) merges segments and expunges deletes. `GET`/`POST /{index}/_disk_usage` (or `/_disk_usage`) reports Tantivy per-component and per-field storage bytes. |
| Operations | `/_live` reports liveness, `/_ready` checks readiness, and `/_metrics` exposes Prometheus metrics. These endpoints and `/_health` bypass request budgets and retain normal authentication. |

### Elasticsearch client identification

Some Elasticsearch clients check the product identity before sending requests. For compatibility, the server adds `X-Elastic-Product: Elasticsearch` to responses that pass through the request logging middleware. CORS preflight responses bypass that middleware. `GET /` reports compatibility version `8.13.0`, `version.build_flavor` of `tantivy-server`, the package version in `version.server_version`, and the Git commit in `version.build_hash`.

The same commit appears in `GET /_nodes` under `nodes.local.build_hash`, in the startup log, and in `tantivy-server --version`. The build records Git HEAD, so uncommitted edits have no separate identifier. For builds from a source archive, set `TANTIVY_SERVER_GIT_REVISION` to the full commit hash at compile time. If the revision is unavailable, the server reports `unknown`.

### Aliases and delete by query

Aliases represent index membership only. Creating an alias with a filter or another unsupported option returns HTTP 400. The server validates the entire alias batch before making changes.

**Upgrading existing indexes** — Older versions discarded filters when saving aliases. Those aliases expose the entire index, including for deletes. Check their original definitions before using them and put any required filter in the query itself.

Both `POST /{index}/_delete_by_query` and `POST /v1/indexes/{index}/delete_by_query` require a query. To delete at most one matching document, send `{"query":{"term":{"company_id":42}},"max_docs":1}`. The limit must be a positive integer. It can appear in the body or the URL. Conflicting values and unsupported request options return HTTP 400.

The writer commits pending changes before selecting matches. Capped deletes, score-dependent queries, `more_like_this` and phrase-prefix queries need a fixed view of the index. For these requests, the writer collects matching IDs in index scan order from one reader, checks for errors and queues a single deletion targeting those IDs. The reported count comes from that selection. Memory use grows with the selected IDs. Other uncapped queries use Tantivy's direct query deletion.

## Writes and visibility

Each open index owns a writer thread. It serializes mutations and tracks pending changes so that successive writes to the same ID see earlier changes before the next commit. A partial update merges nested objects recursively. Arrays, scalars, and explicit nulls replace the previous field value.

Document and bulk writes default to waiting for a commit and reader reload. With `refresh=true` or `refresh=wait_for`, concurrent requests can share a commit during `writer.group_commit_window_ms`. With `refresh=false`, requests can return before the changes are searchable. The writer commits pending changes periodically according to `writer.commit_interval_ms`.

On `/{index}/_bulk`, an action inherits the URL target only when it omits `_index`. On `/_bulk`, every action must supply `_index`. Both routes reject the entire batch with HTTP 400 before any writes if a supplied `_index` is `null` or any other non-string value.

The Elasticsearch-compatible `_bulk` route validates the full JSON source of each `index` and `create` action, including unmapped fields. A duplicate key within an object, a number outside the JSON reader’s range or excessive nesting rejects the batch with HTTP 400 before any writes. Mapping errors remain per-item failures.

Both `_update` and bulk `update` actions require a `doc` field. Omit `doc_as_upsert` for the default of `false`, or pass a JSON boolean. Explicit `null` is invalid. An invalid flag rejects the entire bulk request before any writes.

## Indexing and query execution

The schema stores `_id` as an exact, sortable string and `_source` as JSON. A multi-field mapping can index a single source value as both analyzed text and an exact keyword, such as `category` and `category.keyword`.

An index can declare `settings.index.sort` (or flat `index.sort.field` and `index.sort.order`) on one explicitly mapped `long`, `date`, `double` or `keyword` field with doc values. Tantivy sorts segments by that field at index and merge time. Boolean fields are unsupported.

The default `track_total_hits: true` returns an exact total. Setting it to `false` or zero disables counting. A positive threshold N reports exact totals through N and a lower bound of N once the engine finds match N + 1. Count-only searches can stop there. A relevance search can use the hits it already retained to prove the bound, or run a bounded count if its window was too small. Aggregations and other collectors that need every match still scan the full result set.

For a single `long` or `date` sort matching the index field and direction, the collector can stop after `from + size` live matches per segment when tracking is disabled. With a threshold it also needs enough matches to prove the lower bound. Early termination requires no scoring, no `search_after` and no aggregation that needs the remaining matches. Each document must have at most one value. When values are missing, the request must place them first for ascending order or last for descending order.

For unscored scrolls sorted by a single integer field with one value per document, later pages read blocks of sort values. The previous cursor and the worst hit in the full page heap bound the range that can still win a slot. Values on either boundary still go through the complete cursor comparison, including the index and document address.

A `bool.boost` must be finite and nonnegative. A nested `function_score` checks its own `min_score` before the enclosing Boolean boost scales the score. Search, count, aggregations and delete by query use the same rule.

For `match_phrase_prefix` and `multi_match` with `type: "phrase_prefix"`, `max_expansions` limits the distinct terms for the final token across all segments of each field in each index. With a limit of one, the prefix `ap` selects `apple` ahead of `apricot` even when they occur in different segments. Scored search, sorted search, count and delete by query all use this ordering.

When a single-index search requests both hits (`size > 0`) and aggregations without `collapse` or `post_filter`, the engine composes the hits collector with fast-batch and native aggregation collectors in a single postings traversal. A Tantivy `Warmer` pre-warms numeric and date fast-field columns on newly committed or merged segments before publication and garbage-collects cache entries by live `SearcherGeneration`.

### Ranking alternatives with `dis_max`

Use `dis_max` when several clauses express the same intent. For a company lookup, an exact ticker match can compete with a name match and a name prefix.

```json
{
  "query": {
    "dis_max": {
      "queries": [
        { "term": { "ticker": { "value": "CAT", "boost": 10 } } },
        { "match": { "name": "cat" } },
        { "match_phrase_prefix": { "name": "cat" } }
      ],
      "tie_breaker": 0.1
    }
  }
}
```

Supply a nonempty `queries` array. A document must match at least one clause. The highest score counts in full, and `tie_breaker` sets the fraction of each other score to add. It defaults to `0` and accepts values through `1`. With scores of 6, 4 and 2, the example yields 6.6. An optional `boost` scales the combined score. You can name the group and its children independently with `_name`.

### Segment compaction and storage inspection

- `POST /{index}/_forcemerge` and `POST /_forcemerge` accept `max_num_segments` (positive integer), `only_expunge_deletes` (default `false`) and `flush` (default `true`). By default the writer merges down to one segment. With `only_expunge_deletes=true`, it rewrites every segment containing deleted documents. If you also specify `max_num_segments`, it includes the smallest clean segments needed to meet that cap. The final segment count can be below the cap.
- Force merge is exempt from the default HTTP request timeout. Explicit closed index targets return HTTP 400. Wildcard and global targets skip closed indexes.
- `GET` or `POST` to `/{index}/_disk_usage` or `/_disk_usage` inspects Tantivy's `Searcher::space_usage()` and returns total `store_size_in_bytes`, `num_docs`, `deleted_docs`, `segments`, per-component bytes (`store`, `postings`, `positions`, `termdict`, `fast_fields`, `fieldnorms`, `deletes`), and per-field totals. `GET /_stats` and `GET /{index}/_stats` also report live `docs.deleted` and `segments.count`.

The query compiler resolves fields against each index's schema. The custom `intervals` query uses token positions for ordered phrases and proximity matches. Highlighting uses the original text even when a source filter omits it from the response.

### Query diagnostics

Use GET or POST for all three read-only endpoints. Each accepts an index name or alias. Field capabilities and validation also accept comma-separated targets and work across all indexes when the target is omitted. Index resolution follows the same rules as search.

1. **Discover fields.** `GET /reports/_field_caps?fields=title,body,form*,cik` returns concrete index names and capabilities grouped by field and declared type. A capability is true when every index with that field type supports it. For mixed results, `non_searchable_indices` and `non_aggregatable_indices` identify the exceptions. Alternatively, POST `{"fields":["title","body","form*","cik"]}`. To list user fields use `?fields=*&filters=-metadata`. The only advertised metadata fields are `_id` and `_source`. With `include_unmapped=true`, fields present in some targets also list the indexes missing them. Runtime mappings and `index_filter` are unsupported.
2. **Check tokens.** POST `{"field":"body","text":"10-Q OpenAI’s 1.25GW"}` to `/reports/_analyze`. The standard and verbatim analyzers produce `10`, `q`, `openai’s` and `1.25gw`. Offsets count UTF-16 units in the input. A string array represents successive values. Index-scoped analysis uses Tantivy’s one-position gap for text fields, explicit analyzers and the index default. For `["A","B"]`, the token positions are 0 and 2, so a phrase search for `a b` needs slop 1. Elasticsearch 8.13 defaults to a gap of 100 here. Global analysis, keyword fields and normalizers use a zero gap. The response is limited to 10,000 tokens. To test a named analyzer, supply `analyzer` instead of `field`. An explicit analyzer takes precedence. The unscoped `/_analyze` accepts built-in analyzers. A field or named lowercase normalizer requires one index. Unmapped fields use the default analyzer. Numeric, Boolean and date fields return HTTP 400. The endpoint uses the server's indexing pipelines, including their long-token and English stemming behavior. Token types distinguish keywords, numbers and other words. Custom pipelines in the request and detailed analysis stages are unsupported.
3. **Validate before searching.** POST the query envelope below to `/reports/_validate/query?explain=true`. The server compiles it against each target and returns `valid` without collecting hits, opening scorers or checking document-dependent errors. A malformed clause returns HTTP 200 with `valid: false` and, when requested, an `error`. This also applies when no index resolves, in which case a well-formed query returns HTTP 404. Mapping and query-string syntax errors appear in per-index `explanations`. Successful explanations summarize the compiled query with up to 16 terms. They can differ from Lucene's query text. Each index represents one shard. `all_shards=true` includes shard IDs. A bodyless request accepts `q` and otherwise validates match-all. Query rewriting and search options such as `size` are unsupported.

Capabilities follow the mapping. Use `searchable` to rule out display-only fields. Fields with only doc values support a narrower set of queries, including presence and numeric ranges. Use `aggregatable` to check for mapped doc values. The server can also run some terms and cardinality aggregations on indexed keywords with `doc_values: false` using an internal column. On the fast aggregation path, cardinality is exact through 40,000 distinct values and uses a HyperLogLog estimate above that threshold.

### Named queries

POST this same body to `/reports/_search` to find passages matching at least two conditions.

```json
{
  "query": {
    "bool": {
      "_name": "two_conditions",
      "filter": {"term": {"form.keyword": {"value": "10-Q", "_name": "quarterly"}}},
      "should": [
        {"match": {"body": {"query": "financing", "_name": "financing"}}},
        {"match": {"body": {"query": "warrants", "_name": "warrants"}}},
        {"match": {"body": {"query": "capacity", "_name": "capacity"}}}
      ],
      "minimum_should_match": 2
    }
  }
}
```

Give each clause a unique string `_name`. Put it inside the field options for `term`, `match`, phrase, range, prefix, wildcard and intervals queries. For `terms`, `exists`, `ids`, `multi_match`, `query_string`, `bool` and other compound queries, put it alongside the clause options. Duplicate names can overwrite one another.

A hit matching financing and capacity in a quarterly filing includes `"matched_queries":["capacity","financing","quarterly","two_conditions"]`. The array is omitted when no names match. Each name is checked independently, including names in filters, `post_filter` and nested Boolean clauses. A child can match even if its enclosing group fails. A match does not imply a contribution to the score. A named `post_filter` annotates matching `top_hits` without filtering the aggregation. Omit `include_named_queries_score` or pass `false` in the URL. The JSON body rejects this parameter. Per-clause scores are unsupported.

The compiler retains copies of named clauses for hit retrieval. After pagination the server groups returned document addresses by index and segment, then seeks each named query against the same pinned readers. This preserves the original hit order, scores and highlights. Searches without names skip this step.

### Query options and compatibility

Existing searches can return different hits or scores after this change. Check saved queries and delete-by-query filters that supply field selectors, minimum matches, phrase slop or case-insensitive terms. Unsupported options on `query_string`, `match` and `term` can now return HTTP 400 with a `parsing_exception`.

- `query_string.query` must be present and must be a JSON string. The server rejects other types without coercion. It validates `default_operator` even for empty and match-all queries. An explicit empty or whitespace-only string still matches nothing. **Negating that valid empty query in a lone `must_not` selects every document**, including for delete-by-query.
- Use either `query_string.fields` (a nonempty array such as `["body^2","category"]`) or `default_field`. Field selectors accept `*` and `?`. Each matching indexed field contributes once. Overlapping selectors multiply their finite nonnegative boosts. The highest field score wins for a multi-field clause. An explicit prefix such as `category:(annual OR interim)` overrides the selection for that clause.
- Explicit value searches on a field with both indexing and doc values disabled return HTTP 400. This includes inline field names and mixed `multi_match` lists. Use the full name of an indexed subfield such as `form.keyword`. Unmapped names still match nothing. Wildcard field expansion skips display-only fields. Presence checks and unused defaults remain valid. Doc-values-only fields retain their existing presence and range support.
- With no selector, the default is `*`, including indexed keywords and compatible typed fields. The all-fields selector skips incompatible field values. Use explicit names to restrict searches to specific text fields. `*:*` matches all documents.
- Consecutive plain words are analyzed together per field, even when followed by an exclusion. For example, `10-Q bond -draft` searches an exact keyword for the full positive value `10-Q bond`. On a single standard text field, the positive terms are `10`, `q` and `bond`, combined using `default_operator`. Removed stop words contribute no clauses. Quotes request a phrase. Explicit operators and unary modifiers bind to individual operands, so `+10-Q` requires the result of analyzing that operand.
- `query_string.minimum_should_match` accepts nonnegative integers, integer strings and percentages. It applies to the outer Boolean query after analysis and stop-word removal, inside any boosts. It counts only optional clauses. A positive integer above the number available produces no matches, even if every remaining clause is required or prohibited. Percentages round down. Negative and conditional thresholds remain unsupported.
- `query_string.phrase_slop` defaults to zero. A quoted phrase with an inline distance such as `"annual report"~0` overrides that default. Transposing two adjacent words costs two positions. Use ordered intervals to enforce word order. Explicit multi-token phrases require indexed positions.
- `term.case_insensitive` defaults to false. When true it folds ASCII letters on text and keyword fields, preserving the mapped keyword normalizer. The entire value must match one indexed term. Punctuation and spaces remain literal. Case-sensitive dictionaries use a whole-term automaton limited to 1,024 input bytes.
- Query-string patterns, `prefix` and `wildcard` use the field's character normalization without tokenization, stemming or stop-word removal. Raw keywords and text with the `keyword` analyzer preserve case. Lowercasing analyzers and normalizers fold case. Structured patterns also support ASCII `case_insensitive`. Prefix values are literal. Escape a literal `*` or `?` in wildcard patterns with a backslash.
- Structured `prefix` and `wildcard` queries target one named field. Empty or whitespace-only field names return HTTP 400. To search all eligible fields for terms beginning with `openai`, use `{"query_string":{"fields":["*"],"query":"openai*"}}`. To select every document, use `{"match_all":{}}`.
- Structured patterns accept a string shorthand or an object with a string `value`. A `wildcard` object can use `wildcard` as an alias for `value`. Elasticsearch 8.13 uses the last alias supplied. This server rejects requests containing both keys, even with identical values, so key order cannot change which documents a request selects.
- Both pattern objects accept a Boolean `case_insensitive`, a finite nonnegative numeric `boost` and a string `_name` for matching hits. Unknown options and unsupported settings such as `rewrite` return HTTP 400. Search, count and both delete-by-query routes validate these inputs before field lookup, including inside optional and prohibited clauses.
- `match.operator` accepts `and` and `or` without regard to case. Use mapped analyzers or supported built-in analyzers for `match`. Fuzzy matching accepts `0`, `1`, `2` or `AUTO` on text and keyword fields. Custom fuzzy expansion limits and nonzero fixed prefixes are unsupported. For client compatibility, `match` still accepts `slop` and `max_expansions` without fuzziness. These have no effect on ordinary matches.
- Query-string analyzer overrides and slash-delimited regular expressions are unsupported. Use explicit alternatives or wildcards for patterns. Quote or escape a slash-delimited literal. Slashes inside terms such as `10-Q/A` remain literal.

### Batch searches and passage discovery

Send independent searches to `POST /filings/_msearch?max_concurrent_searches=4` with `Content-Type: application/x-ndjson`. Each search takes two lines, a header and a regular search body. End the last line with a newline. This example asks which terms occur unusually often in passages about liquid cooling and searches for comparable disclosures from other issuers.

```ndjson
{}
{"size":0,"query":{"match_phrase":{"text_content":"liquid cooling"}},"aggs":{"topics":{"significant_text":{"field":"text_content","min_doc_count":2,"filter_duplicate_text":true,"exclude":["liquid","cooling"]}}}}
{"index":"filings"}
{"size":5,"query":{"bool":{"must":{"more_like_this":{"fields":["text_content"],"like":"immersion coolant manifold heat exchanger","min_term_freq":1,"min_doc_freq":2,"minimum_should_match":"60%"}},"must_not":{"term":{"cik":12345}}}},"collapse":{"field":"cik"}}
```

An empty header uses the URL target. The optional `index` header accepts a name, comma-separated names or an array. The global endpoint defaults to all indexes. Each search resolves its own readers and clock. Send the same explicit date bounds on every item when comparing periods.

The response includes `took` and a `responses` array in request order. Check each item's `status` before reading its hits or aggregations. Missing indexes and invalid queries have an `error` object. A correctly framed batch isolates even unknown query types to the affected item. Elasticsearch 8.13 can reject the entire batch for that parsing error. Invalid framing fails the whole request. A batch accepts up to 32 searches and runs up to four at once. Lower concurrency with a positive `max_concurrent_searches`. Responses over 32 MiB fail with HTTP 413. Scroll and additional header options are unsupported.

#### Finding unusually common words

Use `significant_text` as a top-level aggregation on one indexed text field. It analyzes stored text for the main query's matching records and compares document frequencies with all live records in the targeted indexes. Use consistent analyzers across indexes. A post-filter narrows returned hits only. Each bucket includes its analyzed `key`, matching `doc_count`, background `bg_count` and JLH `score`. The score multiplies the positive difference in term rates by their ratio. A record counts at most once per term.

- `size` defaults to 10 and accepts 1–100. `min_doc_count` defaults to 3. `include` and `exclude` accept arrays of up to 4,096 exact analyzed terms each.
- `filter_duplicate_text` defaults to false. Enabling it suppresses repeated six-token sequences in the matching set, which can reduce the effect of amendments and syndicated copies. It preserves the original population frequencies. Verify independent sources by issuer and document ID.
- Narrow the query before requesting discovery. Each aggregation allows 10,000 matched records, 32 MiB of stored source, 256 KiB per text value, one million tokens, 32,768 distinct terms and 131,072 distinct six-token sequences with duplicate filtering. Exceeding a limit returns an error. Child aggregations, custom backgrounds and alternative scoring heuristics are unsupported.

#### Finding similar passages

`more_like_this` accepts 1–4 distinct indexed text fields and free text in `like`. Supply one string or up to 16 passages. Optional `unlike` removes analyzed terms from consideration. Use `bool.must_not` to exclude the original issuer or document. A short excerpt often needs `min_term_freq: 1`, since the default requires a term to appear twice in the input.

Terms are selected per index by input frequency times inverse document frequency. Only live documents count toward frequency thresholds and term selection, even before a merge removes deleted postings. The selected terms use normal search scoring. Results can differ from Elasticsearch in ranking and ties. `min_doc_freq` defaults to 5, `max_query_terms` to 25 and `minimum_should_match` to 30% with at least one term required. The query also supports `max_doc_freq`, `min_word_length`, `max_word_length`, `stop_words`, `boost` and `_name`. Input limits are 64 KiB of passages and stop words combined, 1,024 stop words, 4,096 candidate terms and 128 selected terms. Supply the passage text directly. Document references and inline document objects are unsupported.

### Grouped passages and positional queries

Use a single-valued keyword or numeric field with doc values to group passages. A document ID should identify the individual source, including each exhibit and each transcript. A shared placeholder ID will merge unrelated sources. Missing keys share one group, so filter on `exists` when a source ID is required. A matching document with multiple collapse values causes an error.

The following search keeps “largest customer” together and allows either “termination” or “non renewal” within four intervening positions. The alternatives may appear on either side of the phrase.

```json
{
  "size": 20,
  "query": {
    "bool": {
      "filter": [{"exists": {"field": "document_id.keyword"}}],
      "must": [{
        "intervals": {
          "text_content": {
            "all_of": {
              "max_gaps": 4,
              "intervals": [
                {"match": {"query": "largest customer", "ordered": true, "max_gaps": 0}},
                {"any_of": {"intervals": [
                  {"match": {"query": "termination"}},
                  {"match": {"query": "non renewal", "ordered": true, "max_gaps": 0}}
                ]}}
              ]
            }
          }
        }
      }]
    }
  },
  "collapse": {
    "field": "document_id.keyword",
    "inner_hits": {"name": "support", "from": 1, "size": 3}
  }
}
```

With the same ordering on both levels, `from: 1` skips the group head. The outer `hits.total` and aggregations describe all matching passages. Each inner total counts all matching members of its group. Use `cik` to group by issuer when that field has doc values.

The server ranks group heads first, then revisits the same pinned readers to rank inner hits only for the requested page. Ordinary pages retain a bounded set of heads. With `search_after`, the server keeps all distinct heads until it can apply the cursor. Requests allow up to 16 inner definitions, 1,000 returned inner hits and 100,000 combined candidate slots including offsets.

Intervals require positions. Use nested `all_of` for independent ordering and gap constraints, and `any_of` for alternatives. A rule can include a single `filter` relation such as `"filter": {"before": {"match": {"query": "termination"}}}`. Supported relations are `before`, `after`, `containing`, `contained_by`, `not_containing` and `not_contained_by`. Two Elasticsearch 8.13 edge cases matter for overlapping terms. The position before token zero clamps to zero, and `not_containing` can also exclude a candidate covered by the reference.

The limits are 12 nesting levels below the root, 128 combined rules and analyzed tokens, 50 explicit gaps, 64 alternative combinations per bounded conjunction and 1,024 posting lists per segment. Prefix expansion defaults to 128 dictionary terms. Each indexed passage is independent.

### Minimum matches and exclusions

An unmodified first operand can itself be the root query when no other clause survives analysis. An exclusion that survives analysis creates an outer Boolean query even if its term occurs in zero documents. A nested group or a disjunction across fields counts as one operand there. A standalone term or multi-field disjunction has no Boolean threshold of its own.

With a minimum of two, the following examples illustrate the effect.

| Query | Scope | Result |
|---|---|---|
| `10-Q` | One standard text field | The analyzer produces two terms. Both must match. |
| `10-Q -absent` | One standard text field | The outer query has one optional operand and one prohibition. No document can satisfy two optional clauses. |
| `10 OR Q -absent` | One standard text field | Two explicit optional clauses must match. |
| `10 Q -absent` | One standard text field | Consecutive plain words contribute their analyzed terms directly to the outer query. Both must match. |
| `annual interim report` | Multiple fields | A single disjunction combines the per-field results. The threshold has no effect. |
| `annual interim report -absent` | Multiple fields | Only one optional clause remains at the root. No document matches. |
| `annual OR interim OR report -absent` | Multiple fields | At least two of the three explicit operands must match. |

Use explicit `OR` between alternatives when a threshold should count each one separately. If analysis removes all operands, the query matches nothing. If only exclusions survive, the default matches everything outside those exclusions. A positive integer minimum then matches nothing because zero optional clauses remain.

### Structured ranges and delete-by-query

Search, count and delete-by-query share range validation. Choose one lower bound (`gt`, `gte` or `from`) and one upper bound (`lt`, `lte` or `to`). Either side may be omitted. The Elasticsearch 8.13 legacy bounds `from` and `to` include their endpoints by default. Boolean `include_lower` and `include_upper` require the corresponding legacy endpoint. For example, `{"from":1,"include_lower":false,"to":3}` is equivalent to `{"gt":1,"lte":3}`. Date-only endpoints use UTC day boundaries for both spellings.

An exclusive structured date bound excludes the entire UTC day. Query strings use the start of the day for lower bounds and the end of the day for upper bounds, even for exclusive endpoints. A filing at noon on January 1 matches `day:{2024-01-01 TO *}` but falls outside `{"range":{"day":{"gt":"2024-01-01"}}}`.

Bounds must be numbers or strings valid for the mapped type. Omit an endpoint to leave it open. An empty range `{}` tests field presence. A finite nonnegative numeric `boost` adjusts the score. A string `_name` labels the range in matching hits.

For broad numeric or date ranges without doc values, a selective query can check individual candidates against stored `_source`. This uses the same scalar conversions as indexing. When a stored date contains `"now"`, only the index records the original instant. The scorer switches to the segment’s indexed terms to resolve that case.

Unknown options, unsupported `format`, `time_zone` or `relation`, null bounds and conflicting endpoints return HTTP 400. This is stricter than the Elasticsearch 8.13 parser, which can interpret null as an open endpoint and resolve conflicting options in input order. HTTP query objects reject repeated keys before JSON decoding can overwrite a bound. These checks also apply inside Boolean clauses. Invalid ranges fail before the writer receives a delete request. Unmapped fields still undergo option and value-shape validation. Valid ranges on unmapped or fully disabled fields match nothing.

### Rolling dates and company screens

Date ranges accept `now` or an explicit date followed by `||`. Each search resolves `now` once for all indexes, clauses and aggregation filters. For example, `gte: now-12M/M` and `lt: now/M` select the previous 12 complete UTC months. The units are `y`, `M`, `w`, `d`, `h` (also `H`), `m` and `s`. Use `+` or `-` for offsets and `/` to round to a single unit. Weeks start on Monday. Month and year shifts clamp to the last valid day.

A date-only anchor starts at midnight. For example, `2024-02-29||+1y` resolves to midnight on February 28, 2025. Add `/d` to address the entire day. Rounding selects the first millisecond for `gte` and `lt`, and the last for `gt` and `lte`. Calendar histogram extended bounds and `date_range` aggregation bounds also accept date math in the aggregation time zone. During a daylight saving transition that repeats an hour, rounding to an hour, minute or second keeps the original offset when valid. For example, in `America/New_York`, `2024-11-03T01:20:00-05:00||/h` rounds to `01:00-05:00`. Hourly histograms give the two occurrences separate buckets.

This example searches filings submitted in 2024. It compares two overlapping topics within passages mentioning liquid cooling and lists each issuer by the calendar quarter when the filing arrived. A filing may discuss an earlier fiscal period.

```json
{
  "size": 0,
  "query": {
    "bool": {
      "filter": [
        {"match_phrase": {"text_content": "liquid cooling"}},
        {"range": {"filing_date": {"gte": "2024-01-01", "lt": "2024-01-01||+1y"}}}
      ]
    }
  },
  "aggs": {
    "topics": {
      "filters": {
        "filters": {
          "capacity": {"match": {"text_content": "capacity"}},
          "cost": {"match": {"text_content": "cost"}}
        },
        "other_bucket_key": "neither"
      }
    },
    "companies": {
      "composite": {
        "size": 100,
        "sources": [
          {"issuer": {"terms": {"field": "cik"}}},
          {"quarter": {"date_histogram": {"field": "filing_date", "calendar_interval": "1q"}}}
        ]
      }
    }
  }
}
```

- **Counts.** Each bucket counts matching indexed records. In a passage index, ten matching chunks of one document from one company count as ten. For distinct documents or issuers, enumerate a single stable document or issuer identifier and count its keys. Repeated values on a record count once per bucket. A record can belong to multiple buckets.
- **Filters.** Supply 1–64 named queries. Each runs within the parent query and can have child aggregations. A `post_filter` affects hits only. Use `keyed: false` for an array and `other_bucket: true` for the remainder. A custom `other_bucket_key` enables the remainder by default.
- **Pagination.** Copy the full `aggregations.companies.after_key` object into `aggs.companies.composite.after` for the next request. Preserve numeric dates as epoch milliseconds. Stop on empty buckets. Each page scans matches again and keeps at most the requested number of keys. Use fixed dates and stable index contents throughout a scan. The cursor does not pin a snapshot between requests. Omit unrelated aggregations on later pages to avoid repeating their work.
- **Supported sources.** Top-level composite aggregations accept 1–4 ordered sources without child aggregations. Page size defaults to 10 and ranges from 1 to 1,000. Use `terms` on keyword, integer or date fields, or `date_histogram` with a calendar interval and optional `time_zone` on date fields. Sources require doc values. Each accepts `order` (`asc` or `desc`) and `missing_bucket` (default false). Missing keys use JSON null when included. Limits are 4,096 bytes per keyword and 1,024 values or combinations per record.

### Field presence and existing indexes

`form.keyword:*`, `form.keyword:[* TO *]`, structured `exists` and a structured range without bounds test the same field. At least one array element must supply an accepted value. Empty strings count. Missing values, nulls, empty arrays and arrays of nulls do not. A field with both indexing and doc values disabled is absent. Keywords apply `ignore_above` per value. The server retains its existing UTF-8 byte limit, which can differ from Elasticsearch's character limit for non-ASCII strings.

Presence checks use the field's existing fast column when available, including indexed keywords with `doc_values: false` and fields with only doc values. Consequently an ignored keyword can be absent even when its text parent exists. Other indexed fields use the `_exists` marker for their source path, so an empty text value or text containing only stop words still counts. Queries never load stored source to decide presence.

The index format is unchanged. Keyword checks work on existing segments. Older documents can have a path marker for an array of nulls, an empty object or a skipped value. On fields without a fast column these markers can still yield false positives until those documents are written again.

### Highlight selection

Highlight selection is independent of BM25 document scoring. Each field defaults to at most five fragments per hit. A field's `number_of_fragments` overrides the request setting. JSON and typed Rust requests both clamp fragment counts to 1–20 and fragment sizes to 1–4,000.

Highlighting uses the mapped field's analyzer and the byte offsets of the original source. English stems retain their original spelling in the result. Phrase matching respects the positions of removed stop words and the extra position between indexed text values. Multi-fields read their parent's source path. Dotted keys and arrays of objects follow the same path rules as stored-source extraction.

When a hit requests full `_source`, the highlighter borrows strings from the decoded document. With filtered or disabled `_source`, the engine reads the stored JSON once, collecting highlight text while building only the requested response fields. It skips unrelated values even inside nested arrays and objects. This saves JSON allocations after Tantivy has read the stored document. It does not reduce the bytes read from the store.

The highlighter collects text up to `max_analyzed_offset` bytes per field, stopping at a UTF-8 character boundary. Keyword arrays are matched one value at a time. A field-level `encoder` overrides the request default. The HTML encoder escapes the source text while keeping the configured highlight tags intact.

Each candidate passage is scored on the matches it displays, including matches shared with an overlapping passage. For a text field with multiple literal terms or phrases, each distinct matched word earns `1 / (1 + doc_freq)^RARITY_EXPONENT`. The highlighter looks up document frequencies in the same index snapshot used for the search. A single term, a single phrase, or a field with prefix or wildcard patterns skips rarity weighting.

The first selection favors higher total weight, then more complete exact phrases, more matching tokens and earlier position. Subsequent selections prioritize the weight of words still missing from the chosen excerpts. Different expansions of one prefix or wildcard count as one query pattern. When new coverage ties, a passage that avoids repeating an already highlighted occurrence wins before the original ranking rules apply. The server returns the selections in reading order.

The Rust constant `RARITY_EXPONENT` in `crates/engine/src/highlight/matcher.rs` defaults to `1.0`. Setting it to `0.5` softens the preference for rare words. At `0.0`, each distinct matched word carries equal weight.

## Rust library API

The [workspace](../Cargo.toml) contains two packages. The server depends on the [engine](../crates/engine/Cargo.toml). Both share the lockfile, minimum Rust version, lints and release profile.

| Consumer | Dependency | Import path |
| --- | --- | --- |
| New application or adapter | `tantivy-server-engine` with its empty default feature set | `tantivy_server_engine::{Engine, DataConfig, WriterConfig, AppError}` |
| Existing embedded client | `tantivy-server` with `default-features = false` | `tantivy_server::{engine::Engine, config::{DataConfig, WriterConfig}, error::AppError}` |
| HTTP service | `tantivy-server` with the default `server` feature | `tantivy_server::api::{AppState, build_router}` |

Both library paths expose the same types. `Engine::search` returns a typed page. `Engine::search_es` and `SearchRequest::from_body` also work in the standalone engine. Use `Engine::bulk` or `ManagedIndex::bulk_items` for typed item outcomes. The root enables the engine's `es-compat` feature for flat `BulkItemResult` values, `ManagedIndex::bulk`, `Engine::bulk_multi` and `AppError::status_and_type`. This adds the `http` status type to embedded builds through the root.

The root's `server` feature enables Axum, TLS, configuration, authentication, logging, metrics and backup jobs. It also enables `server-support` in the engine for diagnostics, bulk preparation and batch restore. Other adapters can enable `server-support` independently of `es-compat` and use these operations without HTTP dependencies. Axum handlers can return `tantivy_server::api::ApiResult<T>` and use `?` on engine results. The server's `ApiError` implements `IntoResponse` and redacts internal details in release builds. Custom handlers that previously called `into_response()` directly on an `AppError` should wrap it in `ApiError` first.

### Adding an adapter

Depend on the engine directly and translate incoming requests into `Query` and `SearchRequest` values. The [example consumer](../crates/engine/tests/adapter.rs) projects highlighted hits into its own result format. An adapter owns authentication, framing, error responses and timeouts for its transport. Keep the query compiler, schema, raw Tantivy handles, metadata and writer threads inside the engine.

An `Engine` clone shares its catalog, data configuration and scrolls. Trusted callers can use `search`, `scroll_page` and `clear_scroll`. For a multi-user adapter, derive an opaque `ScrollAccess::Reader` identity from the authenticated caller. Pass it to `search_as`, `scroll_page_as` and `clear_scroll_as` so the engine checks ownership. The HTTP service passes clones of the engine to `AppState` and `BackupManager::from_config`.

### Migrating embedded searches to 0.2

The Rust search API changed in 0.2. The HTTP request format and persisted indexes are unchanged. Rebuild the embedding application against the new library. No reindex is needed for this change.

| 0.1 | 0.2 |
|---|---|
| Imports through the hidden `engine::index` or `engine::writer` modules | Import the same types directly from `tantivy_server::engine`, including `ManagedIndex`, `BulkAction` and `RefreshPolicy` |
| `SearchRequest { query: Some(value), ..Default::default() }` | `SearchRequest::new(Query::raw(value))` or use a typed clause |
| `request.size = 5`, `request.from = 10` | `request.with_size(5).with_offset(10)` |
| JSON `sort` array | Chain `with_sort` once per key in priority order |
| Cursor converted to JSON values | Pass the entire `Vec<SortValue>` from the last hit to `with_search_after` |
| `count` and `delete_by_query` accepting a JSON clause | Pass a `Query`, using `Some(query)` for a filtered count |
| `SearchRequest::from_body` and `Engine::search_es` | Keep using them for Elasticsearch request bodies |

`SearchRequest::default()` starts at offset zero, returns up to ten hits, tracks exact totals and includes the full source. Use `SearchRequest::new(query)` to apply those defaults to a query. Each builder takes ownership of the request. Omitting `with_timeout` leaves the search without a deadline. Both Rust and JSON requests reject a zero timeout.

An explicit search timeout bounds the async wait. Blocking workers check the same deadline between shards, during query iteration, and while loading and decoding hits. An individual operation can finish after the caller times out. The engine discards partial results and leaves an expired initial scroll unpublished. Subsequent scroll pages have their own keep-alive and do not inherit that search deadline. The HTTP request timeout is a separate adapter setting.

```rust
use tantivy_server::engine::{
    HighlightRequest, IndexSelection, MatchField, Query, SearchRequest, Sort,
};

let books = IndexSelection::One("books");
let query = Query::boolean()
    .must(Query::multi_match("rust", [
        MatchField::new("title").boost(3.0),
        MatchField::new("summary"),
    ]))
    .filter(Query::range("year", 2018..));
let request = SearchRequest::new(query)
    .with_size(5)
    .with_sort(Sort::score())
    .with_sort(Sort::asc("_id"))
    .with_highlight(HighlightRequest::new("title"));
let page = engine.search(books, request.clone()).await?;
if let Some(cursor) = page.hits.into_iter().last().and_then(|hit| hit.sort) {
    let next = engine.search(books, request.with_search_after(cursor)).await?;
    println!("{} hits on the next page", next.hits.len());
}
```

Implicit relevance ordering omits sort keys. `Sort::score()` orders by descending score and emits a key. Choose a unique final key such as `_id` to page through tied hits within a single index. Distributed searches can append tie-breakers. Preserve the entire returned cursor, including missing values and 64-bit integers. Use a scroll when pagination must see a pinned reader across writes.

### Mappings, groups and aggregations

Use `Mapping` and `FieldMapping` for new indexes. A multi-field reads the same source value through different mappings. Use `Mapping::object` for nested source objects. `CreateIndexRequest::with_mapping` preserves settings and aliases. You can also supply the original JSON through the request's `mappings` field.

`FieldMapping::with_subfield` returns a `MultiFieldMapping`. If a helper returns a field with subfields, use that return type. Chain more calls to `with_subfield` to add siblings. Each subfield must be a scalar `FieldMapping`. The JSON decoder rejects nested subfields and identifies the offending path.

```rust
use tantivy_server_engine::{CreateIndexRequest, FieldMapping, Mapping};

let fields = Mapping::new()
    .field("title", FieldMapping::text().with_subfield("raw", FieldMapping::keyword()))
    .field("genre", FieldMapping::keyword())
    .field("year", FieldMapping::long());
let books = CreateIndexRequest::default().with_mapping(fields);
engine.create_index("books", books).await?;
```

This query counts every matching genre and returns one representative per genre. Each representative has a named page of the two most recent members. A `with_post_filter` clause can further restrict the hits while preserving the aggregation input.

```rust
use tantivy_server_engine::{
    aggregation::{BucketOrder, Buckets}, Aggregation, Collapse, IndexSelection,
    InnerHitsRequest, Query, SearchRequest, Sort,
};

let request = SearchRequest::new(Query::matches("title", "rust"))
    .with_aggregation("genres", Aggregation::terms("genre", 10)
        .with_order(BucketOrder::KeyAsc))
    .with_collapse(Collapse::new("genre").with_inner_hits(
        InnerHitsRequest::new("latest").with_size(2).with_sort(Sort::desc("year")),
    ));
let page = engine.search(IndexSelection::One("books"), request).await?;
if let Some(genres) = page.aggregation::<Buckets<&str>>("genres")? {
    for bucket in genres.buckets {
        println!("{} {}", bucket.key, bucket.doc_count);
    }
}
```

The [typed API tests](../crates/engine/tests/typed_search.rs) demonstrate nested results, calendar histograms and inner-hit projections. `SearchResponse::aggregation` borrows the named result. A missing name yields `Ok(None)`. An empty average yields a `Metric` with `value: None`. A shape mismatch returns `AppError::AggregationResult` with the name and decoding error. Use `Metric<u64>` for integer counts.

Typed metrics, terms and calendar histograms keep their Rust types through collector selection. You can mix them with `Aggregation::raw` clauses at the top level or within a bucket. Use `Query::raw` for individual Elasticsearch queries. `with_raw_aggregations` replaces the whole aggregation map, while `with_aggregation` inserts or replaces one name. `with_raw_collapse` and `with_collapse` each replace the previous grouping request.

**Error matching in embedded clients.** Request decoding, oversized pages and conflicting scroll options now have dedicated `AppError` variants (`InvalidJson`, `ResultWindow` and `ScrollConflict`). Use `is_validation_error()` to recognize invalid input, or match individual variants for more detail. Update exhaustive matches to account for the new variants. HTTP error status codes and exception names are unchanged.

### Typed document retrieval

Choose the document type at the read site. It must implement `DeserializeOwned + Send + 'static` because the engine returns owned documents from a blocking worker. Different searches can use different types on the same engine. The existing `search`, `scroll_page` and `get_document` methods still return JSON.

```rust
use serde::Deserialize;
use tantivy_server_engine::{Engine, IndexSelection, Result, SearchRequest};

#[derive(Deserialize)]
struct Book {
    title: String,
    year: i64,
}

async fn read_books(engine: &Engine) -> Result<()> {
    let index = engine.get_index("books").await?;
    let one = index.get_document_typed::<Book>("1").await?;
    if let Some(book) = one {
        println!("{} ({})", book.title, book.year);
    }

    let page = engine.search_typed::<Book>(
        IndexSelection::One("books"), SearchRequest::default()
    ).await?;
    for hit in page.hits {
        if let Some(book) = hit.source {
            println!("{} {}", hit.id, book.title);
        }
    }
    Ok(())
}
```

Use `engine.get_document_typed::<Book>("books", id)` to retain the resolved index name and ID. A missing ID gives an empty source. Full documents without highlighting decode directly from the stored JSON. Filtered hits decode from the projected JSON. Highlighting can read fields omitted from the returned source. With `_source: false`, no document is decoded into the requested Rust type.

The same type applies to hits and inner hits. Select a type matching the requested fields, or make fields optional when projections differ. Disabling source returns `None`. Only documents on the final page must match the type. A mismatch returns `AppError::DocumentDecode` with the physical index, document ID and Serde error. Aggregations retain their independent result types.

Continue a cursor with `scroll_page_typed::<Book>`. Use `search_typed_as` and `scroll_page_typed_as` to enforce a reader scope. A decoding failure leaves the current page available for retry, including through the JSON API. The [retrieval tests](../crates/engine/tests/typed_retrieval.rs) cover projections, multi-index pages and scroll retries.

### Targets and results

Use `IndexSelection::One("books")` for one name or alias, `IndexSelection::Names(&names)` for a nonempty list, or `IndexSelection::All` for the whole catalog. An alias can expand to several indexes. A concrete index is searched once even if multiple names resolve to it. A lookup with no matches returns false from `index_exists`.

HTTP routes still accept `_all` and `*` as the sole target. An empty component in a comma-separated path returns HTTP 400. For `/v1/search`, snapshot creation and restore, omit `indexes` to select all. An explicit empty array returns HTTP 400.

`Engine::search_es` and `Engine::search_es_with_scroll` consume a `serde_json::Value`. Pass the body directly, or clone it if you plan to reuse it. `SearchHit::into_es_json` consumes the hit and moves its stored source into the JSON value.

`Engine` and `ManagedIndex` both accept an owned `Option<Query>` for `count` and an owned `Query` for `delete_by_query`. Pass just the query clause. A count with `None` matches all documents. Deletion always requires an explicit query. A multi-index count shares the query and the timestamp used for date math across indexes.

```rust
let query = Query::term("genre", "history");
let result = engine.count(IndexSelection::All, Some(query)).await?;
println!("{} matches across {} indexes", result.count, result.targets);
```

`HighlightFieldConfig::default()` matches the settings for an empty field object in a JSON highlight request. For example, `HighlightFieldConfig { fragment_size: 80, ..Default::default() }` changes just the fragment length.

Use `"json".parse::<tantivy_server::config::LogFormat>()?` or `"text".parse()?` to parse a log format. The names are case sensitive.

Use `engine.clear_scroll(ScrollSelection::Ids(&ids))?` to release specific scrolls or `engine.clear_scroll(ScrollSelection::All)?` to release every scroll. Both return the number removed. If no IDs match, `Ids` returns `AppError::ScrollNotFound`. Clearing all scrolls on an empty engine returns zero.

`Engine::get_index` resolves a name once. Its `ManagedIndex` handle stays with that concrete index even if an alias moves. Use `handle.name()` to inspect the resolved name. Use `Engine::update_aliases` to publish alias changes and `Engine::open_index` and `Engine::close_index` for lifecycle changes.

Each document helper on `ManagedIndex` returns `Result<WriteOutcome>`. Choose the method based on how it should handle the ID.

| Method | Missing ID | Existing ID |
|---|---|---|
| `create_document` | Create | Return `DocumentExists` |
| `put_document` | Create | Replace the entire source |
| `update_document` | Return `DocumentNotFound` | Merge the patch |
| `upsert_document` | Create from the patch | Merge the patch |
| `delete_document` | Return `WriteOutcome::Missing` | Delete |

Pass `RefreshPolicy::WaitFor` to wait for a commit and reader reload, or `RefreshPolicy::None` to allow buffered writes. `RefreshPolicy::from_param(raw, default)` takes a `RefreshPolicy` as the fallback for a missing or blank HTTP parameter.

`Engine::disk_usage` accepts `FlushPolicy::CommittedOnly` to inspect the current reader or `FlushPolicy::FlushPending` to commit pending writes first. These correspond to `flush=false` (the HTTP default) and `flush=true`.

`ForceMergeOptions::default()` uses `FlushPolicy::FlushPending`, matching the default for HTTP force merges. Use `ForceMergeOptions { flush: FlushPolicy::CommittedOnly, ..Default::default() }` to merge only committed segments.

| Method | Return type | Fields |
|---|---|---|
| `Engine::health` | `HealthReport` | `status`, `ready`, `index_count`, `issues`, `open_count` |
| `ManagedIndex::fast_field_cache_stats` | `Option<CacheStats>` | `hits`, `misses`, `entries` |
| `AppError::status_and_type` | `ErrorInfo<'_>` | `status`, `kind`, `index`, `internal` |

The cache statistics are available while the index is open. `ErrorInfo` borrows the optional index name from the error. `HealthReport` omits `open_count` from readiness JSON.

Call `engine.shutdown().await?` to flush buffered writes and stop the writers. Shutdown applies to every clone. New searches, writes, index creation and reopening are rejected after shutdown. Existing index metadata remains available for inspection. Repeating shutdown is safe. Use `Engine::open` for a fresh engine after shutdown completes. Shutdown leaves the persisted open or closed state of each index unchanged.

A request rejected because the engine has stopped returns `AppError::EngineShutdown`. A malformed stored document encountered when loading a search hit returns `AppError::InvalidStoredSource` with the index, document ID and underlying JSON error.

Shutdown attempts every index, logs each failure, and returns the first as `AppError::IndexShutdown` with the index name and underlying error. The server exits with a failure status if shutdown fails.

### Backup API

`SnapshotRequest` and `RestoreRequest` own their index names. Use `SnapshotIndexes::All` (the default) or `SnapshotIndexes::Names(vec!["books".into()])`. Snapshots select physical indexes from a single catalog view. If a selected index is deleted and recreated before copying, the old handle fails instead of copying the replacement.

Match `SnapshotStatus::progress` on `SnapshotProgress::Running`, `Completed { manifest }` or `Failed { completed_at, error }`. Use `status.status()` for just the `SnapshotState`. The HTTP response keeps its top-level `status` and state-specific fields.

`scheduler.stop().await` consumes the scheduler and returns a result. Drain the backup manager before propagating a scheduler error so in-flight snapshots can finish.

## Module layout

The engine lives under `crates/engine/src`. The server and public re-exports live under `src`.

1. The catalog resolves names. Index readers pin the searcher, mapping and cache for the operation.
2. Search planning compiles the query against that view. The query compiler records terms and phrases through the highlighter's match specification. The highlighter owns its prepared data and never calls the query compiler.
3. The coordinator chooses how to collect hits and aggregations. Search can run independently of aggregation code. Hydration reads stored documents for selected hits and applies source filtering, highlighting and query names.
4. A scroll retains its pinned readers. Its first page can reuse the numeric collector for an unscored sort on one integer or date field. Later pages compare the full cursor, including the shard and document address, before selecting hits. For an unscored sort on one integer field with exactly one value per document, they read sort keys in blocks. They still check deletions and break ties using the full cursor. The cursor advances only after the page is hydrated, so a failed page can be retried.

The HTTP adapter parses bulk framing. `Engine::prepare_bulk` captures one registry view and builds a plan bound to that engine. Only the engine sees writer actions and compiled mappings. During a restore, the server downloads and verifies files. The engine stages them in a `RestoreBatch` and owns writer pauses, installation and rollback.

| Module | Responsibility |
|---|---|
| `src/lib.rs` and `src/config.rs` | Public re-exports of engine types, errors and configuration |
| `crates/engine/src/config.rs` | Data directory and writer configuration |
| `src/config/server.rs` and `server/environment.rs` | YAML, server settings, validation and environment overrides |
| `src/logging.rs` | Flat structured JSON / text `tracing` initialization, panic hook, and HTTP log helpers |
| `crates/engine/src/error.rs` and `error/compat.rs` | Typed `AppError` and optional Elasticsearch error classification |
| `src/api/error.rs` | Axum responses, internal error redaction and logging extensions |
| `crates/engine/src/mapping.rs` and `aggregation.rs` | Embedded mapping and aggregation builders and typed result decoding |
| `crates/engine/src/schema.rs` and `schema/` | Compiled fields, mappings, analyzers, date parsing and document ingestion |
| `crates/engine/src/schema/document/stream.rs` | Validation and direct indexing of raw bulk sources |
| `crates/engine/src/writer.rs` | Per-index writer thread, commit deadlines, and reader reloads |
| `crates/engine/src/writer/mutations.rs` | Document preconditions, pending writes, partial updates, and deletions |
| `crates/engine/src/index.rs` and `index/lifecycle.rs` | Index handles, metadata, transitions and publication of open handles |
| `crates/engine/src/index/reader.rs` | Pinned search and scroll readers, cache counters |
| `crates/engine/src/index/documents.rs` and `index/mutations.rs` | Document reads, write methods and dispatch to the active writer |
| `crates/engine/src/index/storage.rs` | Metadata persistence, snapshot copies and disk usage |
| `crates/engine/src/query/` | Query inputs, compilation, filter scoring and Boolean thresholds |
| `crates/engine/src/query/query_string.rs` and `query_string/` | Field resolution and groups, tokenization, atomic expressions and Boolean operands |
| `crates/engine/src/field_caps.rs`, `analysis.rs` and `validate.rs` | Field capabilities, token positions and per-index query validation |
| `crates/engine/src/highlight.rs` and `highlight/` | Field analysis, match preparation, phrases, passage ranking, boundaries and rendering |
| `crates/engine/src/wildcard.rs` | Wildcard matching shared by field selection, queries and highlighting |
| `crates/engine/src/agg.rs` | `terms`, `cardinality`, `range`/`date_range`, calendar histograms, `filter`, keyed `filters`, `significant_text`, `composite` and `top_hits` aggregations |
| `crates/engine/src/agg/fast_batch.rs` and `fast_batch/` | Single-pass fast field aggregation and distinct counts across segments |
| `crates/engine/src/lib.rs` | Public engine types, construction, shutdown, and readiness |
| `crates/engine/src/compat.rs` and `compat/bulk.rs` | Library methods for Elasticsearch JSON and shared bulk response conversions |
| `crates/engine/src/catalog.rs` and `catalog/aliases.rs` | Registry, index lifecycle, atomic publication, and persisted aliases |
| `crates/engine/src/catalog/selection.rs` | Name resolution, alias expansion and de-duplication of read targets |
| `crates/engine/src/routing.rs` and `routing/prepared.rs` | Bulk dispatch, ordered results and server-side preparation |
| `crates/engine/src/documents.rs` | Document reads and mutations, count, and delete by query |
| `crates/engine/src/search/request.rs` and `crates/engine/src/result.rs` | Typed search options, responses and total hit counts |
| `crates/engine/src/coordinator.rs` and `coordinator/shard.rs` | Request validation, shard execution, aggregation coordination and global pagination |
| `crates/engine/src/search/plan.rs` | Mapping-dependent compilation, sort resolution and cursors |
| `crates/engine/src/search.rs`, `search/executor.rs` and `search/count.rs` | Hit collection, segment parallelism and counts |
| `crates/engine/src/search/distributed.rs` | Bounded cross-index ranking for searches and `top_hits` |
| `crates/engine/src/search/deadline.rs` | Cooperative cancellation of timed queries and scorers |
| `crates/engine/src/search/hydrate.rs` and `search/ids.rs` | Batched ID reads, stored fields, hit assembly, highlighting and named matches |
| `crates/engine/src/search/sort.rs` and `top_k.rs` | Sort keys, cursor comparisons and bounded heaps |
| `crates/engine/src/search/collector.rs` and `fast_sort.rs` | General and optimized numeric sort collectors |
| `crates/engine/src/search/collapse.rs` and `search/collapse/` | Group heads, option validation, segment keys and inner hit ranking |
| `crates/engine/src/search/source.rs` and `search/source/read.rs` | Source projection and streaming highlight extraction |
| `crates/engine/src/scroll.rs` and `scroll/page.rs` | Cursor ownership and expiration, candidate collection and page hydration |
| `src/backup/` | Admission, snapshot creation, manifest checks, retention, staged restore and storage backends |
| `src/api/mod.rs` and `api/routes.rs` | Shared middleware, route groups and timeout exemptions |

## Routing and search

HTTP handlers call `Engine` with logical index names. The catalog holds physical indexes and alias memberships in one registry. Routing resolves names under a shared lock, clones the selected handles, and releases the lock before any writer or search runs. An alias spanning multiple indexes can serve a search or count. An operation requiring exactly one target rejects it with HTTP 400. Bulk requests group actions by physical index and return results in input order, including individual routing failures.

The coordinator pins local readers for hits and aggregations. A single index runs its plan directly. For multiple indexes it checks sort compatibility and keeps a bounded heap of document addresses, scores and ordering keys. Both ordinary searches and `top_hits` select the global page before fetching its stored sources and computing highlights. When `_source` is disabled and highlighting is absent, the engine reads IDs from the fast field in batches by reader and segment, restoring page order afterwards. It falls back to the stored ID when the fast field has no value.

Collapsed groups include members from all participating readers before `inner_hits` pagination. A `post_filter` narrows hits and their total while aggregations still use the main query. V1 omits `total` when total tracking is disabled.

For an explicitly sorted multi-index search without a scroll, pass the **entire** `sort` array from the last hit back as `search_after`. The server appends an ascending document ID if the sort does not already include `_id`, then the index name. This distinguishes equal values even if indexes share document IDs. For example, sorting on `rank` may return `[7, "doc42", "east"]`. Start a new page sequence when upgrading from shorter multi-index cursors or changing the set of indexes. Single-index cursors keep their existing shape. Include `_id` in a single-index sort when other keys can tie.

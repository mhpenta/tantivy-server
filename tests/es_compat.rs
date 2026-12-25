use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tempfile::TempDir;
use tower::ServiceExt;

use tantivy_server::api::{build_router, AppState};
use tantivy_server::backup::BackupManager;
use tantivy_server::config::{BackupConfig, Config, DataConfig, WriterConfig};
use tantivy_server::engine::Engine;
use tantivy_server::metrics::Metrics;

#[path = "es_compat/deletions.rs"]
mod deletions;
#[path = "es_compat/diagnostics.rs"]
mod diagnostics;
#[path = "es_compat/documents.rs"]
mod documents;
#[path = "es_compat/search.rs"]
mod search;

fn test_app(dir: &TempDir) -> (axum::Router, Arc<Engine>) {
    test_app_with_backup(dir, None)
}

fn test_app_with_backup(
    dir: &TempDir,
    backup_cfg: Option<BackupConfig>,
) -> (axum::Router, Arc<Engine>) {
    test_app_with_data(
        DataConfig {
            dir: dir.path().to_path_buf(),
            ..Default::default()
        },
        backup_cfg,
    )
}

fn test_app_with_data(
    data: DataConfig,
    backup_cfg: Option<BackupConfig>,
) -> (axum::Router, Arc<Engine>) {
    let mut cfg = Config {
        data,
        writer: WriterConfig {
            heap_mb: 32,
            num_threads: 1,
            commit_interval_ms: 200,
            group_commit_window_ms: 2,
        },
        ..Default::default()
    };
    if let Some(b) = backup_cfg {
        cfg.backup = b;
    }
    let metrics = Arc::new(Metrics::new());
    let engine = Arc::new(Engine::open(cfg.data.clone(), cfg.writer.clone()).expect("open engine"));
    let snapshots = BackupManager::from_config(
        cfg.backup.clone(),
        Arc::clone(&engine),
        Arc::clone(&metrics),
    )
    .expect("init backup manager")
    .map(Arc::new);
    let router = build_router(AppState {
        engine: Arc::clone(&engine),
        config: Arc::new(cfg),
        metrics,
        snapshots,
        version: "test".to_string(),
    });
    (router, engine)
}

async fn send_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value, axum::http::HeaderMap) {
    let req_body = match body {
        Some(v) => Body::from(serde_json::to_vec(&v).unwrap()),
        None => Body::empty(),
    };
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(req_body)
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or_else(|e| {
            panic!(
                "invalid json ({status}): {e} body={}",
                String::from_utf8_lossy(&bytes)
            )
        })
    };
    (status, json, headers)
}

async fn send_raw(
    app: &axum::Router,
    method: Method,
    uri: &str,
    body: &str,
) -> (StatusCode, Value) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/x-ndjson")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&bytes).unwrap();
    (status, json)
}

async fn request_ok(app: &axum::Router, method: Method, uri: &str, body: Option<Value>) -> Value {
    let (status, response, _) = send_json(app, method, uri, body).await;
    assert!(
        status.is_success(),
        "{uri} returned {status} with {response}"
    );
    response
}

#[tokio::test]
async fn typed_request_bodies_preserve_json_errors_and_scroll_boundaries() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);
    let (status, _, _) = send_json(&app, Method::PUT, "/notes", None).await;
    assert_eq!(status, StatusCode::OK);

    for (method, path, body) in [
        (Method::POST, "/notes/_update/1", json!({})),
        (
            Method::POST,
            "/notes/_delete_by_query",
            json!([{"match_all": {}}]),
        ),
        (
            Method::POST,
            "/_aliases",
            json!({"actions": [{"add": {"index":"notes"}}]}),
        ),
        (
            Method::POST,
            "/_search/scroll",
            json!({"scroll_id":"a", "extra":1}),
        ),
        (
            Method::DELETE,
            "/_search/scroll",
            json!({"scroll_id": ["a", ""]}),
        ),
        (
            Method::PATCH,
            "/v1/indexes/notes/documents/1",
            json!({"doc": {}, "unknown": true}),
        ),
        (Method::POST, "/v1/search", json!({"indexes": "notes"})),
    ] {
        let (status, error, _) = send_json(&app, method, path, Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {error}");
        assert_eq!(
            error["error"]["type"], "parsing_exception",
            "{path}: {error}"
        );
    }

    let (status, _, _) = send_json(
        &app,
        Method::POST,
        "/_aliases",
        Some(json!({
            "actions": [{"add": {"index": "notes", "alias": "memo"}}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = send_json(
        &app,
        Method::POST,
        "/notes/_update/1?refresh=true",
        Some(json!({
            "doc": {"body":"hi", "tag":"private"}, "doc_as_upsert":true, "extra": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, res, _) = send_json(
        &app,
        Method::POST,
        "/memo/_search",
        Some(json!({
            "_scroll_ttl":"1m", "_source":{"excludes":"tag"}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res["hits"]["hits"][0]["_source"], json!({"body":"hi"}));
    assert!(res.get("_scroll_id").is_none());
    assert_eq!(engine.active_scroll_count(), 0);
    let (status, first, _) = send_json(&app, Method::GET, "/notes/_search?scroll=1m", None).await;
    assert_eq!(status, StatusCode::OK);
    let (status, clear, _) = send_json(
        &app,
        Method::DELETE,
        "/_search/scroll",
        Some(json!({"scroll_id":[first["_scroll_id"]]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(clear["num_freed"], 1);
    engine.shutdown().await;
}

#[tokio::test]
async fn index_acknowledgements_preserve_alias_and_scroll_behavior() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    let (status, created, _) = send_json(
        &app,
        Method::PUT,
        "/docs",
        Some(json!({"aliases": {"live": {}}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        created,
        json!({"acknowledged": true, "shards_acknowledged": true, "index": "docs"})
    );

    let (status, page, _) = send_json(&app, Method::GET, "/live/_search?scroll=1m", None).await;
    assert_eq!(status, StatusCode::OK);
    let id = page["_scroll_id"].as_str().unwrap();
    for path in ["/live/_close", "/docs/_close", "/live/_open", "/docs/_open"] {
        let (status, body, _) = send_json(&app, Method::POST, path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({"acknowledged": true}));
    }
    let (status, error, _) = send_json(
        &app,
        Method::POST,
        "/_search/scroll",
        Some(json!({"scroll_id": id})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(error["error"]["type"], "search_context_missing_exception");
    assert!(engine.get_index("live").await.unwrap().is_open().await);
    engine.shutdown().await;
}

#[tokio::test]
async fn resolved_analyzers_and_index_states_keep_their_wire_names() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);
    let body = json!({
        "settings":{"analysis":{"analyzer":{"custom":{"tokenizer":"keyword", "filter":["lowercase"]}}}},
        "mappings":{"properties":{"title":{"type":"text", "analyzer":"custom"}}}
    });
    let (status, created, _) = send_json(&app, Method::PUT, "/v1/indexes/notes", Some(body)).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["state"], "open");
    assert_eq!(created["format_version"], 1);
    assert!(created["disk_size_bytes"].as_u64().unwrap() > 0);
    assert!(created.get("aliases").is_none());
    let (status, _, _) = send_json(&app, Method::POST, "/notes/_close", None).await;
    assert_eq!(status, StatusCode::OK);
    let (_, closed, _) = send_json(&app, Method::GET, "/v1/indexes/notes", None).await;
    assert_eq!(closed["state"], "close");
    assert_eq!(closed["uuid"], created["uuid"]);
    assert!(closed["disk_size_bytes"].as_u64().unwrap() > 0);
    let (status, _, _) = send_json(&app, Method::POST, "/notes/_open", None).await;
    assert_eq!(status, StatusCode::OK);
    let index = engine.get_index("notes").await.unwrap();
    let spec = index.schema.field_spec("title").unwrap();
    assert_eq!(
        serde_json::to_value(spec).unwrap()["analyzer"],
        "keyword_lowercase"
    );
    engine.shutdown().await;
}

#[tokio::test]
async fn reports_e2e_intervals_aggs_highlight_and_delete_by_query() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    // 1. Verify ES v8 compatibility headers
    let (status, root, headers) = send_json(&app, Method::GET, "/", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers.get("x-elastic-product").unwrap(), "Elasticsearch");
    assert!(headers.get("x-request-id").is_some());
    assert_eq!(root["cluster_name"], "tantivy-server");
    assert_eq!(root["version"]["number"], "8.13.0");
    assert_eq!(root["version"]["server_version"], "test");
    let revision = env!("TANTIVY_SERVER_GIT_REVISION");
    assert_eq!(root["version"]["build_hash"], revision);
    let nodes = request_ok(&app, Method::GET, "/_nodes", None).await;
    assert_eq!(nodes["nodes"]["local"]["build_hash"], revision);
    assert_eq!(nodes["nodes"]["local"]["version"], "test");

    // 2. Create reports index with mixed keyword, numeric, date, and text fields
    let mapping = json!({
        "settings": { "number_of_shards": 1, "number_of_replicas": 0 },
        "mappings": {
            "properties": {
                "company_id": { "type": "long" },
                "report_id": { "type": "long", "doc_values": false },
                "section_id": { "type": "long", "doc_values": false },
                "document_id": {
                    "type": "text", "index": false, "include_term_vectors": false,
                    "fields": { "keyword": { "type": "keyword", "ignore_above": 256, "doc_values": false } }
                },
                "report_date": { "type": "date" },
                "report_type": {
                    "type": "text", "index": false, "include_term_vectors": false,
                    "fields": { "keyword": { "type": "keyword", "ignore_above": 256, "doc_values": true } }
                },
                "document_type": { "type": "keyword", "ignore_above": 256, "doc_values": false },
                "title": { "type": "text", "index": false, "include_term_vectors": false },
                "category": {
                    "type": "text", "include_term_vectors": false,
                    "fields": { "keyword": { "type": "keyword", "ignore_above": 256 } }
                },
                "text_content": { "type": "text", "analyzer": "verbatim" },
                "seq": { "type": "long", "doc_values": false },
                "chunk_idx": { "type": "long", "doc_values": false },
                "start_idx": { "type": "long" },
                "end_idx": { "type": "long", "index": false, "doc_values": false }
            }
        }
    });
    let (status, _, _) = send_json(&app, Method::PUT, "/reports", Some(mapping)).await;
    assert_eq!(status, StatusCode::OK);

    // 3. Bulk ingest passages (including slash-containing IDs like "11/1-0")
    let bulk_payload = [
        r#"{"index":{"_id":"11/1-0"}}"#,
        r#"{"company_id":42,"report_id":11,"section_id":7,"seq":1,"chunk_idx":0,"start_idx":0,"end_idx":200,"document_id":"7","report_date":"2024-03-15","report_type":"10-X","category":"Financial","title":"Annual Report","text_content":"First sentence introduces operations. The International Trade Commission initiated a patent investigation. Under the license agreement we pay tiered royalties every quarter."}"#,
        r#"{"index":{"_id":"11/1-800"}}"#,
        r#"{"company_id":42,"report_id":11,"section_id":7,"seq":1,"chunk_idx":1,"start_idx":800,"end_idx":1000,"document_id":"7","report_date":"2024-03-15","report_type":"10-X","category":"Financial","title":"Annual Report","text_content":"Management evaluates international operations, trade regulations, and commission expenses separately without forming the phrase."}"#,
        r#"{"index":{"_id":"11/1-1600"}}"#,
        r#"{"company_id":42,"report_id":11,"section_id":7,"seq":1,"chunk_idx":2,"start_idx":1600,"end_idx":1800,"document_id":"7","report_date":"2023-08-01","report_type":"10-Y","category":"Financial","title":"Quarterly Report","text_content":"Stale passage to be cleaned up later."}"#,
        r#"{"index":{"_id":"99/1-0"}}"#,
        r#"{"company_id":100,"report_id":99,"section_id":50,"seq":1,"chunk_idx":0,"start_idx":0,"end_idx":150,"document_id":"50","report_date":"2025-02-10","report_type":"8-X","category":"News","title":"Current Report","text_content":"We rely on a sole source foundry for advanced silicon wafers and royalties are paid on license shipments under our agreement."}"#,
    ]
    .join("\n")
        + "\n";

    let (status, bulk_resp) = send_raw(
        &app,
        Method::POST,
        "/reports/_bulk?refresh=wait_for",
        &bulk_payload,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bulk_resp["errors"], false);
    assert_eq!(bulk_resp["items"].as_array().unwrap().len(), 4);

    // 4. GET document with unescaped slash in ID
    let (status, doc_resp, _) = send_json(&app, Method::GET, "/reports/_doc/11/1-0", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(doc_resp["found"], true);
    assert_eq!(doc_resp["_source"]["company_id"], 42);

    // 5. Ordered exact phrase via `intervals` + sentence-boundary highlight (GetHighlightV2)
    let phrase_search = json!({
        "query": {
            "bool": {
                "must": [
                    { "term": { "company_id": 42 } },
                    { "range": { "report_date": { "gte": "2024-01-01", "lte": "2024-12-31" } } },
                    { "intervals": { "text_content": { "match": { "query": "International Trade Commission", "ordered": true, "max_gaps": 0 } } } }
                ]
            }
        },
        "highlight": {
            "fields": { "text_content": { "max_analyzed_offset": 999999 } },
            "pre_tags": ["<u>"],
            "post_tags": ["</u>"],
            "fragment_size": 135,
            "type": "unified",
            "boundary_scanner": "sentence",
            "boundary_max_scan": 125
        }
    });
    let (status, res, _) =
        send_json(&app, Method::POST, "/reports/_search", Some(phrase_search)).await;
    assert_eq!(status, StatusCode::OK);
    // Must match ONLY 11/1-0 and exclude 11/1-800 where words are separated!
    assert_eq!(res["hits"]["total"]["value"], 1);
    assert_eq!(res["hits"]["hits"][0]["_id"], "11/1-0");
    let hl = res["hits"]["hits"][0]["highlight"]["text_content"][0]
        .as_str()
        .unwrap();
    assert!(
        hl.contains("<u>International</u> <u>Trade</u> <u>Commission</u>"),
        "unexpected highlight: {hl}"
    );

    // 6. Unordered proximity `intervals.all_of` with prefix leaf (matches both doc 11/1-0 and 99/1-0!)
    let prox_search = json!({
        "query": {
            "intervals": {
                "text_content": {
                    "all_of": {
                        "ordered": false,
                        "max_gaps": 8,
                        "intervals": [
                            { "match": { "query": "license" } },
                            { "match": { "query": "agreement" } },
                            { "prefix": { "prefix": "royal" } }
                        ]
                    }
                }
            }
        },
        "sort": [{ "report_date": { "order": "desc" } }, { "start_idx": { "order": "asc" } }]
    });
    let (status, res, _) =
        send_json(&app, Method::POST, "/reports/_search", Some(prox_search)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 2);
    assert_eq!(res["hits"]["hits"][0]["_id"], "99/1-0");
    assert_eq!(res["hits"]["hits"][1]["_id"], "11/1-0");

    // 7. search_after cursor pagination using sort values from first hit
    let cursor = res["hits"]["hits"][0]["sort"].clone();
    let page2_req = json!({
        "query": { "match_all": {} },
        "sort": [{ "report_date": { "order": "desc" } }, { "start_idx": { "order": "asc" } }],
        "search_after": cursor,
        "size": 2,
        "_source": ["company_id", "report_type"]
    });
    let (status, page2, _) =
        send_json(&app, Method::POST, "/reports/_search", Some(page2_req)).await;
    assert_eq!(status, StatusCode::OK);
    let p2_hits = page2["hits"]["hits"].as_array().unwrap();
    assert_eq!(p2_hits.len(), 2);
    assert_eq!(p2_hits[0]["_id"], "11/1-0");
    // Verify _source projection included only requested fields
    assert!(p2_hits[0]["_source"].get("text_content").is_none());
    assert_eq!(p2_hits[0]["_source"]["company_id"], 42);

    // 8. Aggregations: terms on company_id + cardinality on company_id + filter->top_hits per report_type
    let agg_req = json!({
        "size": 0,
        "query": { "match_all": {} },
        "aggs": {
            "companies": { "terms": { "field": "company_id", "size": 10, "order": { "_count": "desc" } } },
            "unique_companies": { "cardinality": { "field": "company_id" } },
            "recent_10K": {
                "filter": { "term": { "report_type.keyword": "10-X" } },
                "aggs": {
                    "most_recent": {
                        "top_hits": { "size": 1, "sort": [{ "report_date": { "order": "desc" } }] }
                    }
                }
            }
        }
    });
    let (status, agg_res, _) =
        send_json(&app, Method::POST, "/reports/_search", Some(agg_req)).await;
    assert_eq!(status, StatusCode::OK, "agg_res={agg_res}");
    assert_eq!(agg_res["aggregations"]["unique_companies"]["value"], 2);
    assert_eq!(
        agg_res["aggregations"]["companies"]["buckets"][0]["key"],
        42
    );
    assert_eq!(
        agg_res["aggregations"]["companies"]["buckets"][0]["doc_count"],
        3
    );
    assert_eq!(agg_res["aggregations"]["recent_10K"]["doc_count"], 2);
    assert_eq!(
        agg_res["aggregations"]["recent_10K"]["most_recent"]["hits"]["hits"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    // 9. Remove stale sections during a report refresh.
    let dbq = json!({
        "query": {
            "bool": {
                "filter": [
                    { "term": { "section_id": 7 } },
                    { "term": { "report_id": 11 } },
                    { "term": { "seq": 1 } }
                ],
                "must_not": { "ids": { "values": ["11/1-0", "11/1-800"] } }
            }
        }
    });
    let (status, dbq_res, _) = send_json(
        &app,
        Method::POST,
        "/reports/_delete_by_query?refresh=true",
        Some(dbq),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(dbq_res["deleted"], 1);

    let (status, cnt_res, _) = send_json(&app, Method::GET, "/reports/_count", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cnt_res["count"], 3);

    // 10. Verify alias routing & persistence across restart
    let (status, _, _) = send_json(&app, Method::PUT, "/reports/_alias/reports_live", None).await;
    assert_eq!(status, StatusCode::OK);
    let (status, cnt_alias, _) = send_json(&app, Method::GET, "/reports_live/_count", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cnt_alias["count"], 3);

    engine.shutdown().await;

    // Reopen from disk and verify docs & alias survived!
    let (app2, engine2) = test_app(&tmp);
    let (status, cnt_reopen, _) = send_json(&app2, Method::GET, "/reports_live/_count", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cnt_reopen["count"], 3);
    engine2.shutdown().await;
}

#[tokio::test]
async fn company_index_nested_lowercase_normalizer_and_phrase_prefix() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let company_mapping = json!({
        "settings": {
            "analysis": {
                "normalizer": {
                    "lowercase_normalizer": { "type": "custom", "filter": ["lowercase"] }
                }
            }
        },
        "mappings": {
            "properties": {
                "company_id": { "type": "long" },
                "name": {
                    "type": "text",
                    "fields": {
                        "keyword_case_insensitive": {
                            "type": "keyword",
                            "normalizer": "lowercase_normalizer"
                        }
                    }
                },
                "sub_industry": { "type": "text" },
                "tickers": {
                    "type": "nested",
                    "properties": {
                        "ticker": { "type": "keyword" }
                    }
                },
                "former_names": {
                    "type": "nested",
                    "properties": {
                        "name": { "type": "text" }
                    }
                }
            }
        }
    });
    let (status, _, _) = send_json(&app, Method::PUT, "/companies", Some(company_mapping)).await;
    assert_eq!(status, StatusCode::OK);

    let (status, _, _) = send_json(
        &app,
        Method::PUT,
        "/companies/_doc/320193",
        Some(json!({
            "company_id": 320193,
            "name": "Apple Inc.",
            "sub_industry": "Technology Hardware",
            "tickers": [{ "ticker": "AAPL" }],
            "former_names": [{ "name": "Apple Computer Inc." }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    // Multi-field company search combining nested tickers, lowercase normalizer, and phrase prefix
    let search_req = json!({
        "query": {
            "bool": {
                "should": [
                    {
                        "nested": {
                            "path": "tickers",
                            "query": { "bool": { "must": [{ "term": { "tickers.ticker": { "value": "AAPL", "boost": 10 } } }] } }
                        }
                    },
                    { "term": { "name.keyword_case_insensitive": { "value": "apple inc.", "boost": 15 } } },
                    { "match_phrase_prefix": { "name": { "query": "apple i", "boost": 2 } } },
                    {
                        "nested": {
                            "path": "former_names",
                            "query": { "bool": { "must": [{ "match": { "former_names.name": { "query": "apple computer", "boost": 2 } } }] } }
                        }
                    }
                ]
            }
        }
    });

    let (status, res, _) =
        send_json(&app, Method::POST, "/companies/_search", Some(search_req)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 1);
    assert_eq!(res["hits"]["hits"][0]["_id"], "320193");

    engine.shutdown().await;
}

#[tokio::test]
async fn health_checks_concrete_names_and_counts_only_open_shards() {
    let dir = TempDir::new().unwrap();
    let marker = dir.path().join("ready");
    let data = DataConfig {
        dir: dir.path().join("indexes"),
        required_file: Some(marker.clone()),
        expected_indexes: ["current", "docs", "archive", "missing", "archive"]
            .map(String::from)
            .into(),
    };
    let (app, engine) = test_app_with_data(data, None);
    let (status, _, _) = send_json(
        &app,
        Method::PUT,
        "/docs",
        Some(json!({"aliases": {"current": {}}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    engine
        .create_index("archive", Default::default())
        .await
        .unwrap();
    engine.close_index("archive").await.unwrap();

    let expected = json!({
        "status": "red",
        "ready": false,
        "index_count": 2,
        "issues": [
            format!("required_file missing: {}", marker.display()),
            "expected index 'current' missing or closed",
            "expected index 'archive' missing or closed",
            "expected index 'missing' missing or closed",
            "expected index 'archive' missing or closed"
        ]
    });
    for path in ["/_health", "/_ready"] {
        let (status, body, _) = send_json(&app, Method::GET, path, None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, expected);
    }
    assert_eq!(engine.health().await, (false, expected));
    let (status, cluster, _) = send_json(&app, Method::GET, "/_cluster/health", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cluster["status"], "red");
    assert_eq!(cluster["active_primary_shards"], 1);
    assert_eq!(cluster["active_shards"], 1);

    std::fs::write(marker, "ok").unwrap();
    engine.open_index("archive").await.unwrap();
    let (_, body, _) = send_json(&app, Method::GET, "/_ready", None).await;
    assert_eq!(
        body["issues"],
        json!([
            "expected index 'current' missing or closed",
            "expected index 'missing' missing or closed"
        ])
    );
    engine.shutdown().await;
}

#[tokio::test]
async fn get_index_preserves_closed_definitions_and_resolves_aliases() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    let mappings = json!({"properties": {"company_id": {"type": "long"}}});
    let (status, _, _) = send_json(
        &app,
        Method::PUT,
        "/docs",
        Some(json!({"mappings": mappings, "aliases": {"live": {}, "current": {}}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let info = engine.close_index("docs").await.unwrap();
    let expected = json!({"docs": {
        "aliases": {"live": {}, "current": {}},
        "mappings": mappings,
        "settings": {"index": {
            "uuid": info.uuid,
            "number_of_shards": "1",
            "number_of_replicas": "0",
            "creation_date": info.created_at.timestamp_millis().to_string()
        }}
    }});
    for path in ["/docs", "/live", "/current,docs", "/_all"] {
        let (status, body, _) = send_json(&app, Method::GET, path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, expected);
    }
    let (status, _, _) = send_json(&app, Method::GET, "/docs,missing", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (_, stats, _) = send_json(&app, Method::GET, "/docs/_stats", None).await;
    assert!(
        stats["indices"]["docs"]["total"]["store"]["size_in_bytes"]
            .as_u64()
            .unwrap()
            > 0
    );
    engine.shutdown().await;
}

#[tokio::test]
async fn auth_group_commit_lifecycle_and_track_total_hits_false() {
    let tmp = TempDir::new().unwrap();
    let mut cfg = Config {
        data: DataConfig {
            dir: tmp.path().to_path_buf(),
            required_file: None,
            expected_indexes: vec!["docs".to_string()],
        },
        writer: WriterConfig {
            heap_mb: 32,
            num_threads: 2,
            commit_interval_ms: 150,
            group_commit_window_ms: 5,
        },
        ..Default::default()
    };
    cfg.auth.enabled = true;
    cfg.auth.api_keys = vec!["secondary".to_string(), "secret-token".to_string()];

    let engine = Arc::new(Engine::open(cfg.data.clone(), cfg.writer.clone()).unwrap());
    let app = build_router(AppState {
        engine: Arc::clone(&engine),
        config: Arc::new(cfg),
        metrics: Arc::new(Metrics::new()),
        snapshots: None,
        version: "test".to_string(),
    });

    // Unauthorized request rejected with 401
    let (status, _, _) = send_json(&app, Method::GET, "/_health", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    for (header, expected) in [
        ("ApiKey secondary", StatusCode::OK),
        ("Bearer secret-token", StatusCode::OK),
        ("ApiKey secret-tokeN", StatusCode::UNAUTHORIZED),
        ("Bearer secret", StatusCode::UNAUTHORIZED),
        ("Bearer ", StatusCode::UNAUTHORIZED),
        ("Basic secondary", StatusCode::UNAUTHORIZED),
    ] {
        let req = Request::get("/_live")
            .header("authorization", header)
            .body(Body::empty())
            .unwrap();
        assert_eq!(app.clone().oneshot(req).await.unwrap().status(), expected);
    }

    // Helper for authenticated requests
    let send_auth = |method: Method, uri: &'static str, body: Option<Value>| {
        let app = app.clone();
        async move {
            let req_body = match body {
                Some(v) => Body::from(serde_json::to_vec(&v).unwrap()),
                None => Body::empty(),
            };
            let req = Request::builder()
                .method(method)
                .uri(uri)
                .header("authorization", "Bearer secret-token")
                .header("content-type", "application/json")
                .body(req_body)
                .unwrap();
            let resp = app.oneshot(req).await.unwrap();
            let status = resp.status();
            let bytes = resp.into_body().collect().await.unwrap().to_bytes();
            let json: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            (status, json)
        }
    };

    // Readiness fails while expected index "docs" is missing
    let (status, health) = send_auth(Method::GET, "/_ready", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(health["ready"], false);

    // Create expected index
    let (status, _) = send_auth(
        Method::PUT,
        "/docs",
        Some(json!({ "mappings": { "properties": { "body": { "type": "text", "analyzer": "verbatim" } } } })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, health) = send_auth(Method::GET, "/_ready", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(health["ready"], true);

    // Fire 8 concurrent PUT /_doc?refresh=wait_for requests (coalesced by group-commit writer!)
    let mut joins = Vec::new();
    for i in 0..8 {
        let app_clone = app.clone();
        joins.push(tokio::spawn(async move {
            let req = Request::builder()
                .method(Method::PUT)
                .uri(format!("/docs/_doc/d-{i}?refresh=wait_for"))
                .header("authorization", "Bearer secret-token")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(
                        &json!({ "body": format!("concurrent revenue passage {i}") }),
                    )
                    .unwrap(),
                ))
                .unwrap();
            let resp = app_clone.oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::CREATED);
        }));
    }
    for j in joins {
        j.await.unwrap();
    }

    // Search with track_total_hits: false omits hits.total and returns top hits via Block-Max WAND
    let (status, res) = send_auth(
        Method::POST,
        "/docs/_search",
        Some(json!({
            "query": { "match": { "body": "revenue" } },
            "size": 3,
            "track_total_hits": false
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(res["hits"].get("total").is_none());
    assert_eq!(res["hits"]["hits"].as_array().unwrap().len(), 3);

    // Close index -> searching returns 400 index_closed_exception; reopen restores search
    let (status, _) = send_auth(Method::POST, "/docs/_close", None).await;
    assert_eq!(status, StatusCode::OK);

    let (status, err_body) = send_auth(
        Method::POST,
        "/docs/_search",
        Some(json!({ "query": { "match_all": {} } })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(err_body["error"]["type"], "index_closed_exception");
    assert_eq!(err_body["error"]["index"], "docs");

    let (status, _) = send_auth(Method::POST, "/docs/_open", None).await;
    assert_eq!(status, StatusCode::OK);

    let (status, cnt) = send_auth(Method::GET, "/docs/_count", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cnt["count"], 8);

    engine.shutdown().await;
}

#[tokio::test]
async fn calendar_date_histogram_and_doc_values_false_keyword_terms_agg() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let mapping = json!({
        "mappings": {
            "properties": {
                "report_date": { "type": "date" },
                "report_type": {
                    "type": "text",
                    "index": false,
                    "fields": {
                        "keyword": { "type": "keyword", "ignore_above": 256, "doc_values": false }
                    }
                },
                "text_content": { "type": "text", "analyzer": "verbatim" }
            }
        }
    });
    let (status, _, _) = send_json(&app, Method::PUT, "/reports", Some(mapping)).await;
    assert_eq!(status, StatusCode::OK);

    let bulk = concat!(
        r#"{"index":{"_index":"reports","_id":"1"}}"#,
        "\n",
        r#"{"report_date":"2022-03-15","report_type":"10-X","text_content":"revenue grew"}"#,
        "\n",
        r#"{"index":{"_index":"reports","_id":"2"}}"#,
        "\n",
        r#"{"report_date":"2024-02-10","report_type":"10-X","text_content":"revenue expanded"}"#,
        "\n",
        r#"{"index":{"_index":"reports","_id":"3"}}"#,
        "\n",
        r#"{"report_date":"2024-08-05","report_type":"10-Y","text_content":"revenue beat"}"#,
        "\n"
    );
    let (status, _) = send_raw(&app, Method::POST, "/_bulk?refresh=wait_for", bulk).await;
    assert_eq!(status, StatusCode::OK);

    let query = json!({
        "size": 0,
        "query": { "match": { "text_content": "revenue" } },
        "aggs": {
            "by_year": {
                "date_histogram": {
                    "field": "report_date",
                    "calendar_interval": "year",
                    "format": "yyyy"
                },
                "aggs": {
                    "by_type": {
                        "terms": { "field": "report_type.keyword", "size": 10 }
                    }
                }
            },
            "all_types": {
                "terms": { "field": "report_type.keyword", "size": 10 }
            }
        }
    });
    let (status, res, _) = send_json(&app, Method::POST, "/reports/_search", Some(query)).await;
    assert_eq!(status, StatusCode::OK, "response: {res}");

    let years = res["aggregations"]["by_year"]["buckets"]
        .as_array()
        .unwrap();
    assert_eq!(
        years.len(),
        3,
        "expected 2022, empty 2023 gap, 2024: {years:?}"
    );
    assert_eq!(years[0]["key_as_string"], "2022");
    assert_eq!(years[0]["doc_count"], 1);
    assert_eq!(years[1]["key_as_string"], "2023");
    assert_eq!(years[1]["doc_count"], 0);
    assert_eq!(years[2]["key_as_string"], "2024");
    assert_eq!(years[2]["doc_count"], 2);
    assert_eq!(years[2]["by_type"]["buckets"].as_array().unwrap().len(), 2);

    let types = res["aggregations"]["all_types"]["buckets"]
        .as_array()
        .unwrap();
    assert_eq!(types[0]["key"], "10-X");
    assert_eq!(types[0]["doc_count"], 2);
    assert_eq!(types[1]["key"], "10-Y");
    assert_eq!(types[1]["doc_count"], 1);

    engine.shutdown().await;
}

#[tokio::test]
async fn es_compat_function_score_min_score_and_multi_match_dismax() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let mapping = json!({
        "mappings": {
            "properties": {
                "title": { "type": "text", "analyzer": "verbatim" },
                "body": { "type": "text", "analyzer": "verbatim" },
                "tag": { "type": "keyword" },
                "popularity": { "type": "double" },
                "published": { "type": "date" }
            }
        }
    });
    let (status, _, _) = send_json(&app, Method::PUT, "/articles", Some(mapping)).await;
    assert_eq!(status, StatusCode::OK);

    let bulk = concat!(
        r#"{"index":{"_id":"old_popular"}}"#,
        "\n",
        r#"{"title":"search engine","body":"search engine architecture","tag":"featured","popularity":100.0,"published":"2020-01-01"}"#,
        "\n",
        r#"{"index":{"_id":"new_normal"}}"#,
        "\n",
        r#"{"title":"search engine","body":"search engine notes","tag":"normal","popularity":10.0,"published":"2025-12-01"}"#,
        "\n",
        r#"{"index":{"_id":"zero_pop"}}"#,
        "\n",
        r#"{"title":"other","body":"search","tag":"normal","popularity":0.0,"published":"2025-12-01"}"#,
        "\n"
    );
    let (status, b) = send_raw(&app, Method::POST, "/articles/_bulk?refresh=wait_for", bulk).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(b["errors"], false);

    for (mode, expected) in [
        ("first", 2.0),
        ("multiply", 60.0),
        ("sum", 32.0),
        ("min", 2.0),
        ("max", 30.0),
        ("avg", 8.0),
    ] {
        let request = json!({
            "query":{"function_score": {
                "query": {"ids": {"values": ["new_normal"]}},
                "functions": [
                    {"filter": {"term": {"tag": "featured"}}, "weight": 100.0},
                    {"weight": 2.0},
                    {"field_value_factor": {"field": "popularity"}, "weight": 3.0}
                ],
                "score_mode":mode, "boost_mode":"replace"
            }}
        });
        let (status, res, _) =
            send_json(&app, Method::POST, "/articles/_search", Some(request)).await;
        assert_eq!(status, StatusCode::OK, "{mode}: {res}");
        assert_eq!(res["hits"]["hits"][0]["_score"], expected, "{mode}: {res}");
    }

    let req = json!({"track_total_hits": 1, "timeout": 10000, "_source": false,
        "highlight": {"fields":{"body":{}}},
        "query":{"match_phrase":{"body":{"query":"search engine", "slop":0}}}});
    let (status, res, _) = send_json(&app, Method::POST, "/articles/_search", Some(req)).await;
    assert_eq!(status, StatusCode::OK, "{res}");
    assert_eq!(res["hits"]["total"], json!({"value":1, "relation":"gte"}));
    let hit = &res["hits"]["hits"][0];
    assert!(hit.get("_source").is_none());
    assert!(hit["highlight"]["body"][0].is_string(), "{hit}");

    // 1. function_score: filter + weight + field_value_factor (log1p) + boost_mode: replace
    let fs_fvf = json!({
        "query": {
            "function_score": {
                "query": { "match": { "body": "search" } },
                "functions": [
                    { "filter": { "term": { "tag": "featured" } }, "weight": 2.0 },
                    { "field_value_factor": { "field": "popularity", "factor": 1.0, "modifier": "log1p", "missing": 1.0 } }
                ],
                "score_mode": "multiply",
                "boost_mode": "replace"
            }
        }
    });
    let (status, res, _) = send_json(&app, Method::POST, "/articles/_search", Some(fs_fvf)).await;
    assert_eq!(status, StatusCode::OK, "res={res}");
    let hits = res["hits"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 3);
    assert_eq!(hits[0]["_id"], "old_popular");
    // 2.0 * log10(101.0) ~= 4.0086
    let s0 = hits[0]["_score"].as_f64().unwrap();
    assert!((s0 - 2.0 * 101.0_f64.log10()).abs() < 1e-3, "s0={s0}");
    assert_eq!(hits[1]["_id"], "new_normal");
    let s1 = hits[1]["_score"].as_f64().unwrap();
    assert!((s1 - 11.0_f64.log10()).abs() < 1e-3, "s1={s1}");
    assert_eq!(hits[2]["_id"], "zero_pop");
    assert!((hits[2]["_score"].as_f64().unwrap() - 0.0).abs() < 1e-5);

    // 2. field_value_factor domain error (log(0)) returns HTTP 400
    let fs_err = json!({
        "query": {
            "function_score": {
                "query": { "match": { "body": "search" } },
                "field_value_factor": { "field": "popularity", "modifier": "log" }
            }
        }
    });
    let (status, _, _) = send_json(&app, Method::POST, "/articles/_search", Some(fs_err)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 3. function_score: gauss date decay favors newer document
    let fs_decay = json!({
        "query": {
            "function_score": {
                "query": { "match": { "title": "search" } },
                "gauss": {
                    "published": { "origin": "2025-12-01", "scale": "365d", "decay": 0.5 }
                },
                "boost_mode": "replace"
            }
        }
    });
    let (status, res, _) = send_json(&app, Method::POST, "/articles/_search", Some(fs_decay)).await;
    assert_eq!(status, StatusCode::OK, "res={res}");
    let hits = res["hits"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0]["_id"], "new_normal");
    assert!((hits[0]["_score"].as_f64().unwrap() - 1.0).abs() < 1e-5);
    assert_eq!(hits[1]["_id"], "old_popular");
    assert!(hits[1]["_score"].as_f64().unwrap() < 0.1);

    // 4. Top-level min_score filters hits, total, AND aggs consistently!
    let min_score_req = json!({
        "min_score": 2.0,
        "query": {
            "function_score": {
                "query": { "match": { "body": "search" } },
                "functions": [
                    { "filter": { "term": { "tag": "featured" } }, "weight": 5.0 },
                    { "filter": { "term": { "tag": "normal" } }, "weight": 1.0 }
                ],
                "score_mode": "first",
                "boost_mode": "replace"
            }
        },
        "aggs": {
            "tags": { "terms": { "field": "tag", "size": 10 } }
        }
    });
    let (status, res, _) =
        send_json(&app, Method::POST, "/articles/_search", Some(min_score_req)).await;
    assert_eq!(status, StatusCode::OK, "res={res}");
    assert_eq!(res["hits"]["total"]["value"], 1);
    assert_eq!(res["hits"]["hits"][0]["_id"], "old_popular");
    assert_eq!(
        res["aggregations"]["tags"]["buckets"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(res["aggregations"]["tags"]["buckets"][0]["key"], "featured");

    // 5. multi_match DisMax (best_fields + tie_breaker) vs most_fields
    let dismax0 = json!({
        "query": {
            "multi_match": {
                "query": "search engine",
                "fields": ["title", "body"],
                "type": "best_fields",
                "tie_breaker": 0.0
            }
        }
    });
    let dismax_tie = json!({
        "query": {
            "multi_match": {
                "query": "search engine",
                "fields": ["title", "body"],
                "type": "best_fields",
                "tie_breaker": 0.5
            }
        }
    });
    let (_, r0, _) = send_json(&app, Method::POST, "/articles/_search", Some(dismax0)).await;
    let (_, r_tie, _) = send_json(&app, Method::POST, "/articles/_search", Some(dismax_tie)).await;
    let score0 = r0["hits"]["hits"][0]["_score"].as_f64().unwrap();
    let score_tie = r_tie["hits"]["hits"][0]["_score"].as_f64().unwrap();
    assert!(
        score_tie > score0,
        "tie_breaker=0.5 ({score_tie}) should exceed tie_breaker=0 ({score0})"
    );

    // A one-field multi_match must produce the same scores as the underlying
    // clause with both the field boost and the overall boost applied.
    for (mode, clause, text) in [
        ("best_fields", "match", "search engine"),
        ("most_fields", "match", "search engine"),
        ("phrase", "match_phrase", "search engine"),
        ("phrase_prefix", "match_phrase_prefix", "search eng"),
    ] {
        let multi = json!({"query":{"multi_match":{
            "type":mode,"query":text,"fields":["body^2"],"boost":3,
            "operator":"and","slop":1,"max_expansions":5
        }}});
        let single = json!({"query":{(clause):{"body":{
            "query":text,"boost":6,"operator":"and","slop":1,"max_expansions":5
        }}}});
        let (status, actual, _) =
            send_json(&app, Method::POST, "/articles/_search", Some(multi)).await;
        assert_eq!(status, StatusCode::OK, "{mode}: {actual}");
        let (_, expected, _) =
            send_json(&app, Method::POST, "/articles/_search", Some(single)).await;
        assert_eq!(actual["hits"]["total"]["value"], 2, "{mode}");
        assert_eq!(actual["hits"], expected["hits"], "{mode}");
    }

    // 6. intervals top-level boost & max_gaps > 50 rejection
    let iv_boost = json!({
        "query": {
            "intervals": {
                "body": { "match": { "query": "search engine", "ordered": true, "max_gaps": 0 } },
                "boost": 3.0
            }
        }
    });
    let (status, res, _) = send_json(&app, Method::POST, "/articles/_search", Some(iv_boost)).await;
    assert_eq!(status, StatusCode::OK, "res={res}");
    assert_eq!(res["hits"]["total"]["value"], 2);

    let iv_bad = json!({
        "query": {
            "intervals": {
                "body": { "match": { "query": "search engine", "max_gaps": 51 } }
            }
        }
    });
    let (status, _, _) = send_json(&app, Method::POST, "/articles/_search", Some(iv_bad)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    engine.shutdown().await;
}

#[tokio::test]
async fn search_and_scroll_preserve_null_scores_omitted_fields_and_sort_keys() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    let mapping = json!({"mappings": {"properties": {"rank": {"type": "long"}}}});
    let (status, _, _) = send_json(&app, Method::PUT, "/docs", Some(mapping)).await;
    assert_eq!(status, StatusCode::OK);
    let bulk = r#"{"index":{"_id":"a"}}
{"rank":9007199254740993}
{"index":{"_id":"b"}}
{}
"#;
    let (status, _) = send_raw(&app, Method::POST, "/docs/_bulk", bulk).await;
    assert_eq!(status, StatusCode::OK);

    let query = json!({"sort":["_id","rank"], "_source":false, "track_total_hits":false});
    let hits = json!([
        {"_index":"docs", "_id":"a", "_score":null, "sort":["a", 9007199254740993_i64]},
        {"_index":"docs", "_id":"b", "_score":null, "sort":["b", null]}
    ]);
    for path in ["/_search", "/docs/_search"] {
        let (status, page, _) = send_json(&app, Method::POST, path, Some(query.clone())).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        assert!(page["took"].is_u64());
        assert_eq!(
            page,
            json!({
                "took": page["took"], "timed_out": false,
                "_shards": {"total":1, "successful":1, "skipped":0, "failed":0},
                "hits": {"max_score":null, "hits":hits}
            })
        );
    }

    let start = json!({"size":1, "sort":["_id","rank"], "_source":false});
    let (status, first, _) =
        send_json(&app, Method::POST, "/docs/_search?scroll=1m", Some(start)).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let id = first["_scroll_id"].as_str().unwrap();
    let next = json!({"scroll_id":id});
    let (status, second, _) = send_json(&app, Method::POST, "/_search/scroll", Some(next)).await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["_scroll_id"], id);
    for (i, page) in [&first, &second].into_iter().enumerate() {
        assert_eq!(
            page["hits"],
            json!({"total":{"value":2, "relation":"eq"}, "max_score":null, "hits":[hits[i]]})
        );
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn es_compat_collapse_inner_hits_sort_missing_and_track_scores() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let mapping = json!({
        "mappings": {
            "properties": {
                "company": { "type": "keyword" },
                "rank": { "type": "long" },
                "text": { "type": "text", "analyzer": "verbatim" }
            }
        }
    });
    let (status, _, _) = send_json(&app, Method::PUT, "/chunks", Some(mapping)).await;
    assert_eq!(status, StatusCode::OK);

    let bulk = concat!(
        r#"{"index":{"_id":"a1"}}"#,
        "\n",
        r#"{"company":"ACME","rank":10,"text":"supply chain disruption"}"#,
        "\n",
        r#"{"index":{"_id":"a2"}}"#,
        "\n",
        r#"{"company":"ACME","rank":20,"text":"supply chain resilience plan"}"#,
        "\n",
        r#"{"index":{"_id":"b1"}}"#,
        "\n",
        r#"{"company":"BETA","rank":5,"text":"supply chain costs"}"#,
        "\n",
        r#"{"index":{"_id":"c_missing_rank"}}"#,
        "\n",
        r#"{"company":"GAMMA","text":"supply chain overview"}"#,
        "\n"
    );
    let (status, _) = send_raw(&app, Method::POST, "/chunks/_bulk?refresh=wait_for", bulk).await;
    assert_eq!(status, StatusCode::OK);

    // 1. sort.missing: _first vs _last, track_scores: false vs true, and "-field" shorthand
    let sort_first = json!({
        "query": { "match": { "text": "supply" } },
        "sort": [{ "rank": { "order": "asc", "missing": "_first" } }],
        "track_scores": false
    });
    let (status, res, _) = send_json(&app, Method::POST, "/chunks/_search", Some(sort_first)).await;
    assert_eq!(status, StatusCode::OK, "res={res}");
    assert_eq!(res["hits"]["hits"][0]["_id"], "c_missing_rank");
    assert!(res["hits"]["max_score"].is_null());
    assert!(res["hits"]["hits"][0]["_score"].is_null());

    let sort_desc_tracked = json!({
        "query": { "match": { "text": "supply" } },
        "sort": ["-rank"],
        "track_scores": true
    });
    let (status, res, _) = send_json(
        &app,
        Method::POST,
        "/chunks/_search",
        Some(sort_desc_tracked),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "res={res}");
    assert_eq!(res["hits"]["hits"][0]["_id"], "a2");
    assert_eq!(res["hits"]["hits"][3]["_id"], "c_missing_rank");
    assert!(res["hits"]["max_score"].as_f64().unwrap() > 0.0);
    assert!(res["hits"]["hits"][0]["_score"].as_f64().unwrap() > 0.0);

    // 2. collapse by company with inner_hits + highlight + uncollapsed total & aggs
    let collapse_req = json!({
        "query": { "match": { "text": "supply" } },
        "sort": [{ "rank": { "order": "desc", "missing": "_last" } }],
        "collapse": {
            "field": "company",
            "inner_hits": {
                "name": "top_chunks",
                "size": 2,
                "sort": [{ "rank": "asc" }],
                "highlight": { "fields": { "text": {} } }
            }
        },
        "aggs": {
            "total_docs_per_company": { "terms": { "field": "company", "size": 10 } }
        }
    });
    let (status, res, _) =
        send_json(&app, Method::POST, "/chunks/_search", Some(collapse_req)).await;
    assert_eq!(status, StatusCode::OK, "res={res}");
    // Outer total & aggs remain uncollapsed (4 docs total, 2 for ACME)
    assert_eq!(res["hits"]["total"]["value"], 4);
    assert_eq!(
        res["aggregations"]["total_docs_per_company"]["buckets"][0]["doc_count"],
        2
    );
    // Collapsed hits has 3 groups: ACME (head=a2), BETA (b1), GAMMA (c_missing_rank)
    let hits = res["hits"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 3);
    assert_eq!(hits[0]["_id"], "a2");
    assert_eq!(hits[0]["fields"]["company"][0], "ACME");
    let ih = &hits[0]["inner_hits"]["top_chunks"]["hits"];
    assert_eq!(ih["total"]["value"], 2);
    assert_eq!(ih["hits"][0]["_id"], "a1");
    assert_eq!(ih["hits"][1]["_id"], "a2");
    assert!(ih["hits"][0]["highlight"]["text"][0]
        .as_str()
        .unwrap()
        .contains("<em>supply</em>"));

    engine.shutdown().await;
}

#[tokio::test]
async fn es_compat_scroll_snapshot_date_aggs_multi_index_and_metrics() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let mapping = json!({
        "mappings": {
            "properties": {
                "tag": { "type": "keyword" },
                "published": { "type": "date" },
                "body": { "type": "text", "analyzer": "verbatim" }
            }
        }
    });
    for idx in ["idx_a", "idx_b"] {
        let (status, _, _) =
            send_json(&app, Method::PUT, &format!("/{idx}"), Some(mapping.clone())).await;
        assert_eq!(status, StatusCode::OK);
    }

    // Index docs including the zero date (0001-01-01T00:00:00Z), empty date string "", non-Z ISO timestamp, and UAX #29 tokens
    let bulk_a = concat!(
        r#"{"index":{"_id":"1"}}"#,
        "\n",
        r#"{"tag":"alpha","published":"2024-01-15T10:00:00","body":"Revenue grew 3.5% to $1,234.56 and we don't stop."}"#,
        "\n",
        r#"{"index":{"_id":"2"}}"#,
        "\n",
        r#"{"tag":"alpha","published":"2024-06-20","body":"Second alpha document."}"#,
        "\n",
        r#"{"index":{"_id":"3"}}"#,
        "\n",
        r#"{"tag":"beta","published":"0001-01-01T00:00:00Z","body":"Zero date document."}"#,
        "\n",
        r#"{"index":{"_id":"4"}}"#,
        "\n",
        r#"{"tag":"beta","published":"","body":"Empty date string document."}"#,
        "\n"
    );
    let (status, res_a) =
        send_raw(&app, Method::POST, "/idx_a/_bulk?refresh=wait_for", bulk_a).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res_a["errors"], false, "res_a={res_a}");

    let bulk_b = concat!(
        r#"{"index":{"_id":"5"}}"#,
        "\n",
        r#"{"tag":"alpha","published":"2025-02-10","body":"Cross index alpha doc."}"#,
        "\n"
    );
    let (status, res_b) =
        send_raw(&app, Method::POST, "/idx_b/_bulk?refresh=wait_for", bulk_b).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res_b["errors"], false);

    // 1. UAX #29 highlighting preserves formatted numbers & apostrophes
    let hl_req = json!({
        "query": { "match": { "body": "1,234.56 don't" } },
        "highlight": { "fields": { "body": {} } }
    });
    let (status, hl_res, _) = send_json(&app, Method::POST, "/idx_a/_search", Some(hl_req)).await;
    assert_eq!(status, StatusCode::OK);
    let frag = hl_res["hits"]["hits"][0]["highlight"]["body"][0]
        .as_str()
        .unwrap();
    assert!(frag.contains("<em>1,234.56</em>"), "frag={frag}");
    assert!(frag.contains("<em>don't</em>"), "frag={frag}");

    // 2. Scroll snapshot isolation & clear
    let scroll_start = json!({
        "size": 2,
        "query": { "match_all": {} },
        "sort": ["_id"]
    });
    let (status, p1, _) = send_json(
        &app,
        Method::POST,
        "/idx_a/_search?scroll=1m",
        Some(scroll_start),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "p1={p1}");
    let scroll_id = p1["_scroll_id"].as_str().unwrap().to_string();
    assert_eq!(p1["hits"]["total"]["value"], 4);
    assert_eq!(p1["hits"]["hits"].as_array().unwrap().len(), 2);
    assert_eq!(p1["hits"]["hits"][0]["_id"], "1");
    assert_eq!(p1["hits"]["hits"][1]["_id"], "2");

    // Mutate idx_a mid-scroll: add doc "2b" and delete doc "4" — pinned scroll snapshot must still yield "3" and "4"!
    let (status, _, _) = send_json(
        &app,
        Method::PUT,
        "/idx_a/_doc/2b?refresh=wait_for",
        Some(json!({ "tag": "late", "body": "inserted mid scroll" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, _, _) =
        send_json(&app, Method::DELETE, "/idx_a/_doc/4?refresh=wait_for", None).await;
    assert_eq!(status, StatusCode::OK);

    let (status, p2, _) = send_json(
        &app,
        Method::POST,
        "/_search/scroll",
        Some(json!({ "scroll_id": scroll_id, "scroll": "1m" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "p2={p2}");
    let p2_hits = p2["hits"]["hits"].as_array().unwrap();
    assert_eq!(p2_hits.len(), 2);
    assert_eq!(p2_hits[0]["_id"], "3");
    assert_eq!(p2_hits[1]["_id"], "4");

    // Page 3 is exhausted (0 hits)
    let (status, p3, _) = send_json(
        &app,
        Method::POST,
        "/_search/scroll",
        Some(json!({ "scroll_id": scroll_id })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(p3["hits"]["hits"].as_array().unwrap().len(), 0);

    // Clear scroll -> succeeded: true, num_freed: 1; reusing returns 404
    let (status, clr, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/_search/scroll/{scroll_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(clr["succeeded"], true);
    assert_eq!(clr["num_freed"], 1);

    let (status, _, _) = send_json(
        &app,
        Method::POST,
        "/_search/scroll",
        Some(json!({ "scroll_id": scroll_id })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // 3. Multi-index aggregation merging + date_range + value_count + extended_bounds
    let multi_agg = json!({
        "size": 0,
        "query": { "match_all": {} },
        "aggs": {
            "tags": { "terms": { "field": "tag", "size": 10 } },
            "pub_count": { "value_count": { "field": "published" } },
            "by_period": {
                "date_range": {
                    "field": "published",
                    "ranges": [
                        { "key": "before_2024", "to": "2024-01-01" },
                        { "key": "in_2024", "from": "2024-01-01", "to": "2025-01-01" },
                        { "key": "from_2025", "from": "2025-01-01" }
                    ]
                }
            },
            "by_year": {
                "date_histogram": {
                    "field": "published",
                    "calendar_interval": "year",
                    "min_doc_count": 1,
                    "format": "yyyy"
                }
            }
        }
    });
    let (status, ma, _) =
        send_json(&app, Method::POST, "/idx_a,idx_b/_search", Some(multi_agg)).await;
    assert_eq!(status, StatusCode::OK, "ma={ma}");
    // alpha appears twice in idx_a and once in idx_b -> merged count = 3
    let tag_buckets = ma["aggregations"]["tags"]["buckets"].as_array().unwrap();
    assert_eq!(tag_buckets[0]["key"], "alpha");
    assert_eq!(tag_buckets[0]["doc_count"], 3);
    // value_count on published: 3 in idx_a (docs 1,2,3; 2b has none, 4 deleted) + 1 in idx_b = 4
    assert_eq!(ma["aggregations"]["pub_count"]["value"], 4);
    // date_range merged across both indexes: before_2024=1 (doc 3), in_2024=2 (docs 1,2), from_2025=1 (doc 5)
    let dr_buckets = ma["aggregations"]["by_period"]["buckets"]
        .as_array()
        .unwrap();
    assert_eq!(dr_buckets.len(), 3);
    assert_eq!(dr_buckets[0]["key"], "before_2024");
    assert_eq!(dr_buckets[0]["doc_count"], 1);
    assert_eq!(dr_buckets[1]["key"], "in_2024");
    assert_eq!(dr_buckets[1]["doc_count"], 2);
    assert_eq!(dr_buckets[2]["key"], "from_2025");
    assert_eq!(dr_buckets[2]["doc_count"], 1);

    // 4. /_metrics Prometheus exposition
    let req = Request::builder()
        .method(Method::GET)
        .uri("/_metrics")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        body.contains("tantivy_server_index_document_count{index=\"idx_a\"}"),
        "body={body}"
    );
    assert!(
        body.contains("tantivy_server_active_scrolls 0"),
        "body={body}"
    );

    engine.shutdown().await;
}

#[tokio::test]
async fn es_compat_iana_dst_timezones_and_java_date_formats() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let mapping = json!({
        "mappings": {
            "properties": {
                "ts": { "type": "date" }
            }
        }
    });
    let (status, _, _) = send_json(&app, Method::PUT, "/events", Some(mapping)).await;
    assert_eq!(status, StatusCode::OK);

    // 2024-01-15T04:30:00Z is 2024-01-14 23:30 EST (-05:00)
    // 2024-07-01T03:30:00Z is 2024-06-30 23:30 EDT (-04:00)
    // 2024-07-01T04:30:00Z is 2024-07-01 00:30 EDT (-04:00)
    let bulk = concat!(
        r#"{"index":{"_id":"w1"}}"#,
        "\n",
        r#"{"ts":"2024-01-15T04:30:00Z"}"#,
        "\n",
        r#"{"index":{"_id":"s1"}}"#,
        "\n",
        r#"{"ts":"2024-07-01T03:30:00Z"}"#,
        "\n",
        r#"{"index":{"_id":"s2"}}"#,
        "\n",
        r#"{"ts":"2024-07-01T04:30:00Z"}"#,
        "\n"
    );
    let (status, _) = send_raw(&app, Method::POST, "/events/_bulk?refresh=wait_for", bulk).await;
    assert_eq!(status, StatusCode::OK);

    let req = json!({
        "size": 0,
        "query": { "match_all": {} },
        "aggs": {
            "by_day_ny": {
                "date_histogram": {
                    "field": "ts",
                    "calendar_interval": "day",
                    "time_zone": "America/New_York",
                    "min_doc_count": 1,
                    "format": "yyyy-MM-dd XXX"
                }
            },
            "summer_range_ny": {
                "date_range": {
                    "field": "ts",
                    "time_zone": "America/New_York",
                    "ranges": [
                        { "key": "before_jul", "to": "2024-07-01" },
                        { "key": "from_jul", "from": "2024-07-01" }
                    ]
                }
            }
        }
    });
    let (status, res, _) = send_json(&app, Method::POST, "/events/_search", Some(req)).await;
    assert_eq!(status, StatusCode::OK, "res={res}");

    let days = res["aggregations"]["by_day_ny"]["buckets"]
        .as_array()
        .unwrap();
    assert_eq!(days.len(), 3, "days={days:?}");
    // EST (-05:00) in January, EDT (-04:00) in June/July!
    assert_eq!(days[0]["key_as_string"], "2024-01-14 -05:00");
    assert_eq!(days[0]["doc_count"], 1);
    assert_eq!(days[1]["key_as_string"], "2024-06-30 -04:00");
    assert_eq!(days[1]["doc_count"], 1);
    assert_eq!(days[2]["key_as_string"], "2024-07-01 -04:00");
    assert_eq!(days[2]["doc_count"], 1);

    // Naive "2024-07-01" in America/New_York is 2024-07-01T00:00:00-04:00 (= 04:00Z),
    // so s1 (03:30Z) falls in before_jul (count=2) and s2 (04:30Z) falls in from_jul (count=1)!
    let dr = res["aggregations"]["summer_range_ny"]["buckets"]
        .as_array()
        .unwrap();
    assert_eq!(dr[0]["key"], "before_jul");
    assert_eq!(dr[0]["doc_count"], 2);
    assert_eq!(dr[1]["key"], "from_jul");
    assert_eq!(dr[1]["doc_count"], 1);

    engine.shutdown().await;
}

#[tokio::test]
async fn snapshot_errors_distinguish_stored_manifests_from_request_bodies() {
    let data = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let cfg = BackupConfig {
        store: backup.path().display().to_string(),
        ..Default::default()
    };
    let (app, engine) = test_app_with_backup(&data, Some(cfg));
    let dir = backup.path().join("broken");
    std::fs::create_dir(&dir).unwrap();
    for manifest in [
        "{",
        r#"{"snapshot":"broken","timestamp":"2025-01-01T00:00:00Z","indexes":[]}"#,
    ] {
        std::fs::write(dir.join("manifest.json"), manifest).unwrap();
        for (method, uri) in [
            (Method::GET, "/_snapshot/broken/_status"),
            (Method::POST, "/_snapshot/broken/_restore"),
        ] {
            let (status, body, _) = send_json(&app, method, uri, None).await;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{uri} {body}");
            assert_eq!(body["error"]["type"], "internal_server_error");
        }
    }

    let (status, body) = send_raw(&app, Method::POST, "/_snapshot/broken/_restore", "{").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["type"], "parsing_exception");
    let (status, _, _) = send_json(&app, Method::GET, "/_snapshot/absent/_status", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    engine.shutdown().await;
}

async fn wait_snapshot(app: &axum::Router, name: &str, expected: &str) -> Value {
    let uri = format!("/_snapshot/{name}/_status");
    for _ in 0..100 {
        let body = request_ok(app, Method::GET, &uri, None).await;
        if body["status"] != "running" {
            assert_eq!(body["status"], expected, "{body}");
            return body;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("snapshot {name} timed out");
}

#[tokio::test]
async fn retention_validates_all_survivors_before_deleting_any_snapshot() {
    let data = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let cfg = BackupConfig {
        store: backup.path().display().to_string(),
        retention_count: 2,
        ..Default::default()
    };
    let (app, engine) = test_app_with_backup(&data, Some(cfg));
    request_ok(&app, Method::PUT, "/docs", None).await;
    for name in ["a", "b", "c"] {
        request_ok(&app, Method::POST, &format!("/_snapshot/{name}"), None).await;
        wait_snapshot(&app, name, "completed").await;
        if name == "b" {
            std::fs::write(backup.path().join("b/manifest.json"), "{").unwrap();
        }
    }
    // Even a snapshot without shared blobs needs a valid manifest.
    request_ok(&app, Method::POST, "/_snapshot/a/_restore", None).await;
    assert!(backup.path().join("b/manifest.json").is_file());

    // A readable manifest with a missing or truncated object is also unsafe.
    std::fs::remove_file(backup.path().join("c/docs/meta.json")).unwrap();
    request_ok(&app, Method::POST, "/_snapshot/d", None).await;
    wait_snapshot(&app, "d", "completed").await;
    assert!(backup.path().join("a/manifest.json").is_file());
    std::fs::write(backup.path().join("d/docs/meta.json"), "").unwrap();
    request_ok(&app, Method::POST, "/_snapshot/e", None).await;
    wait_snapshot(&app, "e", "completed").await;
    assert!(backup.path().join("a/manifest.json").is_file());

    // Once both retained snapshots are healthy, normal pruning resumes.
    request_ok(&app, Method::POST, "/_snapshot/f", None).await;
    wait_snapshot(&app, "f", "completed").await;
    let list = request_ok(&app, Method::GET, "/_snapshot", None).await;
    let kept: Vec<_> = list["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["name"].as_str().unwrap())
        .collect();
    assert_eq!(kept, ["f", "e"]);
    engine.shutdown().await;
}

#[tokio::test]
async fn multi_index_restore_validates_the_last_index_before_replacing_the_first() {
    let data = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let cfg = BackupConfig {
        store: backup.path().display().to_string(),
        ..Default::default()
    };
    let (app, engine) = test_app_with_backup(&data, Some(cfg));
    for name in ["first", "second"] {
        request_ok(&app, Method::PUT, &format!("/{name}"), None).await;
        request_ok(
            &app,
            Method::PUT,
            &format!("/{name}/_doc/1?refresh=true"),
            Some(json!({"v":1})),
        )
        .await;
    }
    request_ok(&app, Method::POST, "/_snapshot/both", None).await;
    wait_snapshot(&app, "both", "completed").await;
    for name in ["first", "second"] {
        request_ok(
            &app,
            Method::PUT,
            &format!("/{name}/_doc/1?refresh=true"),
            Some(json!({"v":2})),
        )
        .await;
    }
    let path = backup.path().join("both/second/meta.json");
    let original = std::fs::read(&path).unwrap();
    std::fs::write(&path, "damaged").unwrap();
    for (expected_status, expected_version) in
        [(StatusCode::INTERNAL_SERVER_ERROR, 2), (StatusCode::OK, 1)]
    {
        let (status, body, _) =
            send_json(&app, Method::POST, "/_snapshot/both/_restore", None).await;
        assert_eq!(status, expected_status, "{body}");
        for name in ["first", "second"] {
            let doc = request_ok(&app, Method::GET, &format!("/{name}/_doc/1"), None).await;
            assert_eq!(doc["_source"]["v"], expected_version);
        }
        std::fs::write(&path, &original).unwrap();
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn snapshot_retention_preserves_names_containing_the_temp_prefix() {
    let data = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let cfg = BackupConfig {
        store: backup.path().display().to_string(),
        ..Default::default()
    };
    let (app, engine) = test_app_with_backup(&data, Some(cfg));
    request_ok(&app, Method::PUT, "/docs", None).await;
    request_ok(&app, Method::PUT, "/docs/_doc/1", Some(json!({"value":1}))).await;
    request_ok(&app, Method::POST, "/_snapshot/daily.tmp-1", None).await;
    let snapshot = wait_snapshot(&app, "daily.tmp-1", "completed").await;
    let files = snapshot["manifest"]["indexes"][0]["files"]
        .as_array()
        .unwrap();
    assert!(files.iter().any(|file| file["shared"] == true));
    for file in files {
        assert!(
            backup
                .path()
                .join(file["object_path"].as_str().unwrap())
                .is_file(),
            "{file}"
        );
    }
    let list = request_ok(&app, Method::GET, "/_snapshot", None).await;
    assert_eq!(list["snapshots"][0]["name"], "daily.tmp-1");
    request_ok(&app, Method::DELETE, "/docs", None).await;
    request_ok(&app, Method::POST, "/_snapshot/daily.tmp-1/_restore", None).await;
    let doc = request_ok(&app, Method::GET, "/docs/_doc/1", None).await;
    assert_eq!(doc["_source"]["value"], 1);
    engine.shutdown().await;
}

#[tokio::test]
async fn snapshot_names_can_be_retried_until_publication() {
    let data = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let cfg = BackupConfig {
        store: backup.path().display().to_string(),
        ..Default::default()
    };
    let (app, engine) = test_app_with_backup(&data, Some(cfg));
    let uri = "/_snapshot/retry";
    let req = Some(json!({"indexes":["docs"]}));
    request_ok(&app, Method::POST, uri, req.clone()).await;
    wait_snapshot(&app, "retry", "failed").await;

    // Fail after some private files have been uploaded. Only objects created
    // by this attempt should be removed, including when the failure is a conflict.
    request_ok(&app, Method::PUT, "/docs", None).await;
    let dir = backup.path().join("retry/docs");
    std::fs::create_dir_all(&dir).unwrap();
    let conflict = dir.join("tantivy_server_meta.json");
    std::fs::write(&conflict, "pre-existing").unwrap();
    request_ok(&app, Method::POST, uri, req.clone()).await;
    let failed = wait_snapshot(&app, "retry", "failed").await;
    assert!(failed["error"].as_str().unwrap().contains("already exists"));
    assert_eq!(std::fs::read_to_string(&conflict).unwrap(), "pre-existing");
    assert!(!dir.join("meta.json").exists());
    std::fs::remove_file(conflict).unwrap();

    request_ok(&app, Method::POST, uri, req.clone()).await;
    let completed = wait_snapshot(&app, "retry", "completed").await;
    let (status, _, _) = send_json(&app, Method::POST, uri, req).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(wait_snapshot(&app, "retry", "completed").await, completed);
    let list = request_ok(&app, Method::GET, "/_snapshot", None).await;
    assert_eq!(list["snapshots"][0]["status"], "completed");
    engine.shutdown().await;
}

#[tokio::test]
async fn es_compat_snapshots_incremental_dedup_restore_retention_and_metrics() {
    let data_tmp = TempDir::new().unwrap();
    let backup_tmp = TempDir::new().unwrap();

    let backup_cfg = BackupConfig {
        store: format!("file://{}", backup_tmp.path().display()),
        retention_count: 2,
        ..Default::default()
    };
    let (app, engine) = test_app_with_backup(&data_tmp, Some(backup_cfg));

    // Create index & ingest docs
    let (status, _, _) = send_json(
        &app,
        Method::PUT,
        "/docs",
        Some(json!({ "mappings": { "properties": { "title": { "type": "text", "analyzer": "verbatim" } } } })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let bulk = concat!(
        r#"{"index":{"_id":"1"}}"#,
        "\n",
        r#"{"title":"quarterly revenue report"}"#,
        "\n",
        r#"{"index":{"_id":"2"}}"#,
        "\n",
        r#"{"title":"annual supply chain report"}"#,
        "\n"
    );
    let (status, _) = send_raw(&app, Method::POST, "/docs/_bulk?refresh=wait_for", bulk).await;
    assert_eq!(status, StatusCode::OK);

    // 1. Trigger snap1 (202 Accepted)
    let (status, acc, _) = send_json(&app, Method::POST, "/_snapshot/snap1", None).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(acc["accepted"], true);
    assert_eq!(acc["status_url"], "/_snapshot/snap1/_status");

    let s1 = wait_snapshot(&app, "snap1", "completed").await;
    assert_eq!(s1["manifest"]["format_version"], 2);
    assert_eq!(s1["manifest"]["indexes"][0]["document_count"], 2);
    assert!(
        s1["manifest"]["indexes"][0]["bytes_uploaded"]
            .as_u64()
            .unwrap()
            > 0
    );

    // 2. A second snapshot without changes must reuse immutable Tantivy segments.
    // The literal "%2F" in the name must survive create, status, and restore.
    let (status, accepted, _) = send_json(&app, Method::POST, "/_snapshot/snap%252F2", None).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(accepted["snapshot"], "snap%2F2");
    assert_eq!(accepted["status_url"], "/_snapshot/snap%252F2/_status");
    let s2 = wait_snapshot(&app, "snap%252F2", "completed").await;
    assert!(
        s2["manifest"]["indexes"][0]["bytes_reused"]
            .as_u64()
            .unwrap()
            > 0,
        "expected incremental segment dedup: {s2}"
    );

    // 3. Delete index completely, then restore from the second snapshot.
    let (status, _, _) = send_json(&app, Method::DELETE, "/docs", None).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = send_json(&app, Method::GET, "/docs/_count", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, restored, _) =
        send_json(&app, Method::POST, "/_snapshot/snap%252F2/_restore", None).await;
    assert_eq!(status, StatusCode::OK, "restored={restored}");
    assert_eq!(restored["accepted"], true);

    let (status, cnt, _) = send_json(&app, Method::GET, "/docs/_count", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cnt["count"], 2);

    let (status, sr, _) = send_json(
        &app,
        Method::POST,
        "/docs/_search",
        Some(json!({ "query": { "match": { "title": "supply chain" } } })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(sr["hits"]["total"]["value"], 1);
    assert_eq!(sr["hits"]["hits"][0]["_id"], "2");

    // 4. Trigger snap3 -> retention_count=2 prunes oldest snapshot (snap1)
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let (status, _, _) = send_json(&app, Method::POST, "/_snapshot/snap3", None).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    wait_snapshot(&app, "snap3", "completed").await;

    let (status, list, _) = send_json(&app, Method::GET, "/_snapshot", None).await;
    assert_eq!(status, StatusCode::OK);
    let snaps = list["snapshots"].as_array().unwrap();
    assert_eq!(snaps.len(), 2, "snaps={snaps:?}");

    // 5. Verify full Prometheus metrics (HTTP requests, latency histograms, index ops, search, backups)
    let req = Request::builder()
        .method(Method::GET)
        .uri("/_metrics")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let prom = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        prom.contains("tantivy_server_http_requests_total{"),
        "prom={prom}"
    );
    assert!(
        prom.contains("tantivy_server_http_request_duration_seconds_bucket{"),
        "prom={prom}"
    );
    assert!(
        prom.contains("tantivy_server_index_operations_total{index=\"docs\""),
        "prom={prom}"
    );
    assert!(
        prom.contains("tantivy_server_search_total{index=\"docs\"}"),
        "prom={prom}"
    );
    assert!(
        prom.contains("tantivy_server_backup_runs_total{status=\"completed\"} 3"),
        "prom={prom}"
    );

    engine.shutdown().await;
}

#[tokio::test]
async fn document_write_responses_preserve_aliases_and_status_codes() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine
        .create_index("docs", Default::default())
        .await
        .unwrap();
    let (status, _, _) = send_json(&app, Method::PUT, "/docs/_alias/live", None).await;
    assert_eq!(status, StatusCode::OK);

    for (path, index_field, id_field, index) in [
        ("/live/_doc", "_index", "_id", "docs"),
        ("/v1/indexes/live/documents", "index", "id", "live"),
    ] {
        let (status, body, _) = send_json(&app, Method::POST, path, Some(json!({}))).await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(body[index_field], index);
        assert_eq!(body["result"], "created");
        uuid::Uuid::parse_str(body[id_field].as_str().unwrap()).unwrap();
    }

    let create = "/live/_create/x";
    let es = "/live/_doc/x";
    let update = "/live/_update/x";
    let v1 = "/v1/indexes/live/documents/x";
    let upsert = json!({"doc": {"n": 1}, "doc_as_upsert": true});
    let patch = json!({"doc": {"n": 2}, "upsert": true});
    for (method, path, body, status, result) in [
        (Method::PUT, create, Some(json!({})), 201, "created"),
        (Method::PUT, es, Some(json!({})), 200, "updated"),
        (Method::DELETE, es, None, 200, "deleted"),
        (Method::DELETE, es, None, 404, "not_found"),
        (Method::POST, update, Some(upsert), 200, "created"),
        (Method::PUT, v1, Some(json!({})), 200, "updated"),
        (Method::DELETE, v1, None, 200, "deleted"),
        (Method::DELETE, v1, None, 200, "not_found"),
        (Method::PATCH, v1, Some(patch), 200, "created"),
    ] {
        let (actual, response, _) = send_json(&app, method, path, body).await;
        assert_eq!(actual.as_u16(), status, "{path}: {response}");
        let expected = if path == v1 {
            json!({"index": "live", "id": "x", "result": result})
        } else {
            json!({"_index": "docs", "_id": "x", "result": result})
        };
        assert_eq!(response, expected, "{path}");
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn native_v1_api_e2e() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    // Create & list index via /v1
    let (status, created, _) = send_json(
        &app,
        Method::PUT,
        "/v1/indexes/notes",
        Some(json!({ "mappings": { "properties": { "body": { "type": "text", "analyzer": "verbatim" }, "tag": { "type": "keyword" } } } })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(created["name"], "notes");

    let (status, list, _) = send_json(&app, Method::GET, "/v1/indexes", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list.as_array().unwrap().len(), 1);

    // Put, get, patch document
    let (status, wr, _) = send_json(
        &app,
        Method::PUT,
        "/v1/indexes/notes/documents/n1",
        Some(json!({ "body": "initial draft", "tag": "v1" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(wr["result"], "created");

    let (status, up, _) = send_json(
        &app,
        Method::PATCH,
        "/v1/indexes/notes/documents/n1",
        Some(json!({ "doc": { "body": "revised final draft" } })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(up["result"], "updated");

    let (status, got, _) =
        send_json(&app, Method::GET, "/v1/indexes/notes/documents/n1", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(got["source"]["body"], "revised final draft");

    // Bulk & /v1/search
    let (status, br, _) = send_json(
        &app,
        Method::POST,
        "/v1/bulk",
        Some(json!({
            "operations": [
                { "action": "index", "index": "notes", "id": "n2", "document": { "body": "final summary", "tag": "v2" } }
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(br["errors"], false);

    let (status, sr, _) = send_json(
        &app,
        Method::POST,
        "/v1/search",
        Some(json!({ "indexes": ["notes"], "query": { "match": { "body": "final" } } })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(sr["total"], 2);

    // Delete by query & delete index
    let (status, dbq, _) = send_json(
        &app,
        Method::POST,
        "/v1/indexes/notes/delete_by_query",
        Some(json!({ "query": { "term": { "tag": "v2" } } })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(dbq["deleted"], 1);

    let (status, _, _) = send_json(&app, Method::DELETE, "/v1/indexes/notes", None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    engine.shutdown().await;
}

#[tokio::test]
async fn bulk_accepts_payloads_larger_than_axum_2mb_default_limit() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let (status, _, _) = send_json(
        &app,
        Method::PUT,
        "/bigbulk",
        Some(json!({ "mappings": { "properties": { "body": { "type": "text", "analyzer": "verbatim" } } } })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Build a ~3 MiB NDJSON bulk payload (exceeds Axum's default 2 MiB DefaultBodyLimit)
    let filler = "revenue ".repeat(8_000); // ~64 KiB per doc
    let mut payload = String::with_capacity(3_500_000);
    for i in 0..50 {
        payload.push_str(&format!("{{\"index\":{{\"_id\":\"d{i}\"}}}}\n"));
        payload.push_str(&format!("{{\"body\":\"{filler}\"}}\n"));
    }
    assert!(payload.len() > 2 * 1024 * 1024);

    let (status, resp) = send_raw(
        &app,
        Method::POST,
        "/bigbulk/_bulk?refresh=wait_for",
        &payload,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "expected 200 not 413: {resp}");
    assert_eq!(resp["errors"], false);
    assert_eq!(resp["items"].as_array().unwrap().len(), 50);

    engine.shutdown().await;
}

#[tokio::test]
async fn doc_scoped_fast_field_sort_and_explicit_score_sort_parity() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let (status, _, _) = send_json(
        &app,
        Method::PUT,
        "/reports_sort",
        Some(json!({
            "mappings": {
                "properties": {
                    "report_id": { "type": "long", "doc_values": false },
                    "document_id": {
                        "type": "text",
                        "index": false,
                        "fields": { "keyword": { "type": "keyword", "doc_values": false } }
                    },
                    "report_date": { "type": "date" },
                    "start_idx": { "type": "long" },
                    "title": { "type": "text", "index": false },
                    "text_content": { "type": "text" }
                }
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Index multiple refreshed batches so Tantivy creates multiple segments.
    for (batch_idx, report_id) in [32019325000079i64, 32019325000080i64, 32019325000081i64]
        .iter()
        .enumerate()
    {
        let mut ndjson = String::new();
        for (i, start_idx) in [400i64, 100, 300, 200].iter().enumerate() {
            ndjson.push_str(&format!(
                "{{\"index\":{{\"_id\":\"b{batch_idx}_d{i}\"}}}}\n"
            ));
            ndjson.push_str(&format!(
                "{{\"report_id\":{report_id},\"document_id\":\"doc-{report_id}\",\"report_date\":\"2025-10-31\",\"start_idx\":{start_idx},\"title\":\"10-X Chunk {i}\",\"text_content\":\"Apple reported strong gross margin expansion in Q4\"}}\n"
            ));
        }
        let (status, resp) = send_raw(
            &app,
            Method::POST,
            "/reports_sort/_bulk?refresh=wait_for",
            &ndjson,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "bulk failed: {resp}");
        assert_eq!(resp["errors"], false);
    }

    // 1. Exact doc_scoped shape sorted by start_idx asc
    let doc_scoped_req = json!({
        "size": 30,
        "from": 0,
        "_source": ["report_id", "document_id", "start_idx", "title"],
        "sort": [{"start_idx": {"order": "asc"}}],
        "query": {
            "bool": {
                "filter": [
                    {"term": {"report_id": 32019325000079i64}},
                    {"range": {"report_date": {"lte": "2099-01-02"}}}
                ],
                "must": [{"query_string": {"default_field": "text_content", "query": "\"gross margin\""}}]
            }
        }
    });
    let (status, res, _) = send_json(
        &app,
        Method::POST,
        "/reports_sort/_search",
        Some(doc_scoped_req.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 4);
    assert!(res["hits"]["max_score"].is_null());
    let hits = res["hits"]["hits"].as_array().unwrap();
    let idxs: Vec<i64> = hits
        .iter()
        .map(|h| h["_source"]["start_idx"].as_i64().unwrap())
        .collect();
    assert_eq!(idxs, vec![100, 200, 300, 400]);
    let sort_vals: Vec<i64> = hits
        .iter()
        .map(|h| h["sort"][0].as_i64().unwrap())
        .collect();
    assert_eq!(sort_vals, vec![100, 200, 300, 400]);
    assert!(hits[0]["_score"].is_null());

    // 2. Explicit sort: [{"_score": {"order": "desc"}}] uses TopDocs fast path and still emits sort array
    let mut score_sort_req = doc_scoped_req.clone();
    score_sort_req["sort"] = json!([{"_score": {"order": "desc"}}]);
    let (status, res_score, _) = send_json(
        &app,
        Method::POST,
        "/reports_sort/_search",
        Some(score_sort_req),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res_score["hits"]["total"]["value"], 4);
    assert!(res_score["hits"]["max_score"].as_f64().unwrap() > 0.0);
    let score_hits = res_score["hits"]["hits"].as_array().unwrap();
    assert_eq!(score_hits.len(), 4);
    let s0 = score_hits[0]["_score"].as_f64().unwrap();
    let sort0 = score_hits[0]["sort"][0].as_f64().unwrap();
    assert!((s0 - sort0).abs() < 1e-6);

    // 3. search_after with start_idx asc
    let mut after_req = doc_scoped_req.clone();
    after_req["size"] = json!(2);
    after_req["search_after"] = json!([200]);
    let (status, res_after, _) =
        send_json(&app, Method::POST, "/reports_sort/_search", Some(after_req)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res_after["hits"]["total"]["value"], 4);
    let after_idxs: Vec<i64> = res_after["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["_source"]["start_idx"].as_i64().unwrap())
        .collect();
    assert_eq!(after_idxs, vec![300, 400]);

    engine.shutdown().await;
}

#[tokio::test]
async fn structured_json_http_request_logging_is_flat_and_correlated() {
    use std::io;
    use std::sync::{Arc, Mutex};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::fmt::writer::MakeWriter;

    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Capture {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for Capture {
        type Writer = Capture;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let capture = Capture::default();
    let subscriber = tantivy_server::logging::build_subscriber(
        "info",
        tantivy_server::config::LogFormat::Json,
        capture.clone(),
    );

    let req = Request::builder()
        .method(Method::GET)
        .uri("/_cluster/health")
        .header("x-request-id", "trace-req-42")
        .body(Body::empty())
        .unwrap();
    let resp = app
        .clone()
        .oneshot(req)
        .with_subscriber(subscriber)
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get("x-request-id").unwrap(), "trace-req-42");

    let output = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
    let http_line = output
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .find(|v| v["message"] == "http request")
        .unwrap_or_else(|| panic!("expected http request log line, got:\n{output}"));

    assert_eq!(http_line["level"], "INFO");
    assert_eq!(http_line["request_id"], "trace-req-42");
    assert_eq!(http_line["method"], "GET");
    assert_eq!(http_line["route"], "/_cluster/health");
    assert_eq!(http_line["path"], "/_cluster/health");
    assert_eq!(http_line["status"], 200);
    assert!(http_line
        .get("duration_ms")
        .and_then(Value::as_u64)
        .is_some());
    assert!(http_line.get("fields").is_none());

    engine.shutdown().await;
}

#[tokio::test]
async fn match_phrase_prefix_ranks_typed_company_first_over_sub_industry_boost() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let company_mapping = json!({
        "settings": {
            "analysis": {
                "normalizer": {
                    "case_insensitive_normalizer": { "type": "custom", "filter": ["lowercase"] }
                }
            }
        },
        "mappings": {
            "properties": {
                "company_id": { "type": "keyword" },
                "name": {
                    "type": "text",
                    "fields": {
                        "keyword_case_insensitive": {
                            "type": "keyword",
                            "normalizer": "case_insensitive_normalizer"
                        }
                    }
                },
                "sub_industry": { "type": "text" },
                "tickers": {
                    "type": "nested",
                    "properties": { "ticker": { "type": "keyword" } }
                },
                "former_names": {
                    "type": "nested",
                    "properties": { "name": { "type": "text" } }
                }
            }
        }
    });
    let (st, _, _) = send_json(&app, Method::PUT, "/companies", Some(company_mapping)).await;
    assert_eq!(st, StatusCode::OK);

    // Seed companies for an autocomplete query: Digi Power X Inc. plus
    // electric/power utilities whose name, former_names, and sub_industry all match "power",
    // along with extra power* terms so prefix expansion mirrors Lucene MultiPhraseQuery IDF.
    let mut bulk = String::new();
    let companies = [
        (
            "1854368",
            "Digi Power X Inc.",
            "Bitcoin Mining and HPC Data Centers",
            "DGXX",
            "",
        ),
        (
            "1174169",
            "Algonquin Power & Utilities Corp.",
            "Power & Utilities",
            "AQN",
            "Algonquin Power Income Fund",
        ),
        (
            "1280452",
            "Monolithic Power Systems Inc",
            "power electronics",
            "MPWR",
            "Monolithic Power",
        ),
        (
            "887225",
            "Korea Electric Power Corporation",
            "Electric Power Generation",
            "KEP",
            "Korea Power",
        ),
        (
            "1828723",
            "Altus Power Inc",
            "Solar Power Generation",
            "AMPS",
            "Altus Power America",
        ),
        (
            "4904",
            "American Electric Power Company Inc.",
            "Electric Power Generation",
            "AEP",
            "American Power",
        ),
        (
            "100001",
            "Powerhouse Energy Group",
            "Clean Energy",
            "PHE",
            "",
        ),
        (
            "100002",
            "Powertech Industrial Systems",
            "Industrial",
            "PTI",
            "",
        ),
        (
            "100003",
            "Powerfleet Logistics Corp",
            "Telematics",
            "AIOT",
            "",
        ),
        ("100004", "Powerschool Holdings Inc", "EdTech", "PWSC", ""),
        ("100005", "Powerplay Gaming Ltd", "Gaming", "PPLY", ""),
        ("100006", "Powerdyne International", "Machinery", "PWDY", ""),
        ("100007", "Apple Inc.", "Consumer Electronics", "AAPL", ""),
        (
            "100008",
            "Microsoft Corporation",
            "Enterprise Software",
            "MSFT",
            "",
        ),
    ];
    for (company_id, name, sub, ticker, former) in companies {
        bulk.push_str(&format!("{{\"index\":{{\"_id\":\"{company_id}\"}}}}\n"));
        let former_arr = if former.is_empty() {
            json!([])
        } else {
            json!([{ "name": former }])
        };
        bulk.push_str(
            &json!({
                "company_id": company_id,
                "name": name,
                "sub_industry": sub,
                "tickers": [{ "ticker": ticker }],
                "former_names": former_arr
            })
            .to_string(),
        );
        bulk.push('\n');
    }
    let (st, _) = send_raw(&app, Method::POST, "/companies/_bulk?refresh=true", &bulk).await;
    assert_eq!(st, StatusCode::OK);

    // 1. Standalone match_phrase_prefix must score with BM25 (> 1.0) and honor boost.
    let (_, r1, _) = send_json(
        &app,
        Method::POST,
        "/companies/_search",
        Some(json!({
            "query": { "match_phrase_prefix": { "name": { "query": "digi power", "boost": 1 } } }
        })),
    )
    .await;
    let (_, r2, _) = send_json(
        &app,
        Method::POST,
        "/companies/_search",
        Some(json!({
            "query": { "match_phrase_prefix": { "name": { "query": "digi power", "boost": 2 } } }
        })),
    )
    .await;
    let s1 = r1["hits"]["hits"][0]["_score"].as_f64().unwrap();
    let s2 = r2["hits"]["hits"][0]["_score"].as_f64().unwrap();
    assert!(
        s1 > 5.0,
        "match_phrase_prefix should score via BM25, got {s1}"
    );
    assert!(
        (s2 - s1 * 2.0).abs() < 1e-3,
        "boost=2 should double match_phrase_prefix score: s1={s1}, s2={s2}"
    );

    // 2. Full company autocomplete query: "digi power" must rank Digi Power X Inc. #1.
    let autocomplete_query = json!({
        "query": {
            "bool": {
                "should": [
                    {
                        "nested": {
                            "path": "tickers",
                            "query": { "bool": { "must": [{ "term": { "tickers.ticker": { "value": "DIGI POWER", "boost": 10 } } }] } }
                        }
                    },
                    { "term": { "name.keyword_case_insensitive": { "value": "digi power", "boost": 15 } } },
                    { "match": { "name": { "query": "digi power", "boost": 2 } } },
                    { "match_phrase_prefix": { "name": { "query": "digi power", "boost": 2 } } },
                    {
                        "nested": {
                            "path": "former_names",
                            "query": { "bool": { "must": [{ "match": { "former_names.name": { "query": "digi power", "boost": 2 } } }] } }
                        }
                    },
                    { "match": { "sub_industry": { "query": "digi power", "boost": 6 } } }
                ]
            }
        },
        "size": 10
    });
    let (st, res, _) = send_json(
        &app,
        Method::POST,
        "/companies/_search",
        Some(autocomplete_query),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let hits = res["hits"]["hits"].as_array().unwrap();
    assert!(!hits.is_empty());
    assert_eq!(
        hits[0]["_id"], "1854368",
        "expected Digi Power X Inc. #1, got top hits: {hits:?}"
    );
    assert!(
        hits[0]["_score"].as_f64().unwrap() > hits[1]["_score"].as_f64().unwrap(),
        "Digi Power X Inc. should clearly outrank power-utility matches"
    );

    engine.shutdown().await;
}

#[tokio::test]
async fn source_dates_are_returned_verbatim_as_stored() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let mapping = json!({
        "mappings": {
            "properties": {
                "company_id": { "type": "long" },
                "report_date": { "type": "date" },
                "text_content": { "type": "text" }
            }
        }
    });
    let (st, _, _) = send_json(&app, Method::PUT, "/reports", Some(mapping)).await;
    assert_eq!(st, StatusCode::OK);

    let dates = [
        ("1", "2026-02-03T17:00:00-07:00"),
        ("2", "2026-02-03T19:00:00-05:00"),
        ("3", "2026-02-04T00:00:00Z"),
    ];
    for (id, dt) in dates {
        let (st, _, _) = send_json(
            &app,
            Method::PUT,
            &format!("/reports/_doc/{id}?refresh=true"),
            Some(
                json!({ "company_id": 2488, "report_date": dt, "text_content": "revenue growth" }),
            ),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
    }

    for (id, expected_dt) in dates {
        let (st, doc, _) = send_json(&app, Method::GET, &format!("/reports/_doc/{id}"), None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(doc["_source"]["report_date"], expected_dt);
    }

    let (st, res, _) = send_json(
        &app,
        Method::POST,
        "/reports/_search",
        Some(json!({
            "query": { "term": { "company_id": 2488 } },
            "sort": [{ "_id": { "order": "asc" } }],
            "size": 10
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let hits = res["hits"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 3);
    for (i, (_, expected_dt)) in dates.iter().enumerate() {
        assert_eq!(hits[i]["_source"]["report_date"], *expected_dt);
    }

    engine.shutdown().await;
}

#[tokio::test]
async fn query_string_supports_wildcards_and_not_strict_errors_and_slop_highlights() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let (st, _, _) = send_json(
        &app,
        Method::PUT,
        "/docsearch",
        Some(json!({
            "mappings": {
                "properties": {
                    "document_id": {
                        "type": "text",
                        "index": false,
                        "fields": { "keyword": { "type": "keyword" } }
                    },
                    "category": { "type": "text", "analyzer": "verbatim" },
                    "text_content": { "type": "text", "analyzer": "verbatim" }
                }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let docs = [
        ("1", "Financial", "AcmeAI committed to purchase 750MW of inference capacity under the MRA."),
        ("2", "Financial", "In addition to the Committed Capacity, AcmeAI has an option for 1.25GW."),
        ("3", "Financial", "The AcmeAI Warrant covers 33,445,026 shares; warrant exercises reduced dilution."),
        ("4", "Financial", "Warrants and warranties are governed by the agreement; uncured defaults accrue credits."),
        ("5", "Financial", "We may repay the loan early or make scheduled repayments and repaying offsets."),
        ("6", "Financial", "Only repayments and repaying obligations appear here without the base verb."),
        ("7", "Notes", "Refer to Note 8 - Balance Sheets Details for inventory balances."),
    ];
    for (id, cat, text) in docs {
        let (st, _, _) = send_json(
            &app,
            Method::PUT,
            &format!("/docsearch/_doc/{id}?refresh=true"),
            Some(json!({
                "document_id": "doc-1",
                "category": cat,
                "text_content": text
            })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
    }

    let search = |q: &str| {
        let app = app.clone();
        let q = q.to_string();
        async move {
            send_json(
                &app,
                Method::POST,
                "/docsearch/_search",
                Some(json!({
                    "query": {
                        "bool": {
                            "must": [
                                { "term": { "document_id.keyword": "doc-1" } },
                                { "query_string": { "default_field": "text_content", "query": q } }
                            ]
                        }
                    },
                    "highlight": {
                        "fields": {
                            "text_content": {
                                "pre_tags": ["<mark>"],
                                "post_tags": ["</mark>"]
                            }
                        }
                    },
                    "size": 10
                })),
            )
            .await
        }
    };

    // 1. Lowercase & mixed-case trailing prefixes
    let (st, res, _) = search("warran*").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 2);
    let (st, res, _) = search("Warran*").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 2);
    let (st, res, _) = search("AcmeA*").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 3);
    let (st, res, _) = search("uncur*").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 1);
    let (st, res, _) = search("repay*").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 2);

    // 2. General wildcards (`*` infix and `?`) match and highlight
    let (st, res, _) = search("warr*t").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 1);
    let hl = res["hits"]["hits"][0]["highlight"]["text_content"][0]
        .as_str()
        .unwrap();
    assert!(hl.contains("<mark>Warrant</mark>") || hl.contains("<mark>warrant</mark>"));

    let (st, res, _) = search("warran?").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 1);

    // 3. Boolean AND NOT, NOT, -, AND -, +... -..., pure NOT
    for (q, expected) in [
        ("AcmeAI AND NOT warrant", 2),
        ("AcmeAI AND NOT zirconium", 3),
        ("AcmeAI NOT warrant", 2),
        ("AcmeAI -warrant", 2),
        ("AcmeAI AND -warrant", 2),
        ("+AcmeAI -warrant", 2),
        ("NOT warrant", 6),
        ("Note 8 - Balance", 1), // standalone hyphen does NOT exclude "Balance"
        ("category:Notes Balance", 1),
    ] {
        let (st, res, _) = search(q).await;
        assert_eq!(st, StatusCode::OK, "query={q} body={res}");
        assert_eq!(
            res["hits"]["total"]["value"], expected,
            "query={q} body={res}"
        );
    }

    // 4. Invalid bracket proximity & malformed syntax MUST return HTTP 400 (never silent "8" hits!)
    for bad in [
        "[AcmeAI capacity]~8",
        "[zirconium horseradish]~8",
        "[AcmeAI capacity]",
        "AcmeAI AND",
        "OR AcmeAI",
        "(AcmeAI",
        "AcmeAI)",
        "\"unterminated phrase",
        "category:",
        "()",
    ] {
        let (st, res, _) = search(bad).await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "expected 400 for {bad}, got {res}"
        );
        assert_eq!(res["error"]["type"], "parsing_exception");
    }

    // 5. Quoted phrase proximity highlights transposed matches (e.g. "Capacity, AcmeAI" for "AcmeAI capacity"~2)
    let (st, res, _) = search("\"AcmeAI capacity\"~2").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 1);
    let hl = res["hits"]["hits"][0]["highlight"]["text_content"][0]
        .as_str()
        .expect("transposed phrase-slop hit must include highlight");
    assert!(
        hl.contains("<mark>Capacity</mark>"),
        "missing Capacity mark in: {hl}"
    );
    assert!(
        hl.contains("<mark>AcmeAI</mark>"),
        "missing AcmeAI mark in: {hl}"
    );

    engine.shutdown().await;
}

#[tokio::test]
async fn bulk_responses_follow_input_order_across_indexes() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    for name in ["z", "a"] {
        engine.create_index(name, Default::default()).await.unwrap();
    }
    let payload = r#"{"index":{"_index":"z","_id":"first"}}
{}
{"index":{"_index":"a","_id":"second"}}
{}
{"index":{"_index":"z","_id":"third"}}
{}
"#;
    let (status, body) = send_raw(&app, Method::POST, "/_bulk", payload).await;
    assert_eq!(status, StatusCode::OK);
    let ids: Vec<_> = body["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["index"]["_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["first", "second", "third"]);
    engine.shutdown().await;
}

#[tokio::test]
async fn bulk_actions_through_an_alias_share_the_concrete_index_order() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine.create_index("z", Default::default()).await.unwrap();
    let index = engine.get_index("z").await.unwrap();
    let (status, _, _) = send_json(&app, Method::PUT, "/z/_alias/a", None).await;
    assert_eq!(status, StatusCode::OK);
    let payload = r#"{"create":{"_index":"z","_id":"same"}}
{"a":1}
{"update":{"_index":"a","_id":"same"}}
{"doc":{"b":2}}
{"create":{"_index":"z","_id":"same"}}
{}
"#;
    let (status, body) = send_raw(&app, Method::POST, "/_bulk", payload).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body["took"].is_u64());
    assert_eq!(body["errors"], true);
    assert_eq!(
        body["items"],
        json!([
            {"create": {"_index":"z","_id":"same","status":201,"result":"created"}},
            {"update": {"_index":"z","_id":"same","status":200,"result":"updated"}},
            {"create": {"_index":"z","_id":"same","status":409,"error":{
                "type":"version_conflict_engine_exception","reason":"document already exists"
            }}}
        ])
    );
    let doc = index.get_document("same").await.unwrap();
    assert_eq!(doc, Some(json!({"a":1, "b":2})));
    engine.shutdown().await;
}

#[tokio::test]
async fn missing_bulk_delete_is_a_result_not_a_batch_error() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine
        .create_index("docs", Default::default())
        .await
        .unwrap();
    let payload = r#"{"index":{"_id":"x"}}
{}
{"delete":{"_id":"x"}}
{"delete":{"_id":"x"}}
"#;
    let (status, body) = send_raw(&app, Method::PUT, "/docs/_bulk", payload).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["errors"], false);
    assert_eq!(
        body["items"],
        json!([
            {"index": {"_index":"docs","_id":"x","status":201,"result":"created"}},
            {"delete": {"_index":"docs","_id":"x","status":200,"result":"deleted"}},
            {"delete": {"_index":"docs","_id":"x","status":404,"result":"not_found"}}
        ])
    );
    engine.shutdown().await;
}

#[tokio::test]
async fn boundary_ambiguous_writes_are_rejected_but_search_fans_out() {
    use tantivy_server::engine::AliasOp;
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    for index in ["one", "two"] {
        engine
            .create_index(index, Default::default())
            .await
            .unwrap();
        engine
            .update_aliases(vec![AliasOp::Add {
                index: index.into(),
                alias: "both".into(),
            }])
            .await
            .unwrap();
    }
    let (status, _, _) = send_json(&app, Method::PUT, "/both/_doc/x", Some(json!({}))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, body) = send_raw(
        &app,
        Method::POST,
        "/_bulk",
        "{\"index\":{\"_index\":\"both\",\"_id\":\"y\"}}\n{}\n",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["items"][0]["index"]["status"], 400);
    assert_eq!(
        body["items"][0]["index"]["error"]["type"],
        "illegal_argument_exception"
    );
    let (status, res, _) = send_json(&app, Method::POST, "/both/_search", Some(json!({}))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res["_shards"]["total"], 2);
    assert_eq!(res["hits"]["total"]["value"], 0);
    engine.shutdown().await;
}

#[tokio::test]
async fn boundary_missing_bulk_target_does_not_hide_completed_items() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine.create_index("a", Default::default()).await.unwrap();
    let payload = r#"{"index":{"_index":"a","_id":"x"}}
{}
{"create":{"_index":"missing","_id":"y"}}
{}
{"index":{"_index":"a","_id":"z"}}
{}
"#;
    let (status, response) = send_raw(&app, Method::POST, "/_bulk", payload).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response["errors"], true);
    let items = &response["items"];
    assert_eq!(items[0]["index"]["status"], 201);
    assert_eq!(items[1]["create"]["status"], 404);
    assert_eq!(
        items[1]["create"]["error"]["type"],
        "index_not_found_exception"
    );
    assert_eq!(items[2]["index"]["status"], 201);
    engine.shutdown().await;
}

#[tokio::test]
async fn boundary_v1_omits_untracked_totals() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine.create_index("a", Default::default()).await.unwrap();
    let (status, _, _) = send_json(&app, Method::PUT, "/a/_doc/x", Some(json!({"a":1}))).await;
    assert_eq!(status, StatusCode::CREATED);
    let query = json!({"indexes":["a"],"track_total_hits":false});
    let (status, response, _) = send_json(&app, Method::POST, "/v1/search", Some(query)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response["hits"][0]["id"], "x");
    assert!(response.get("total").is_none(), "{response}");
    engine.shutdown().await;
}

#[tokio::test]
async fn es_and_v1_bulk_metrics_count_only_items_without_errors() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine
        .create_index("docs", Default::default())
        .await
        .unwrap();
    let payload = r#"{"create":{"_id":"x"}}
{}
{"update":{"_id":"x"}}
{"doc":{"n":1}}
{"create":{"_id":"x"}}
{}
"#;
    let (status, es) = send_raw(&app, Method::POST, "/docs/_bulk", payload).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(es["errors"], true);

    let body = json!({"operations":[
        {"action":"index","index":"docs","id":"y","document":{}},
        {"action":"create","index":"docs","id":"y","document":{}},
        {"action":"delete","index":"docs","id":"missing"}
    ]});
    let (status, v1, _) = send_json(&app, Method::POST, "/v1/bulk", Some(body)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v1["errors"], true);
    assert!(v1["took_ms"].is_u64());
    assert_eq!(
        v1["items"],
        json!([
            {"action":"index","index":"docs","id":"y","status":201,"result":"created"},
            {"action":"create","index":"docs","id":"y","status":409,"error":{
                "type":"version_conflict_engine_exception","reason":"document already exists"
            }},
            {"action":"delete","index":"docs","id":"missing","status":404,"result":"not_found"}
        ])
    );

    let request = Request::get("/_metrics").body(Body::empty()).unwrap();
    let response = app.oneshot(request).await.unwrap();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let counters: Vec<_> = std::str::from_utf8(&bytes)
        .unwrap()
        .lines()
        .filter(|line| line.starts_with("tantivy_server_index_operations_total{"))
        .collect();
    assert_eq!(
        counters,
        [
            r#"tantivy_server_index_operations_total{index="docs",operation="bulk_create"} 1"#,
            r#"tantivy_server_index_operations_total{index="docs",operation="bulk_delete"} 1"#,
            r#"tantivy_server_index_operations_total{index="docs",operation="bulk_index"} 1"#,
            r#"tantivy_server_index_operations_total{index="docs",operation="bulk_update"} 1"#,
        ]
    );
    engine.shutdown().await;
}

#[tokio::test]
async fn v1_bulk_routes_aliases_once_and_preserves_item_results() {
    use tantivy_server::engine::AliasOp;
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    for name in ["a", "b", "closed"] {
        engine.create_index(name, Default::default()).await.unwrap();
    }
    engine.close_index("closed").await.unwrap();
    engine
        .update_aliases(vec![
            AliasOp::Add {
                index: "a".into(),
                alias: "live".into(),
            },
            AliasOp::Add {
                index: "a".into(),
                alias: "both".into(),
            },
            AliasOp::Add {
                index: "b".into(),
                alias: "both".into(),
            },
        ])
        .await
        .unwrap();
    let body = json!({"operations":[
        {"action":"create","index":"live","id":"x","document":{"n":1}},
        {"action":"index","index":"missing","id":"y","document":{}},
        {"action":"create","index":"b","id":"z","document":{}},
        {"action":"create","index":"a","id":"x","document":{"n":2}},
        {"action":"index","index":"closed","id":"w","document":{}},
        {"action":"delete","index":"both","id":"x"},
        {"action":"index","index":"live","id":"x","document":{"n":3}}
    ]});
    let (status, r, _) = send_json(&app, Method::POST, "/v1/bulk", Some(body)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(r["errors"], true);
    let items = r["items"].as_array().unwrap();
    assert_eq!(items.len(), 7);
    for (item, (index, status)) in items.iter().zip([
        ("a", 201),
        ("missing", 404),
        ("b", 201),
        ("a", 409),
        ("closed", 400),
        ("both", 400),
        ("a", 200),
    ]) {
        assert_eq!(item["index"], index);
        assert_eq!(item["status"], status, "{item}");
    }
    let (status, r, _) = send_json(&app, Method::GET, "/both,a/_count", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(r["count"], 2);
    assert_eq!(r["_shards"]["total"], 2);
    let (_, r, _) = send_json(&app, Method::GET, "/a/_doc/x", None).await;
    assert_eq!(r["_source"]["n"], 3);
    engine.shutdown().await;
}

#[tokio::test]
async fn v1_and_es_share_collapsed_hits_and_keep_their_response_formats() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    for (name, id) in [("one", "a"), ("two", "b")] {
        let mappings =
            json!({"mappings":{"properties":{"team":{"type":"keyword"},"rank":{"type":"long"}}}});
        let (status, _, _) =
            send_json(&app, Method::PUT, &format!("/{name}"), Some(mappings)).await;
        assert!(status.is_success());
        let document = json!({"team":"red","rank":1});
        let (status, _, _) = send_json(
            &app,
            Method::PUT,
            &format!("/{name}/_doc/{id}"),
            Some(document),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
    }
    let mut q = json!({"sort":["rank"],"track_total_hits":1,"collapse":{"field":"team","inner_hits":{"name":"members","size":2}}});
    let (status, es, _) = send_json(&app, Method::POST, "/one,two/_search", Some(q.clone())).await;
    assert_eq!(status, StatusCode::OK);
    q["indexes"] = json!(["two", "one"]);
    let (status, v1, _) = send_json(&app, Method::POST, "/v1/search", Some(q)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(es["hits"]["total"], json!({"value":1,"relation":"gte"}));
    assert_eq!(v1["total"], 1);
    let es_hit = &es["hits"]["hits"][0];
    let v1_hit = &v1["hits"][0];
    assert_eq!(v1_hit["id"], "a");
    assert_eq!(v1_hit["collapse_key"], "red");
    assert_eq!(es_hit["fields"]["team"], json!(["red"]));
    assert_eq!(v1_hit["inner_hits"], es_hit["inner_hits"]);
    assert_eq!(v1_hit["inner_hits"]["members"]["hits"]["total"]["value"], 2);
    assert_eq!(v1_hit["sort"], es_hit["sort"]);
    engine.shutdown().await;
}

#[tokio::test]
async fn cors_allows_only_configured_origins() {
    use tantivy_server::config::{AuthConfig, CorsConfig};

    for (allowed, expected) in [
        (vec![], None),
        (vec!["https://app.example"], None),
        (vec!["https://other.example"], Some("https://other.example")),
        (vec!["*"], Some("*")),
    ] {
        let dir = TempDir::new().unwrap();
        let cfg = Config {
            data: DataConfig {
                dir: dir.path().to_path_buf(),
                ..Default::default()
            },
            auth: AuthConfig {
                enabled: true,
                api_keys: vec!["test-key".into()],
            },
            cors: CorsConfig {
                allowed_origins: allowed.iter().map(|o| o.to_string()).collect(),
            },
            ..Default::default()
        };
        let engine = Arc::new(Engine::open(cfg.data.clone(), cfg.writer.clone()).unwrap());
        let app = build_router(AppState {
            engine: Arc::clone(&engine),
            config: Arc::new(cfg),
            metrics: Arc::new(Metrics::new()),
            snapshots: None,
            version: "test".to_string(),
        });
        let headers = "authorization,content-type,x-request-id";
        let preflight = Request::options("/")
            .header("access-control-request-method", "GET")
            .header("access-control-request-headers", headers);
        let authenticated = Request::get("/")
            .header("authorization", "Bearer test-key")
            .header("content-type", "application/json")
            .header("x-request-id", "cors-test");
        for (request, status) in [
            (preflight, StatusCode::OK),
            (authenticated, StatusCode::OK),
            (Request::get("/"), StatusCode::UNAUTHORIZED),
        ] {
            let req = request
                .header("origin", "https://other.example")
                .body(Body::empty())
                .unwrap();
            let method = req.method().clone();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), status, "{method} with {allowed:?}");
            let origin = resp
                .headers()
                .get("access-control-allow-origin")
                .map(|v| v.to_str().unwrap());
            assert_eq!(origin, expected, "{method} with {allowed:?}");
            if method == Method::OPTIONS && expected.is_some() {
                assert_eq!(resp.headers()["access-control-allow-headers"], headers);
            }
        }
        engine.shutdown().await;
    }
}

#[tokio::test]
async fn index_sort_setting_persists_across_reopen_and_matches_unsorted_results() {
    let tmp = TempDir::new().unwrap();
    let mappings = json!({
        "properties": {
            "report_date": { "type": "date" },
            "company_id": { "type": "long" },
            "text": { "type": "text" }
        }
    });

    // Reject invalid index.sort settings with HTTP 400.
    {
        let (app, engine) = test_app(&tmp);
        let (st, _, _) = send_json(
            &app,
            Method::PUT,
            "/bad_sort",
            Some(json!({
                "settings": { "index": { "sort": { "field": "missing_field", "order": "desc" } } },
                "mappings": mappings
            })),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);

        // Create sorted and unsorted indexes with identical mappings.
        let (st, _, _) = send_json(
            &app,
            Method::PUT,
            "/filings_sorted",
            Some(json!({
                "settings": { "index": { "sort": { "field": "report_date", "order": "desc" } } },
                "mappings": mappings
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        let (st, _, _) = send_json(
            &app,
            Method::PUT,
            "/filings_unsorted",
            Some(json!({ "mappings": mappings })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        // Confirm Tantivy persisted IndexSortByField on disk.
        let managed = engine.get_index("filings_sorted").await.unwrap();
        let (_, tantivy_idx) = managed.searcher_and_index().await.unwrap();
        let sort = tantivy_idx
            .settings()
            .sort_by_field
            .as_ref()
            .expect("sort_by_field should be set on Tantivy index");
        assert_eq!(sort.field, "report_date");
        assert!(sort.order.is_desc());

        // Bulk-load identical out-of-order docs (including missing dates) into both indexes.
        let mut ndjson = String::new();
        for i in 0..60 {
            let day = 1 + ((i * 7) % 28);
            let month = 1 + ((i * 5) % 12);
            let year = 2020 + (i % 5);
            let company = 100 + (i % 4);
            let body = if i % 10 == 0 {
                json!({ "company_id": company, "text": "quarterly revenue disclosure" })
            } else {
                json!({
                    "report_date": format!("{year:04}-{month:02}-{day:02}T00:00:00Z"),
                    "company_id": company,
                    "text": if i % 2 == 0 { "quarterly revenue disclosure" } else { "supply chain risk" }
                })
            };
            for idx_name in ["filings_sorted", "filings_unsorted"] {
                ndjson.push_str(&format!(
                    "{{\"index\":{{\"_index\":\"{idx_name}\",\"_id\":\"d-{i:03}\"}}}}\n{body}\n"
                ));
            }
        }
        let (st, bulk) = send_raw(&app, Method::POST, "/_bulk?refresh=true", &ndjson).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(bulk["errors"], false);

        // Delete a couple of recent docs from both indexes.
        for idx_name in ["filings_sorted", "filings_unsorted"] {
            let (st, _, _) = send_json(
                &app,
                Method::DELETE,
                &format!("/{idx_name}/_doc/d-004?refresh=true"),
                None,
            )
            .await;
            assert_eq!(st, StatusCode::OK);
        }
        engine.shutdown().await;
    }

    // Reopen from disk and verify sort_by_field persisted and results match unsorted index.
    let (app, engine) = test_app(&tmp);
    let managed = engine.get_index("filings_sorted").await.unwrap();
    let (_, tantivy_idx) = managed.searcher_and_index().await.unwrap();
    assert_eq!(
        tantivy_idx
            .settings()
            .sort_by_field
            .as_ref()
            .map(|s| (s.field.as_str(), s.order.is_desc())),
        Some(("report_date", true))
    );

    for query in [
        json!({
            "size": 10,
            "track_total_hits": false,
            "sort": [{ "report_date": { "order": "desc" } }],
            "query": { "match": { "text": "revenue" } }
        }),
        json!({
            "size": 10,
            "track_total_hits": true,
            "sort": [{ "report_date": { "order": "desc" } }],
            "query": { "bool": {
                "filter": [{ "term": { "company_id": 102 } }],
                "must": [{ "match": { "text": "revenue" } }]
            } }
        }),
        json!({
            "size": 10,
            "track_total_hits": true,
            "sort": [{ "report_date": { "order": "asc", "missing": "_last" } }],
            "query": { "match_all": {} }
        }),
    ] {
        let (st1, r_sorted, _) = send_json(
            &app,
            Method::POST,
            "/filings_sorted/_search",
            Some(query.clone()),
        )
        .await;
        let (st2, r_unsorted, _) = send_json(
            &app,
            Method::POST,
            "/filings_unsorted/_search",
            Some(query.clone()),
        )
        .await;
        assert_eq!(st1, StatusCode::OK);
        assert_eq!(st2, StatusCode::OK);
        assert_eq!(r_sorted["hits"]["total"], r_unsorted["hits"]["total"]);
        let dates = |resp: &Value| -> Vec<Value> {
            resp["hits"]["hits"]
                .as_array()
                .unwrap()
                .iter()
                .map(|h| h["sort"].clone())
                .collect()
        };
        assert_eq!(dates(&r_sorted), dates(&r_unsorted), "mismatch for {query}");
    }

    engine.shutdown().await;
}

#[tokio::test]
async fn forcemerge_disk_usage_and_stats_track_segments_and_deletes() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let create = json!({
        "mappings": {
            "properties": {
                "company_id": { "type": "long" },
                "report_date": { "type": "date" },
                "form": { "type": "keyword" },
                "text_content": { "type": "text" }
            }
        }
    });
    let (st, _, _) = send_json(&app, Method::PUT, "/filings", Some(create.clone())).await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = send_json(&app, Method::PUT, "/closed_idx", Some(create)).await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = send_json(&app, Method::POST, "/closed_idx/_close", None).await;
    assert_eq!(st, StatusCode::OK);

    // Commit 3 separate batches to produce multiple segments.
    for batch in 0..3 {
        let mut ndjson = String::new();
        for i in 0..5 {
            let id = format!("b{batch}-d{i}");
            ndjson.push_str(&format!(
                "{{\"index\":{{\"_index\":\"filings\",\"_id\":\"{id}\"}}}}\n"
            ));
            ndjson.push_str(&format!(
                "{{\"company_id\":{},\"report_date\":\"2024-0{}-15T00:00:00Z\",\"form\":\"10-K\",\"text_content\":\"quarterly revenue growth filing {id}\"}}\n",
                100 + batch,
                batch + 1
            ));
        }
        let (st, bulk) = send_raw(&app, Method::POST, "/_bulk?refresh=true", &ndjson).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(bulk["errors"], false);
    }

    // Delete 2 documents so deleted_docs > 0.
    for id in ["b0-d0", "b1-d2"] {
        let (st, _, _) = send_json(
            &app,
            Method::DELETE,
            &format!("/filings/_doc/{id}?refresh=true"),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }

    // Verify /_stats reports live docs, deleted docs, and segment count.
    let (st, stats, _) = send_json(&app, Method::GET, "/filings/_stats", None).await;
    assert_eq!(st, StatusCode::OK);
    let primaries = &stats["indices"]["filings"]["primaries"];
    assert_eq!(primaries["docs"]["count"], 13);
    assert_eq!(primaries["docs"]["deleted"], 2);
    assert!(primaries["segments"]["count"].as_u64().unwrap() >= 2);

    // Verify /_disk_usage reports component and per-field bytes.
    let (st, du, _) = send_json(&app, Method::GET, "/filings/_disk_usage", None).await;
    assert_eq!(st, StatusCode::OK);
    let fdu = &du["filings"];
    assert_eq!(fdu["num_docs"], 13);
    assert_eq!(fdu["deleted_docs"], 2);
    assert!(fdu["segments"].as_u64().unwrap() >= 2);
    assert!(fdu["store_size_in_bytes"].as_u64().unwrap() > 0);
    assert!(fdu["components"]["store_in_bytes"].as_u64().unwrap() > 0);
    assert!(fdu["components"]["fast_fields_in_bytes"].as_u64().unwrap() > 0);
    assert!(
        fdu["fields"]["text_content"]["total_in_bytes"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert!(
        fdu["fields"]["report_date"]["fast_fields_in_bytes"]
            .as_u64()
            .unwrap()
            > 0
    );

    // Global POST /_disk_usage skips closed indexes.
    let (st, all_du, _) = send_json(&app, Method::POST, "/_disk_usage", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(all_du.get("filings").is_some());
    assert!(all_du.get("closed_idx").is_none());

    // Explicit closed index errors with 400.
    let (st, _, _) = send_json(&app, Method::GET, "/closed_idx/_disk_usage", None).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    let (st, _, _) = send_json(&app, Method::POST, "/closed_idx/_forcemerge", None).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // Invalid query parameters fail with 400.
    let (st, _, _) = send_json(
        &app,
        Method::POST,
        "/filings/_forcemerge?max_num_segments=0",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    let (st, _, _) = send_json(
        &app,
        Method::POST,
        "/filings/_forcemerge?unknown_opt=true",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    let (st, _, _) = send_json(
        &app,
        Method::GET,
        "/filings/_disk_usage?unknown_opt=true",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // Expunge deletes only first.
    let (st, fm, _) = send_json(
        &app,
        Method::POST,
        "/filings/_forcemerge?only_expunge_deletes=true",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(fm["_shards"]["successful"], 1);
    let (st, du_expunged, _) = send_json(&app, Method::GET, "/filings/_disk_usage", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(du_expunged["filings"]["num_docs"], 13);
    assert_eq!(du_expunged["filings"]["deleted_docs"], 0);

    // Force merge down to 1 segment (also tests global /_forcemerge skipping closed_idx).
    let (st, fm_all, _) =
        send_json(&app, Method::POST, "/_forcemerge?max_num_segments=1", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(fm_all["_shards"]["total"], 1);

    let (st, du_after, _) = send_json(&app, Method::GET, "/filings/_disk_usage", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(du_after["filings"]["segments"], 1);
    assert_eq!(du_after["filings"]["num_docs"], 13);
    assert_eq!(du_after["filings"]["deleted_docs"], 0);
    assert_eq!(du_after["filings"]["components"]["deletes_in_bytes"], 0);

    // FastFieldWarmer should have pre-warmed the merged segment with 0 misses on immediate sort.
    let managed = engine.get_index("filings").await.unwrap();
    let (_, misses_before, _) = managed.fast_field_cache_stats().await.unwrap();
    let (st, search, _) = send_json(
        &app,
        Method::POST,
        "/filings/_search",
        Some(json!({
            "size": 5,
            "sort": [{ "report_date": { "order": "desc" } }],
            "query": { "match": { "text_content": "revenue" } }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(search["hits"]["total"]["value"], 13);
    assert_eq!(search["hits"]["hits"].as_array().unwrap().len(), 5);
    let (hits_after, misses_after, _) = managed.fast_field_cache_stats().await.unwrap();
    assert_eq!(misses_after, misses_before);
    assert!(hits_after > 0);

    engine.shutdown().await;
}

#[path = "es_compat/research.rs"]
mod research;

#[tokio::test]
async fn forcemerge_with_a_segment_cap_also_expunges_large_segments() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    let mapping = json!({"mappings":{"properties":{"n":{"type":"long"}}}});
    request_ok(&app, Method::PUT, "/docs", Some(mapping)).await;
    for (batch, size) in [10, 2, 1].into_iter().enumerate() {
        let mut data = String::new();
        for n in 0..size {
            let action = json!({"index":{"_id":format!("{batch}-{n}")}});
            data += &format!("{action}\n{}\n", json!({"n":n}));
        }
        let (_, bulk) = send_raw(&app, Method::POST, "/docs/_bulk?refresh=true", &data).await;
        assert_eq!(bulk["errors"], false, "{bulk}");
    }
    request_ok(&app, Method::DELETE, "/docs/_doc/0-0?refresh=true", None).await;
    let before = request_ok(&app, Method::GET, "/docs/_stats", None).await;
    assert_eq!(before["_all"]["primaries"]["segments"]["count"], 3);
    assert_eq!(before["_all"]["primaries"]["docs"]["deleted"], 1);
    request_ok(
        &app,
        Method::POST,
        "/docs/_forcemerge?max_num_segments=2&only_expunge_deletes=true",
        None,
    )
    .await;
    let after = request_ok(&app, Method::GET, "/docs/_stats", None).await;
    let primaries = &after["_all"]["primaries"];
    assert_eq!(primaries["segments"]["count"], 2);
    assert_eq!(primaries["docs"]["count"], 12);
    assert_eq!(primaries["docs"]["deleted"], 0);
    engine.shutdown().await;
}

#[tokio::test]
async fn forcemerge_rechecks_segments_during_background_compaction() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    let mapping = json!({"mappings":{"properties":{"body":{"type":"text"}}}});
    request_ok(&app, Method::PUT, "/docs", Some(mapping)).await;
    // The eighth commit can start an automatic merge as we request our own.
    for i in 1..=8 {
        request_ok(
            &app,
            Method::PUT,
            &format!("/docs/_doc/{i}?refresh=true"),
            Some(json!({"body":format!("term {i}")})),
        )
        .await;
    }
    request_ok(
        &app,
        Method::POST,
        "/docs/_forcemerge?max_num_segments=1",
        None,
    )
    .await;
    let stats = request_ok(&app, Method::GET, "/docs/_stats", None).await;
    assert_eq!(stats["_all"]["primaries"]["segments"]["count"], 1);
    assert_eq!(stats["_all"]["primaries"]["docs"]["count"], 8);
    let count = request_ok(&app, Method::GET, "/docs/_count", None).await;
    assert_eq!(count["count"], 8);
    engine.shutdown().await;
}

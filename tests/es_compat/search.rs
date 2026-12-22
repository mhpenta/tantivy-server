use super::*;

#[tokio::test]
async fn highlighting_prefers_rare_terms_per_index_without_changing_hit_scores() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    let text = format!(
        "Revenue revenue revenue. {} Cerebras.",
        "neutral ".repeat(15)
    );
    for (index, common) in [("reports", "revenue"), ("other", "cerebras")] {
        request_ok(
            &app,
            Method::PUT,
            &format!("/{index}"),
            Some(json!({"mappings":{"properties":{"body":{"type":"text"}}}})),
        )
        .await;
        let payload = format!(
            "{{\"index\":{{\"_id\":\"target\"}}}}\n{{\"body\":\"{text}\"}}\n{{\"index\":{{\"_id\":\"other\"}}}}\n{{\"body\":\"{common}\"}}\n"
        );
        let (_, bulk) = send_raw(
            &app,
            Method::POST,
            &format!("/{index}/_bulk?refresh=true"),
            &payload,
        )
        .await;
        assert_eq!(bulk["errors"], false, "{bulk}");
    }
    let mut query =
        json!({"query":{"query_string":{"default_field":"body","query":"revenue OR Cerebras"}}});
    let original = request_ok(&app, Method::POST, "/_search", Some(query.clone())).await;
    query["highlight"] = json!({"fields":{"body":{"fragment_size":56,"number_of_fragments":1}}});
    let mut weighted = request_ok(&app, Method::POST, "/_search", Some(query)).await;
    let mut checked = 0;
    for hit in weighted["hits"]["hits"].as_array_mut().unwrap() {
        let fragments = hit.as_object_mut().unwrap().remove("highlight").unwrap();
        if hit["_id"] == "target" {
            let expected = if hit["_index"] == "reports" {
                "<em>Cerebras</em>"
            } else {
                "<em>Revenue</em>"
            };
            let fragment = fragments["body"][0].as_str().unwrap();
            assert!(fragment.contains(expected), "{fragment}");
            checked += 1;
        }
    }
    assert_eq!(checked, 2);
    assert_eq!(original["hits"], weighted["hits"]);
    engine.shutdown().await;
}

pub(super) async fn seed(app: &axum::Router, name: &str) {
    let mapping = json!({"mappings":{"properties":{
        "body":{"type":"text"}, "company_id":{"type":"long"},
        "company":{"properties":{"name":{"type":"keyword"}, "ticker":{"type":"keyword"}}}
    }}});
    request_ok(app, Method::PUT, &format!("/{name}"), Some(mapping)).await;
    let data = r#"{"index":{"_id":"a"}}
{"company_id":1,"body":"risk risk risk risk risk","company":{"name":"Acme","ticker":"ACME"},"owners":[{"name":"Nancy","other":1},{"name":"Sam","other":2}]}
{"index":{"_id":"b"}}
{"company_id":2,"body":"risk in the market outlook plus some more really long text with terms and earnings of the fiscal year"}
{"index":{"_id":"c"}}
{"company_id":3,"body":"market earnings"}
"#;
    let (s, bulk) = send_raw(
        app,
        Method::POST,
        &format!("/{name}/_bulk?refresh=true"),
        data,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(bulk["errors"], false, "{bulk}");
}

#[tokio::test]
async fn count_honors_url_query_and_search_precedence() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    seed(&app, "extra").await;
    for (scope, expected) in [("/docs", 1), ("", 2)] {
        for (method, body) in [
            (Method::GET, None),
            (Method::POST, Some(json!({"query":{"match_none":{}}}))),
        ] {
            let search = request_ok(
                &app,
                method.clone(),
                &format!("{scope}/_search?q=company_id%3A1"),
                body.clone(),
            )
            .await;
            let count = request_ok(
                &app,
                method,
                &format!("{scope}/_count?q=company_id%3A1"),
                body,
            )
            .await;
            assert_eq!(count["count"], expected);
            assert_eq!(count["count"], search["hits"]["total"]["value"]);
        }
    }
    let body = json!({"query":{"match_none":{}}});
    let count = request_ok(&app, Method::POST, "/docs/_count", Some(body)).await;
    assert_eq!(count["count"], 0);
    engine.shutdown().await;
}

#[tokio::test]
async fn post_filter_limits_hits_and_totals_without_changing_scores_or_aggregations() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    seed(&app, "extra").await;
    for (route, indexes) in [("/docs/_search", 1), ("/_search", 2)] {
        let mut body = json!({
            "query":{"match":{"body":"risk"}},
            "aggs":{"by_company":{"terms":{"field":"company_id"}}}
        });
        let base = request_ok(&app, Method::POST, route, Some(body.clone())).await;
        assert_eq!(base["hits"]["total"]["value"], 2 * indexes);
        assert_eq!(
            base["aggregations"]["by_company"]["buckets"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        let expected = base["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .find(|h| h["_id"] == "b")
            .unwrap();
        body["post_filter"] = json!({"term":{"company_id":2}});
        for size in [0, 1] {
            body["size"] = json!(size);
            let resp = request_ok(&app, Method::POST, route, Some(body.clone())).await;
            assert_eq!(resp["hits"]["total"]["value"], indexes);
            assert_eq!(resp["aggregations"], base["aggregations"]);
            let hits = resp["hits"]["hits"].as_array().unwrap();
            assert_eq!(hits.len(), size);
            for hit in hits {
                assert_eq!(hit["_id"], "b");
                assert_eq!(hit["_score"], expected["_score"]);
            }
        }
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn post_filter_applies_before_scrolling_and_collapse() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    let mut body =
        json!({"post_filter":{"range":{"company_id":{"gte":2}}},"sort":["company_id"],"size":1});
    let first = request_ok(
        &app,
        Method::POST,
        "/docs/_search?scroll=1m",
        Some(body.clone()),
    )
    .await;
    assert_eq!(first["hits"]["total"]["value"], 2);
    assert_eq!(first["hits"]["hits"][0]["_id"], "b");
    let second = request_ok(
        &app,
        Method::POST,
        "/_search/scroll",
        Some(json!({"scroll_id":first["_scroll_id"]})),
    )
    .await;
    assert_eq!(second["hits"]["hits"][0]["_id"], "c");

    body["indexes"] = json!(["docs"]);
    body["collapse"] = json!({"field":"company_id"});
    let collapsed = request_ok(&app, Method::POST, "/v1/search", Some(body)).await;
    assert_eq!(collapsed["total"], 2);
    assert_eq!(collapsed["hits"][0]["id"], "b");
    engine.shutdown().await;
}

#[tokio::test]
async fn post_filter_preserves_internal_scoring_and_reports_errors() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    let scored = json!({"function_score":{"query":{"match":{"body":"risk"}},"min_score":0.6}});
    for size in [0, 3] {
        let body = json!({"post_filter":scored, "size":size, "sort":["company_id"]});
        let result = request_ok(&app, Method::POST, "/docs/_search", Some(body)).await;
        assert_eq!(result["hits"]["total"]["value"], 1, "{result}");
        if size > 0 {
            assert_eq!(result["hits"]["hits"][0]["_id"], "a");
        }
    }
    for filter in [
        json!({"unknown":{}}),
        json!({"function_score":{"field_value_factor":{"field":"company_id","factor":0,"modifier":"log"}}}),
    ] {
        let body = json!({"post_filter":filter});
        let (status, err, _) = send_json(&app, Method::POST, "/docs/_search", Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{err}");
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn source_filters_project_objects_and_arrays_with_and_without_highlighting() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    let expected = json!({"company":{"name":"Acme"},"owners":[{"name":"Nancy"},{"name":"Sam"}]});
    for source in [
        json!(["company.name", "owners.name"]),
        json!({"excludes":["company_id","body","company.ticker","owners.other"]}),
        json!({"includes":["company","owners.*"],"excludes":["*.ticker","owners.ot*"]}),
        json!("*.name"),
    ] {
        let mut body = json!({"query":{"match":{"body":"risk"}},"post_filter":{"term":{"company_id":1}},"_source":source});
        for highlight in [false, true] {
            if highlight {
                body["highlight"] = json!({"fields":{"body":{}}});
            }
            let result = request_ok(&app, Method::POST, "/docs/_search", Some(body.clone())).await;
            let hit = &result["hits"]["hits"][0];
            assert_eq!(hit["_source"], expected, "{body}");
            if highlight {
                assert!(hit["highlight"]["body"][0]
                    .as_str()
                    .unwrap()
                    .contains("<em>risk</em>"));
            }
        }
    }
    engine.shutdown().await;
}

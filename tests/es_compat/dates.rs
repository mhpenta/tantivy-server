use super::*;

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

    engine.shutdown().await.unwrap();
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

    engine.shutdown().await.unwrap();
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

    engine.shutdown().await.unwrap();
}

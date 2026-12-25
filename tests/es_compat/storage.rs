use super::*;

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
        let tantivy_idx = tantivy::Index::open_in_dir(tmp.path().join("filings_sorted")).unwrap();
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
        engine.shutdown().await.unwrap();
    }

    // Reopen from disk and verify sort_by_field persisted and results match unsorted index.
    let (app, engine) = test_app(&tmp);
    let tantivy_idx = tantivy::Index::open_in_dir(tmp.path().join("filings_sorted")).unwrap();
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

    engine.shutdown().await.unwrap();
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
    let cache_before = managed.fast_field_cache_stats().await.unwrap();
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
    let cache_after = managed.fast_field_cache_stats().await.unwrap();
    assert_eq!(cache_after.misses, cache_before.misses);
    assert!(cache_after.hits > 0);

    engine.shutdown().await.unwrap();
}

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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
}

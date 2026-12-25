use super::*;
use tantivy_server::engine::IndexSelection;

async fn create_reports(app: &axum::Router) {
    request_ok(app, Method::PUT, "/reports", Some(json!({
        "settings":{"analysis":{
            "analyzer":{"lower_key":{"type":"custom","tokenizer":"keyword","filter":["lowercase"]}},
            "normalizer":{"fold":{"type":"custom","filter":["lowercase"]}}
        }},
        "mappings":{"properties":{
            "body":{"type":"text","analyzer":"verbatim"},
            "en":{"type":"text","analyzer":"english"},
            "title":{"type":"text","index":false},
            "form":{"type":"text","index":false,"fields":{
                "keyword":{"type":"keyword","doc_values":false},
                "normalized":{"type":"keyword","normalizer":"fold"}
            }},
            "cik":{"type":"long"},
            "fid":{"type":"integer","doc_values":false},
            "filing_date":{"type":"date"},
            "issuer":{"properties":{"name":{"type":"keyword"}}}
        }}
    }))).await;
}

#[tokio::test]
async fn field_caps_reports_mapping_flags_and_merges_concrete_indices() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    create_reports(&app).await;
    let caps = request_ok(
        &app,
        Method::GET,
        "/reports/_field_caps?fields=title,form*,fid,issuer.*,missing",
        None,
    )
    .await;
    assert_eq!(caps["indices"], json!(["reports"]));
    let fields = &caps["fields"];
    assert_eq!(fields.as_object().unwrap().len(), 6);
    assert_eq!(
        fields["title"]["text"],
        json!({"type":"text","metadata_field":false,"searchable":false,"aggregatable":false})
    );
    assert_eq!(
        fields["form.keyword"]["keyword"],
        json!({"type":"keyword","metadata_field":false,"searchable":true,"aggregatable":false})
    );
    assert_eq!(fields["issuer.name"]["keyword"]["aggregatable"], true);
    assert_eq!(fields["fid"]["integer"]["aggregatable"], false);

    request_ok(
        &app,
        Method::PUT,
        "/calls",
        Some(json!({"mappings":{"properties":{
            "title":{"type":"text"},"fid":{"type":"integer"},"cik":{"type":"keyword"}
        }}})),
    )
    .await;
    for index in ["calls", "reports"] {
        request_ok(
            &app,
            Method::PUT,
            &format!("/{index}/_alias/research"),
            None,
        )
        .await;
    }
    let body = json!({"fields":["title","fid","cik","body"]});
    let caps = request_ok(
        &app,
        Method::POST,
        "/research,reports/_field_caps?include_unmapped=true",
        Some(body.clone()),
    )
    .await;
    assert_eq!(
        caps,
        request_ok(
            &app,
            Method::POST,
            "/_field_caps?include_unmapped=true",
            Some(body)
        )
        .await
    );
    assert_eq!(caps["indices"], json!(["calls", "reports"]));
    let fields = &caps["fields"];
    // The capability must hold in every index with this field type.
    assert_eq!(fields["title"]["text"]["searchable"], false);
    assert_eq!(fields["fid"]["integer"]["searchable"], true);
    assert_eq!(fields["fid"]["integer"]["aggregatable"], false);
    assert_eq!(
        fields["title"]["text"]["non_searchable_indices"],
        json!(["reports"])
    );
    assert_eq!(
        fields["fid"]["integer"]["non_aggregatable_indices"],
        json!(["reports"])
    );
    assert_eq!(fields["cik"]["keyword"]["indices"], json!(["calls"]));
    assert_eq!(fields["body"]["unmapped"]["indices"], json!(["calls"]));
    for (url, body) in [
        ("/_field_caps", None),
        ("/_field_caps?fields=*", Some(json!({"fields":"body"}))),
        ("/_field_caps?fields=*", Some(json!({"index_filter":{}}))),
    ] {
        assert_eq!(
            send_json(&app, Method::POST, url, body).await.0,
            StatusCode::BAD_REQUEST
        );
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn analysis_uses_the_mapped_pipeline_and_utf16_offsets() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    create_reports(&app).await;
    let tokens = request_ok(
        &app,
        Method::POST,
        "/reports/_analyze",
        Some(json!({
            "field":"body", "text":"10-Q OpenAI’s 1.25GW 𐐀"
        })),
    )
    .await;
    assert_eq!(
        tokens["tokens"],
        json!([
            {"token":"10","start_offset":0,"end_offset":2,"type":"<NUM>","position":0},
            {"token":"q","start_offset":3,"end_offset":4,"type":"<ALPHANUM>","position":1},
            {"token":"openai’s","start_offset":5,"end_offset":13,"type":"<ALPHANUM>","position":2},
            {"token":"1.25gw","start_offset":14,"end_offset":20,"type":"<ALPHANUM>","position":3},
            {"token":"𐐨","start_offset":21,"end_offset":23,"type":"<ALPHANUM>","position":4}
        ])
    );
    for (selector, expected) in [
        (json!({"field":"form.keyword"}), "10-Q"),
        (json!({"field":"form.normalized"}), "10-q"),
        (json!({"analyzer":"lower_key"}), "10-q"),
        (json!({"normalizer":"fold"}), "10-q"),
    ] {
        let mut body = selector;
        body["text"] = json!("10-Q");
        let result = request_ok(&app, Method::GET, "/reports/_analyze", Some(body)).await;
        assert_eq!(
            result["tokens"],
            json!([{"token":expected,"type":"word","position":0,"start_offset":0,"end_offset":4}])
        );
    }
    // An explicit keyword analyzer is different from a mapped keyword field.
    for (path, mut body, second_position) in [
        ("/_analyze", json!({"analyzer":"standard"}), 1),
        ("/reports/_analyze", json!({}), 2),
        ("/reports/_analyze", json!({"analyzer":"standard"}), 2),
        ("/reports/_analyze", json!({"analyzer":"keyword"}), 2),
        ("/reports/_analyze", json!({"analyzer":"lower_key"}), 2),
        ("/reports/_analyze", json!({"field":"body"}), 2),
        ("/reports/_analyze", json!({"field":"form.keyword"}), 1),
        ("/reports/_analyze", json!({"normalizer":"fold"}), 1),
    ] {
        body["text"] = json!(["A", "B"]);
        let result = request_ok(&app, Method::POST, path, Some(body)).await;
        assert_eq!(result["tokens"][1]["position"], second_position, "{result}");
    }
    let english = request_ok(
        &app,
        Method::POST,
        "/reports/_analyze",
        Some(json!({"field":"en","text":["the warrants and","the bonds"]})),
    )
    .await;
    assert_eq!(english["tokens"][0]["token"], "warrant");
    assert_eq!(english["tokens"][1]["start_offset"], 21);
    assert_eq!(english["tokens"][1]["position"], 4);
    for body in [
        json!({"field":"cik","text":"1"}),
        json!({"analyzer":"absent","text":"x"}),
        json!({"text":[]}),
        json!({"text":"x","filter":["stemmer"]}),
        json!({"text":"x ".repeat(10001)}),
    ] {
        assert_eq!(
            send_json(&app, Method::POST, "/reports/_analyze", Some(body))
                .await
                .0,
            StatusCode::BAD_REQUEST
        );
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn analyzed_text_positions_predict_phrase_slop_across_values() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    create_reports(&app).await;
    let source = json!({"body":["A","B"], "en":["the warrants and","the bonds"]});
    request_ok(
        &app,
        Method::PUT,
        "/reports/_doc/1?refresh=true",
        Some(source.clone()),
    )
    .await;
    for (field, phrase, gap) in [("body", "a b", 1), ("en", "warrants bonds", 2)] {
        let analyzed = request_ok(
            &app,
            Method::POST,
            "/reports/_analyze",
            Some(json!({"field":field,"text":source[field]})),
        )
        .await;
        let tokens = &analyzed["tokens"];
        let distance =
            tokens[1]["position"].as_u64().unwrap() - tokens[0]["position"].as_u64().unwrap();
        assert_eq!(distance, gap + 1);
        for (slop, expected) in [(gap - 1, 0), (gap, 1)] {
            let hits = request_ok(
                &app,
                Method::POST,
                "/reports/_search",
                Some(json!({"query":{"match_phrase":{(field):{"query":phrase,"slop":slop}}}})),
            )
            .await;
            assert_eq!(
                hits["hits"]["total"]["value"], expected,
                "{field} slop {slop}"
            );
        }
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn validation_checks_the_dsl_even_without_any_indexes() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    let path = "/_validate/query?explain=true";
    for query in [
        json!({"unknown":{}}),
        json!({"bool":{"filter":{"unknown":{}}}}),
        json!({"range":{"fid":{"gt":1,"ltee":9}}}),
    ] {
        let result = request_ok(&app, Method::POST, path, Some(json!({"query":query}))).await;
        assert_eq!(result["valid"], false, "{result}");
        assert!(result["error"].is_string());
        assert!(result.get("_shards").is_none());
    }
    for query in [
        json!({"match_all":{}}),
        json!({"query_string":{"query":"("}}),
        json!({"function_score":{"field_value_factor":{"field":"cik"}}}),
        json!({"function_score":{"gauss":{"cik":{"origin":1,"scale":2}}}}),
    ] {
        let (status, result, _) =
            send_json(&app, Method::POST, path, Some(json!({"query":query}))).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{result}");
        assert_eq!(result["error"]["type"], "index_not_found_exception");
        assert_eq!(result["error"]["index"], "_all");
    }
    assert!(engine
        .resolve_index_names(IndexSelection::All)
        .await
        .unwrap()
        .is_empty());
    create_reports(&app).await;
    let path = "/missing/_validate/query";
    assert_eq!(
        request_ok(
            &app,
            Method::POST,
            path,
            Some(json!({"query":{"unknown":{}}}))
        )
        .await,
        json!({"valid":false})
    );
    let (status, result, _) = send_json(&app, Method::POST, path, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(result["error"]["index"], "missing");
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn validation_separates_malformed_dsl_from_mapping_errors_without_running_searches() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    create_reports(&app).await;
    let path = "/reports/_validate/query?explain=true";
    let ok = request_ok(
        &app,
        Method::GET,
        "/reports/_validate/query?q=body%3Anew&explain=true",
        None,
    )
    .await;
    assert_eq!(
        ok,
        json!({"valid":true,"_shards":{"total":1,"successful":1,"failed":0},"explanations":[{"index":"reports","valid":true,"explanation":"body:new"}]})
    );
    let invalid = json!({"query":{"bool":{"filter":{"range":{"fid":{"gt":1,"ltee":9}}}}}});
    let failure = request_ok(&app, Method::POST, path, Some(invalid.clone())).await;
    assert_eq!(failure["valid"], false);
    assert!(failure["error"].as_str().unwrap().contains("ltee"));
    assert_eq!(
        request_ok(&app, Method::POST, "/_validate/query", Some(invalid)).await,
        json!({"valid":false})
    );
    let (status, duplicate) = send_raw(
        &app,
        Method::POST,
        path,
        r#"{"query":{"range":{"cik":{"gt":1,"gt":2}}}}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(duplicate["error"]
        .as_str()
        .unwrap()
        .contains("duplicate query key"));
    for invalid in [
        json!({"size":5}),
        json!({"query":{}}),
        json!({"query":{"unknown":{}}}),
        json!({"query":{"match_all":{"typo":true}}}),
        json!({"query":null}),
    ] {
        let result = request_ok(&app, Method::POST, path, Some(invalid)).await;
        assert_eq!(result["valid"], false, "{result}");
        assert!(result["error"].is_string());
    }
    for query in [
        json!({"term":{"cik":"abc"}}),
        json!({"query_string":{"query":"("}}),
        json!({"match":{"title":"capacity"}}),
        json!({"function_score":{"field_value_factor":{"field":"absent"}}}),
        json!({"function_score":{"gauss":{"absent":{"origin":1,"scale":2}}}}),
    ] {
        let failure = request_ok(&app, Method::POST, path, Some(json!({"query":query}))).await;
        assert_eq!(failure["valid"], false, "{failure}");
        assert!(failure["explanations"][0]["error"].is_string());
    }

    request_ok(
        &app,
        Method::PUT,
        "/calls",
        Some(json!({"mappings":{"properties":{"title":{"type":"text"}}}})),
    )
    .await;
    let both = request_ok(
        &app,
        Method::POST,
        "/calls,reports/_validate/query?all_shards=true",
        Some(json!({"query":{"match":{"title":"capacity"}}})),
    )
    .await;
    assert_eq!(both["valid"], false);
    assert_eq!(both["_shards"]["successful"], 2);
    assert_eq!(both["explanations"][0]["valid"], true);
    assert_eq!(both["explanations"][1]["valid"], false);
    assert_eq!(both["explanations"][1]["shard"], 0);

    request_ok(
        &app,
        Method::PUT,
        "/reports/_doc/a?refresh=true",
        Some(json!({"cik":0})),
    )
    .await;
    let runtime_error =
        json!({"query":{"function_score":{"field_value_factor":{"field":"cik","modifier":"log"}}}});
    let valid = request_ok(&app, Method::POST, path, Some(runtime_error.clone())).await;
    assert_eq!(valid["valid"], true);
    assert_eq!(
        send_json(&app, Method::POST, "/reports/_search", Some(runtime_error))
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        send_json(&app, Method::GET, "/missing/_validate/query", None)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send_json(
            &app,
            Method::GET,
            "/reports/_validate/query?rewrite=true",
            None
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn validation_reports_mapping_incompatibilities_per_index() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    create_reports(&app).await;
    request_ok(
        &app,
        Method::PUT,
        "/calls",
        Some(json!({"mappings":{"properties":{
            "cik":{"type":"keyword"}, "fid":{"type":"integer"}
        }}})),
    )
    .await;
    let path = "/calls,reports/_validate/query?explain=true";
    for (query, valid_index) in [
        (
            json!({"function_score":{"field_value_factor":{"field":"cik"}}}),
            "reports",
        ),
        (
            json!({"function_score":{"gauss":{"cik":{"origin":0,"scale":1}}}}),
            "reports",
        ),
        (
            json!({"function_score":{"field_value_factor":{"field":"fid"}}}),
            "calls",
        ),
        (
            json!({"function_score":{"linear":{"fid":{"origin":0,"scale":1}}}}),
            "calls",
        ),
        (
            json!({"term":{"cik":{"value":"123","case_insensitive":true}}}),
            "calls",
        ),
        (
            json!({"match":{"cik":{"query":"123","analyzer":"keyword"}}}),
            "calls",
        ),
        (
            json!({"match":{"cik":{"query":"123","fuzziness":1}}}),
            "calls",
        ),
    ] {
        let result = request_ok(&app, Method::POST, path, Some(json!({"query":query}))).await;
        assert_eq!(result["valid"], false, "{query}: {result}");
        assert_eq!(result["_shards"]["successful"], 2, "{query}: {result}");
        let explanations = result["explanations"].as_array().unwrap();
        assert_eq!(explanations.len(), 2);
        for (entry, index) in explanations.iter().zip(["calls", "reports"]) {
            assert_eq!(entry["index"], index);
            assert_eq!(entry["valid"], valid_index == index, "{query}: {result}");
            assert_eq!(entry["error"].is_string(), valid_index != index);
        }
    }
    engine.shutdown().await.unwrap();
}

async fn passages(app: &axum::Router) {
    create_reports(app).await;
    let mut bulk = String::new();
    for (id, body, cik, form) in [
        ("a", "new financing capacity", 1, "10-Q"),
        ("b", "warrants financing", 1, "10-K"),
        ("c", "warrants capacity", 2, "10-Q"),
        ("d", "financing warrants capacity", 2, "10-Q"),
        ("e", "other", 3, "8-K"),
    ] {
        bulk.push_str(&format!(
            "{}\n{}\n",
            json!({"index":{"_id":id}}),
            json!({"body":body,"cik":cik,"form":form})
        ));
    }
    let (_, response) = send_raw(app, Method::POST, "/reports/_bulk?refresh=true", &bulk).await;
    assert_eq!(response["errors"], false);
}

fn strip_names(value: &mut Value) {
    match value {
        Value::Object(obj) => {
            obj.remove("_name");
            obj.values_mut().for_each(strip_names);
        }
        Value::Array(values) => values.iter_mut().for_each(strip_names),
        _ => {}
    }
}

#[tokio::test]
async fn named_children_match_independently_and_preserve_scores_highlights_and_aggregations() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    passages(&app).await;
    let body = json!({
        "query":{"bool":{
            "_name":"screen",
            "filter":{"bool":{"_name":"filings","must":{"terms":{"form.keyword":["10-Q","10-K"],"_name":"forms"}}}},
            "should":[
                {"match":{"body":{"query":"financing","_name":"financing"}}},
                {"bool":{"_name":"both","must":[
                    {"term":{"body":{"value":"capacity","_name":"capacity"}}},
                    {"match":{"body":{"query":"warrants","_name":"warrants"}}}
                ]}}
            ],
            "must_not":{"bool":{"must":[
                {"term":{"cik":{"value":1,"_name":"one"}}},{"term":{"cik":3}}
            ]}},
            "minimum_should_match":1
        }},
        "post_filter":{"range":{"cik":{"lte":2,"_name":"post"}}},
        "highlight":{"fields":{"body":{}}},
        "_source":false,
        "aggs":{"issuers":{"terms":{"field":"cik"}}}
    });
    let mut plain = body.clone();
    strip_names(&mut plain);
    let baseline = request_ok(&app, Method::POST, "/reports/_search", Some(plain)).await;
    let mut named = request_ok(&app, Method::POST, "/reports/_search", Some(body)).await;
    assert_eq!(named["hits"]["total"]["value"], 4);
    for hit in named["hits"]["hits"].as_array_mut().unwrap() {
        let expected = match hit["_id"].as_str().unwrap() {
            "a" => json!([
                "capacity",
                "filings",
                "financing",
                "forms",
                "one",
                "post",
                "screen"
            ]),
            "b" => json!([
                "filings",
                "financing",
                "forms",
                "one",
                "post",
                "screen",
                "warrants"
            ]),
            "c" => json!(["both", "capacity", "filings", "forms", "post", "screen", "warrants"]),
            "d" => json!([
                "both",
                "capacity",
                "filings",
                "financing",
                "forms",
                "post",
                "screen",
                "warrants"
            ]),
            _ => panic!("{hit}"),
        };
        assert_eq!(hit["matched_queries"], expected, "{hit}");
        hit.as_object_mut().unwrap().remove("matched_queries");
    }
    assert_eq!(baseline["hits"], named["hits"]);
    assert_eq!(baseline["aggregations"], named["aggregations"]);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn post_filter_names_annotate_top_hits_without_filtering_the_aggregation() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    passages(&app).await;
    let body = json!({
        "query":{"match":{"body":{"query":"financing","_name":"financing"}}},
        "post_filter":{"term":{"form.keyword":{"value":"10-Q","_name":"quarterly"}}},
        "aggs":{"best":{"top_hits":{"size":5,"_source":false}}}
    });
    let result = request_ok(
        &app,
        Method::POST,
        "/reports/_search?include_named_queries_score=false",
        Some(body),
    )
    .await;
    assert_eq!(result["hits"]["total"]["value"], 2);
    let hits = result["aggregations"]["best"]["hits"]["hits"]
        .as_array()
        .unwrap();
    assert_eq!(hits.len(), 3);
    for hit in hits {
        let expected = match hit["_id"].as_str().unwrap() {
            "a" | "d" => json!(["financing", "quarterly"]),
            "b" => json!(["financing"]),
            _ => panic!("{hit}"),
        };
        assert_eq!(hit["matched_queries"], expected);
    }
    let (status, error, _) = send_json(
        &app,
        Method::POST,
        "/reports/_search",
        Some(json!({"include_named_queries_score":false})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["error"]["type"], "parsing_exception");
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn names_cover_query_forms_and_omit_empty_matches_on_sorted_pages() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    passages(&app).await;
    let clauses = json!([
        {"ids":{"values":["a","b"],"_name":"ids"}},
        {"match_phrase":{"body":{"query":"new financing","_name":"phrase"}}},
        {"match_phrase_prefix":{"body":{"query":"financing cap","_name":"phrase_prefix"}}},
        {"prefix":{"body":{"value":"fin","_name":"prefix"}}},
        {"wildcard":{"body":{"value":"cap*","_name":"wildcard"}}},
        {"multi_match":{"fields":["body"],"query":"new","_name":"multi"}},
        {"query_string":{"query":"body:new","_name":"qs"}},
        {"intervals":{"body":{"match":{"query":"new financing"},"_name":"intervals"}}},
        {"nested":{"path":"issuer","query":{"term":{"cik":{"value":1,"_name":"child"}}},"_name":"nested"}},
        {"function_score":{"query":{"match":{"body":"new"}},"weight":2,"_name":"weighted"}},
        {"match_none":{"_name":"never"}}
    ]);
    let page = request_ok(
        &app,
        Method::POST,
        "/reports/_search",
        Some(json!({
            "query":{"bool":{"must":{"exists":{"field":"cik"}},"should":clauses}},
            "sort":[{"_id":"desc"}],"_source":false
        })),
    )
    .await;
    let hits = page["hits"]["hits"].as_array().unwrap();
    assert_eq!(hits[0]["_id"], "e");
    assert!(hits[0].get("matched_queries").is_none());
    assert_eq!(hits[1]["matched_queries"], json!(["prefix", "wildcard"]));
    assert_eq!(hits[2]["matched_queries"], json!(["wildcard"]));
    assert_eq!(
        hits[3]["matched_queries"],
        json!(["child", "ids", "nested", "prefix"])
    );
    assert_eq!(
        hits[4]["matched_queries"],
        json!([
            "child",
            "ids",
            "intervals",
            "multi",
            "nested",
            "phrase",
            "phrase_prefix",
            "prefix",
            "qs",
            "weighted",
            "wildcard"
        ])
    );
    for query in [
        json!({"bool":{"_name":1}}),
        json!({"match":{"body":{"query":"x","_name":false}}}),
        json!({"terms":{"cik":[1],"_name":null}}),
        json!({"term":{"body":{"value":"x","_name":[]}}}),
    ] {
        let body = json!({"query":query});
        assert_eq!(
            send_json(&app, Method::POST, "/reports/_search", Some(body.clone()))
                .await
                .0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            request_ok(&app, Method::POST, "/reports/_validate/query", Some(body)).await["valid"],
            false
        );
    }
    assert_eq!(
        send_json(
            &app,
            Method::GET,
            "/reports/_search?include_named_queries_score=true",
            None
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn named_quorum_and_broad_ranges_seek_across_segments_and_pages() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    create_reports(&app).await;
    for batch in 0..2 {
        let mut bulk = String::new();
        for n in batch * 64..(batch + 1) * 64 {
            let mut words = Vec::new();
            for (factor, word) in [(2, "financing"), (3, "warrants"), (5, "capacity")] {
                if n % factor == 0 {
                    words.push(word);
                }
            }
            bulk.push_str(&format!(
                "{}\n{}\n",
                json!({"index":{"_id":n.to_string()}}),
                json!({"body":words.join(" "),"fid":n,"cik":n})
            ));
        }
        let (_, resp) = send_raw(&app, Method::POST, "/reports/_bulk?refresh=true", &bulk).await;
        assert_eq!(resp["errors"], false);
    }
    let request = json!({"size":97,"from":9,"sort":[{"cik":"desc"}],"_source":false,"query":{
        "bool":{"filter":{"match_all":{}},"should":[
            {"range":{"fid":{"gte":30,"lt":110,"_name":"recent"}}},
            {"bool":{"_name":"quorum","minimum_should_match":2,"should":[
                {"match":{"body":{"query":"financing","_name":"financing"}}},
                {"match":{"body":{"query":"warrants","_name":"warrants"}}},
                {"match":{"body":{"query":"capacity","_name":"capacity"}}}
            ]}}
        ]}
    }});
    let page = request_ok(&app, Method::POST, "/reports/_search", Some(request)).await;
    let hits = page["hits"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 97);
    for (i, hit) in hits.iter().enumerate() {
        let n = 118 - i;
        assert_eq!(hit["_id"], n.to_string());
        let mut expected = Vec::new();
        for (factor, word) in [(2, "financing"), (3, "warrants"), (5, "capacity")] {
            if n % factor == 0 {
                expected.push(word);
            }
        }
        if expected.len() >= 2 {
            expected.push("quorum");
        }
        if (30..110).contains(&n) {
            expected.push("recent");
        }
        expected.sort_unstable();
        if expected.is_empty() {
            assert!(hit.get("matched_queries").is_none(), "{hit}");
        } else {
            assert_eq!(hit["matched_queries"], json!(expected), "{hit}");
        }
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn matched_queries_follow_the_pinned_index_for_scroll_and_top_hits() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    passages(&app).await;
    request_ok(
        &app,
        Method::PUT,
        "/calls",
        Some(json!({"mappings":{"properties":{"body":{"type":"text"},"cik":{"type":"long"}}}})),
    )
    .await;
    request_ok(
        &app,
        Method::PUT,
        "/calls/_doc/a?refresh=true",
        Some(json!({"body":"warrants","cik":9})),
    )
    .await;
    let mut body = json!({"size":2,"sort":[{"cik":"desc"}],"_source":false,
        "query":{"bool":{"must":{"exists":{"field":"cik","_name":"issuer"}},"should":[
            {"match":{"body":{"query":"warrants","_name":"warrants"}}}
        ]}}
    });
    let first = request_ok(
        &app,
        Method::POST,
        "/reports,calls/_search?scroll=1m",
        Some(body.clone()),
    )
    .await;
    let first_hit = &first["hits"]["hits"][0];
    assert_eq!(first_hit["_index"], "calls");
    assert_eq!(first_hit["matched_queries"], json!(["issuer", "warrants"]));
    request_ok(
        &app,
        Method::PUT,
        "/reports/_doc/a?refresh=true",
        Some(json!({"body":"warrants","cik":1})),
    )
    .await;
    let mut page = first;
    let mut ids = Vec::new();
    while !page["hits"]["hits"].as_array().unwrap().is_empty() {
        for h in page["hits"]["hits"].as_array().unwrap() {
            if h["_index"] == "reports" {
                ids.push(h["_id"].as_str().unwrap().to_owned());
                let expected = match h["_id"].as_str().unwrap() {
                    "a" | "e" => json!(["issuer"]),
                    _ => json!(["issuer", "warrants"]),
                };
                assert_eq!(h["matched_queries"], expected, "{h}");
            }
        }
        page = request_ok(
            &app,
            Method::POST,
            "/_search/scroll",
            Some(json!({"scroll_id":page["_scroll_id"]})),
        )
        .await;
    }
    ids.sort();
    assert_eq!(ids, ["a", "b", "c", "d", "e"]);
    body["size"] = json!(0);
    body["aggs"] = json!({"best":{"top_hits":{"size":6,"_source":false}}});
    let agg = request_ok(&app, Method::POST, "/reports,calls/_search", Some(body)).await;
    let hits = agg["aggregations"]["best"]["hits"]["hits"]
        .as_array()
        .unwrap();
    assert_eq!(hits.len(), 6);
    for h in hits {
        assert_eq!(
            h["matched_queries"],
            if h["_id"] == "e" {
                json!(["issuer"])
            } else {
                json!(["issuer", "warrants"])
            },
            "{h}"
        );
    }
    engine.shutdown().await.unwrap();
}

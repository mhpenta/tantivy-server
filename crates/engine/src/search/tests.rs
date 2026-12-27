use super::*;
use serde_json::json;
use tantivy::merge_policy::NoMergePolicy;
use tantivy::query::{AllQuery, EmptyQuery, TermQuery};
use tantivy::schema::IndexRecordOption;
use tantivy::{Index, ReloadPolicy, Term};

#[test]
fn owned_sort_and_collapse_keys_reuse_string_storage() {
    let sort = String::from("doc42");
    let group = String::from("red");
    let sort_ptr = sort.as_ptr();
    let group_ptr = group.as_ptr();
    let value = Value::from(SortValue::Str(sort));
    let field = CollapseKey::Str(group).into_es_field_value().unwrap();
    assert_eq!(value.as_str().unwrap().as_ptr(), sort_ptr);
    assert_eq!(field.as_str().unwrap().as_ptr(), group_ptr);
}

#[test]
fn source_filter_keeps_dotted_parents_and_reuses_their_storage() {
    let filter = SourceFilter::Filter {
        includes: vec!["foo.bar".into(), "baz".into()],
        excludes: vec!["baz".into()],
    };
    let source = json!({"f":1,"foo":{"bar":"value"},"baz":2,"foobar":3});
    let ptr = source["foo"]["bar"].as_str().unwrap().as_ptr();
    let decoded = filter.read_source(&source.to_string()).unwrap().unwrap();
    let out = filter.apply(source).unwrap();
    assert_eq!(decoded, out);
    assert_eq!(out, json!({"foo":{"bar":"value"}}));
    assert_eq!(out["foo"]["bar"].as_str().unwrap().as_ptr(), ptr);
}

#[test]
fn filtered_source_skips_nested_values_and_decodes_escaped_keys() {
    let raw = r#"{"ignored":{"a":[1,2,{"x":true}]},"a\u002eb":"keep","other":false}"#;
    let filter = SourceFilter::from_es(Some(&json!({"includes": "a.b"}))).unwrap();
    assert_eq!(
        filter.read_source(raw).unwrap(),
        Some(json!({"a.b":"keep"}))
    );
    assert_eq!(SourceFilter::None.read_source(raw).unwrap(), None);
    let filter = SourceFilter::from_es(Some(&json!({"excludes":["ignored","other"]}))).unwrap();
    assert_eq!(
        filter.read_source(raw).unwrap(),
        Some(json!({"a.b":"keep"}))
    );
}

#[test]
fn lazy_fast_field_open_and_cache_reuse_across_segments() {
    let mapping = json!({
        "properties": {
            "report_id": { "type": "long", "doc_values": false },
            "start_idx": { "type": "long" },
            "company_id": { "type": "long" },
            "text_content": { "type": "text" }
        }
    });
    let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
    let index = Index::create_in_ram(schema.tantivy_schema.clone());
    crate::schema::register_analyzers(&index);
    let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
    writer.set_merge_policy(Box::new(NoMergePolicy));

    // Commit 3 separate segments with piecewise-linear start_idx values.
    for seg_idx in 0..3i64 {
        let report_id = 1000 + seg_idx;
        for i in 0..20i64 {
            let doc_id = format!("seg{seg_idx}_doc{i}");
            let src = json!({
                "report_id": report_id,
                "start_idx": (20 - i) * 100 + seg_idx,
                "company_id": 500 + seg_idx,
                "text_content": "gross margin revenue"
            });
            let doc = schema.build_document(&doc_id, &src).unwrap();
            writer.add_document(doc).unwrap();
        }
        writer.commit().unwrap();
    }

    let reader = index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()
        .unwrap();
    let searcher = reader.searcher();
    assert_eq!(searcher.segment_readers().len(), 3);

    let cache = Arc::new(FastFieldCache::new());
    let sort = SortOrder::parse(Some(&json!([{"start_idx": {"order": "asc"}}])), &schema).unwrap();

    let defaults = SearchContext {
        hit: HitContext {
            searcher: &searcher,
            schema: &schema,
            index_name: "reports",
            deadline: Deadline::default(),
            fast_field_cache: Some(&cache),
            source_filter: &SourceFilter::All,
            highlight: None,
        },
        query: &EmptyQuery,
        from: 0,
        size: 10,
        track_total_hits: CountMode::Exact,
        scores: ScoreMode::Skip,
        sort: &sort,
        search_after: None,
        collapse: None,
    };
    // 1. EmptyQuery (0 matching docs across all 3 segments) must NOT open any fast-field column.
    let empty = execute_single_index_hits(defaults, None).unwrap();
    assert!(empty.hits.is_empty());
    assert_eq!(empty.total, 0);
    assert_eq!(cache.miss_count(), 0);
    assert_eq!(cache.hit_count(), 0);
    assert_eq!(cache.len(), 0);

    // 2. Single-segment query (report_id = 1001) must open ONLY the 1 matching segment.
    let report_id_field = schema.field_handle("report_id").unwrap();
    let seg1_query = TermQuery::new(
        Term::from_field_i64(report_id_field, 1001),
        IndexRecordOption::Basic,
    );
    let single = execute_single_index_hits(
        SearchContext {
            query: &seg1_query,
            from: 2,
            size: 5,
            ..defaults
        },
        None,
    )
    .unwrap();
    assert_eq!(single.total, 20);
    assert!(single.max_score.is_none());
    assert_eq!(single.hits.len(), 5);
    assert_eq!(cache.miss_count(), 1);
    assert_eq!(cache.hit_count(), 0);
    assert_eq!(cache.len(), 1);
    let start_vals: Vec<i64> = single
        .hits
        .iter()
        .map(|h| match h.sort.as_ref().unwrap()[0] {
            SortValue::I64(v) => v,
            _ => panic!("expected i64 sort value"),
        })
        .collect();
    // start_idx values in seg 1 are 101, 201, ..., 2001; skip 2 take 5 -> 301..=701.
    assert_eq!(start_vals, vec![301, 401, 501, 601, 701]);

    // 3. Repeat same query -> 100% cache hit, 0 new misses.
    let repeated = execute_single_index_hits(
        SearchContext {
            query: &seg1_query,
            from: 2,
            size: 5,
            ..defaults
        },
        None,
    )
    .unwrap();
    assert_eq!(repeated.total, 20);
    assert_eq!(repeated.hits.len(), 5);
    assert_eq!(cache.miss_count(), 1);
    assert_eq!(cache.hit_count(), 1);

    // 4. AllQuery matches all 3 segments -> 2 new misses (segs 0 & 2) + 1 hit (seg 1).
    let all = execute_single_index_hits(
        SearchContext {
            query: &AllQuery,
            size: 6,
            ..defaults
        },
        None,
    )
    .unwrap();
    assert_eq!(all.total, 60);
    assert_eq!(cache.miss_count(), 3);
    assert_eq!(cache.hit_count(), 2);
    assert_eq!(cache.len(), 3);
    let top6: Vec<i64> = all
        .hits
        .iter()
        .map(|h| match h.sort.as_ref().unwrap()[0] {
            SortValue::I64(v) => v,
            _ => panic!("expected i64 sort value"),
        })
        .collect();
    assert_eq!(top6, vec![100, 101, 102, 200, 201, 202]);

    // 5. search_after pagination across segments.
    let after = SearchAfter {
        keys: vec![SortValue::I64(200)].into(),
        include_equal: false,
    };
    let page = execute_single_index_hits(
        SearchContext {
            query: &AllQuery,
            size: 4,
            search_after: Some(&after),
            ..defaults
        },
        None,
    )
    .unwrap();
    assert_eq!(page.total, 60);
    let after_vals: Vec<i64> = page
        .hits
        .iter()
        .map(|h| match h.sort.as_ref().unwrap()[0] {
            SortValue::I64(v) => v,
            _ => panic!("expected i64 sort value"),
        })
        .collect();
    assert_eq!(after_vals, vec![201, 202, 300, 301]);
    // All 3 segments served from cache!
    assert_eq!(cache.miss_count(), 3);
    assert_eq!(cache.hit_count(), 5);

    // 6. Collapse + sort also lazily skips non-matching segments and uses cache.
    let col_spec = collapse::CollapseInput::Raw(json!({"field": "company_id"}))
        .resolve(10, &schema)
        .unwrap();
    let collapsed = execute_single_index_hits(
        SearchContext {
            query: &seg1_query,
            collapse: Some((&col_spec, &HighlightSpec::default())),
            ..defaults
        },
        None,
    )
    .unwrap();
    assert_eq!(collapsed.total, 20);
    assert_eq!(collapsed.hits.len(), 1);
    // Only seg1's `company_id` column was opened (1 new miss); `start_idx` hit cache!
    assert_eq!(cache.miss_count(), 4);
    assert_eq!(cache.hit_count(), 6);

    // 7. Merging segments and calling retain_segments prunes stale segment entries.
    let seg_ids: Vec<_> = searcher
        .segment_readers()
        .iter()
        .map(|r| r.segment_id())
        .collect();
    writer.merge(&seg_ids).wait().unwrap();
    reader.reload().unwrap();
    let merged_searcher = reader.searcher();
    assert_eq!(merged_searcher.segment_readers().len(), 1);
    cache.retain_segments(&merged_searcher);
    assert_eq!(cache.len(), 0);
}

#[test]
fn distributed_hydration_never_projects_discarded_candidates() {
    let schema = CompiledSchema::from_es_definition(None, None).unwrap();
    let index = Index::create_in_ram(schema.tantivy_schema.clone());
    crate::schema::register_analyzers(&index);
    let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
    for (id, source) in [("a", r#"{"title":"winner"}"#), ("z", "invalid")] {
        writer
            .add_document(tantivy::doc!(schema.id_field => id, schema.source_field => source))
            .unwrap();
    }
    writer.commit().unwrap();
    let searcher = index.reader().unwrap().searcher();
    let hit = HitContext {
        searcher: &searcher,
        schema: &schema,
        index_name: "first",
        deadline: Deadline::default(),
        fast_field_cache: None,
        source_filter: &SourceFilter::Filter {
            includes: vec!["title".into()],
            excludes: vec![],
        },
        highlight: None,
    };
    let readers = [
        hit,
        HitContext {
            index_name: "second",
            ..hit
        },
    ];
    let run = |from| {
        let mut page = CandidatePage::new(&SortOrder::Relevance, MergeOrder::Search, from + 1);
        for (slot, id) in ["a", "z"].into_iter().enumerate() {
            let query = TermQuery::new(
                Term::from_field_text(schema.id_field, id),
                IndexRecordOption::Basic,
            );
            page.collect(
                slot,
                SearchContext {
                    hit: readers[slot],
                    query: &query,
                    from: 0,
                    size: from + 1,
                    track_total_hits: CountMode::Exact,
                    scores: ScoreMode::Return,
                    sort: &SortOrder::Relevance,
                    search_after: None,
                    collapse: None,
                },
                None,
            )?;
        }
        page.finish(from, &readers)
    };
    let first = run(0).unwrap();
    assert_eq!(first.total, 2);
    assert_eq!(first.hits[0].id, "a");
    assert!(
        matches!(run(1), Err(crate::error::AppError::InvalidStoredSource { id, .. }) if id == "z")
    );
}

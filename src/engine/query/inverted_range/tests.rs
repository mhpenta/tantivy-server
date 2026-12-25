use super::*;
use std::collections::BTreeSet;

use serde_json::json;
use tantivy::collector::{Count, TopDocs};
use tantivy::query::{BooleanQuery, ConstScoreQuery, Occur, RangeQuery, TermQuery};
use tantivy::Index;

use crate::engine::query::compile_es_query;
use crate::engine::schema::CompiledSchema;
use crate::error::AppError;

#[test]
fn broad_float_ranges_preserve_a_value_at_the_inclusive_bound() {
    let mapping = json!({"properties":{
        "price":{"type":"double","doc_values":false}, "tag":{"type":"keyword"}
    }});
    let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
    let index = Index::create_in_ram(schema.tantivy_schema.clone());
    let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();
    for i in 1..=64 {
        writer
            .add_document(
                schema
                    .build_document(&i.to_string(), &json!({"price":i}))
                    .unwrap(),
            )
            .unwrap();
    }
    // Without float_roundtrip, serializing this parsed value and reading
    // it from stored JSON loses one ULP, moving it below its own bound.
    let price: serde_json::Value = serde_json::from_str("1200000000000000412e-19").unwrap();
    writer
        .add_document(
            schema
                .build_document("exact", &json!({"price":price, "tag":"target"}))
                .unwrap(),
        )
        .unwrap();
    writer.commit().unwrap();
    let searcher = index.reader().unwrap().searcher();
    let range = json!({"range":{"price":{"gte":price}}});
    let standalone = compile_es_query(&range, &schema, &index).unwrap();
    assert!(collect_ids(&searcher, &schema, &*standalone.query).contains("exact"));
    let filtered = compile_es_query(
        &json!({"bool":{"filter":[{"term":{"tag":"target"}},range]}}),
        &schema,
        &index,
    )
    .unwrap();
    assert_eq!(
        collect_ids(&searcher, &schema, &*filtered.query),
        BTreeSet::from(["exact".into()])
    );
    filtered.check_runtime_error().unwrap();
}

#[test]
fn broad_date_ranges_use_index_time_for_stored_now() {
    let mapping = json!({"properties":{
        "day":{"type":"date","doc_values":false}, "tag":{"type":"keyword"}
    }});
    let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
    let index = Index::create_in_ram(schema.tantivy_schema.clone());
    let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();
    for i in 0..64 {
        writer
            .add_document(
                schema
                    .build_document(&i.to_string(), &json!({"day":i * 1000}))
                    .unwrap(),
            )
            .unwrap();
    }
    // Simulate two past indexing times without sleeping or relying on the wall clock.
    for (id, seconds) in [("early", 70), ("late", 90)] {
        let mut doc = TantivyDocument::new();
        doc.add_text(schema.id_field, id);
        doc.add_text(schema.source_field, r#"{"day":[" NoW "],"tag":"target"}"#);
        doc.add_text(schema.exists_field, "day");
        doc.add_text(schema.field_handle("tag").unwrap(), "target");
        doc.add_date(
            schema.field_handle("day").unwrap(),
            DateTime::from_timestamp_secs(seconds),
        );
        writer.add_document(doc).unwrap();
    }
    writer.commit().unwrap();
    let searcher = index.reader().unwrap().searcher();
    assert_eq!(searcher.segment_readers().len(), 1);
    let range = json!({"range":{"day":{"lte":80_000,"_name":"by_cutoff"}}});
    let standalone =
        crate::engine::query::compile_query(&range, &schema, &index, None, true, 0).unwrap();
    let ids = collect_ids(&searcher, &schema, &*standalone.query);
    assert_eq!(ids.len(), 65);
    assert!(ids.contains("early") && !ids.contains("late"));
    let filtered = compile_es_query(
        &json!({"bool":{"filter":[{"term":{"tag":"target"}},range]}}),
        &schema,
        &index,
    )
    .unwrap();
    assert_eq!(
        collect_ids(&searcher, &schema, &*filtered.query),
        BTreeSet::from(["early".into()])
    );
    filtered.check_runtime_error().unwrap();
    let early = tantivy::DocAddress::new(0, 64);
    let late = tantivy::DocAddress::new(0, 65);
    let names = standalone
        .matched_queries(&searcher, [late, early, early].into_iter())
        .unwrap();
    assert!(names[0].is_empty());
    assert_eq!(names[1], [Arc::<str>::from("by_cutoff")]);
    assert_eq!(names[2], names[1]);
}

fn collect_ids(
    searcher: &tantivy::Searcher,
    schema: &CompiledSchema,
    q: &dyn Query,
) -> BTreeSet<String> {
    let hits = searcher
        .search(q, &TopDocs::with_limit(10_000).order_by_score())
        .unwrap();
    hits.into_iter()
        .map(|(_, addr)| {
            let doc: TantivyDocument = searcher.doc(addr).unwrap();
            doc.get_first(schema.id_field)
                .unwrap()
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect()
}

#[test]
fn matches_native_range_complete_id_sets_across_strategies_and_types() {
    let mapping = json!({"properties": {
        "cik": {"type": "long"},
        "fid": {"type": "long", "doc_values": false},
        "score": {"type": "double", "doc_values": false},
        "day": {"type": "date", "doc_values": false},
        "tag": {"type": "keyword"}
    }});
    let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
    let index = Index::create_in_ram(schema.tantivy_schema.clone());
    let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();

    for i in 0..300i64 {
        let source = if i == 250 {
            json!({"cik": 7, "fid": [0, 150], "score": [-1.0, 2.5], "day": "2024-06-15T12:00:00.500Z", "tag": "hit"})
        } else if i % 10 == 0 {
            json!({"cik": i % 10, "score": (i as f64) * 0.5 - 50.0, "day": "2024-01-01T00:00:00Z", "tag": "miss"})
        } else if i % 5 == 0 {
            json!({"cik": i % 10, "fid": 0, "score": 0.0, "day": "2024-03-01T00:00:00Z", "tag": "hit"})
        } else {
            json!({"cik": i % 10, "fid": i * 10, "score": (i as f64) * 0.5 - 50.0, "day": format!("2024-06-{:02}T00:00:00Z", 1 + (i % 28)), "tag": "hit"})
        };
        writer
            .add_document(schema.build_document(&format!("d{i}"), &source).unwrap())
            .unwrap();
    }
    writer.commit().unwrap();
    let searcher = index.reader().unwrap().searcher();
    let fid_field = schema.field_handle("fid").unwrap();
    let cik_field = schema.field_handle("cik").unwrap();
    let exists_fid = Term::from_field_text(schema.exists_field, "fid");

    let i64_cases: Vec<(Bound<i64>, Bound<i64>)> = vec![
        (Bound::Excluded(0), Bound::Unbounded),
        (Bound::Included(0), Bound::Unbounded),
        (Bound::Included(500), Bound::Included(2000)),
        (Bound::Excluded(500), Bound::Excluded(2000)),
        (Bound::Included(150), Bound::Included(150)),
        (Bound::Included(10), Bound::Included(120)),
        (Bound::Included(999_999), Bound::Unbounded),
        (Bound::Unbounded, Bound::Included(0)),
    ];

    for (lo, hi) in i64_cases {
        let err_slot = Arc::new(OnceLock::new());
        let native = RangeQuery::new(
            lo.map(|v| Term::from_field_i64(fid_field, v)),
            hi.map(|v| Term::from_field_i64(fid_field, v)),
        );
        let lazy = LazyInvertedRangeQuery::new(
            fid_field,
            schema.source_field,
            "fid",
            Some(exists_fid.clone()),
            InvertedRangeBounds::I64 {
                lower: lo,
                upper: hi,
            },
            Arc::clone(&err_slot),
        );
        assert_eq!(
            collect_ids(&searcher, &schema, &lazy),
            collect_ids(&searcher, &schema, &native),
            "standalone ID mismatch for {lo:?}..{hi:?}"
        );
        assert!(err_slot.get().is_none());

        for cik in [0i64, 5, 7] {
            let cik_q: Box<dyn Query> = Box::new(ConstScoreQuery::new(
                Box::new(TermQuery::new(
                    Term::from_field_i64(cik_field, cik),
                    IndexRecordOption::Basic,
                )),
                0.0,
            ));
            let native_bool = BooleanQuery::new(vec![
                (Occur::Must, cik_q.box_clone()),
                (Occur::Must, Box::new(native.clone())),
            ]);
            let lazy_bool = BooleanQuery::new(vec![
                (Occur::Must, cik_q),
                (Occur::Must, Box::new(lazy.clone())),
            ]);
            assert_eq!(
                collect_ids(&searcher, &schema, &lazy_bool),
                collect_ids(&searcher, &schema, &native_bool),
                "conjunction ID mismatch for cik={cik}, {lo:?}..{hi:?}"
            );
            assert!(err_slot.get().is_none());
        }
    }

    // Verify f64 and DateTime (including sub-second indexed truncation) ID parity.
    let score_field = schema.field_handle("score").unwrap();
    let exists_score = Term::from_field_text(schema.exists_field, "score");
    let native_f64 = RangeQuery::new(
        Bound::Included(Term::from_field_f64(score_field, -10.0)),
        Bound::Excluded(Term::from_field_f64(score_field, 25.0)),
    );
    let err_f64 = Arc::new(OnceLock::new());
    let lazy_f64 = LazyInvertedRangeQuery::new(
        score_field,
        schema.source_field,
        "score",
        Some(exists_score),
        InvertedRangeBounds::F64 {
            lower: Bound::Included(-10.0),
            upper: Bound::Excluded(25.0),
        },
        Arc::clone(&err_f64),
    );
    let cik7: Box<dyn Query> = Box::new(ConstScoreQuery::new(
        Box::new(TermQuery::new(
            Term::from_field_i64(cik_field, 7),
            IndexRecordOption::Basic,
        )),
        0.0,
    ));
    assert_eq!(
        collect_ids(
            &searcher,
            &schema,
            &BooleanQuery::new(vec![
                (Occur::Must, cik7.box_clone()),
                (Occur::Must, Box::new(lazy_f64)),
            ])
        ),
        collect_ids(
            &searcher,
            &schema,
            &BooleanQuery::new(vec![
                (Occur::Must, cik7.box_clone()),
                (Occur::Must, Box::new(native_f64)),
            ])
        ),
    );
    assert!(err_f64.get().is_none());

    let day_field = schema.field_handle("day").unwrap();
    let exists_day = Term::from_field_text(schema.exists_field, "day");
    let lo_dt = DateTime::from_timestamp_millis(1_718_452_800_000);
    let hi_dt = DateTime::from_timestamp_millis(1_718_452_800_250);
    let native_dt = RangeQuery::new(
        Bound::Included(Term::from_field_date(day_field, lo_dt)),
        Bound::Included(Term::from_field_date(day_field, hi_dt)),
    );
    let err_dt = Arc::new(OnceLock::new());
    let lazy_dt = LazyInvertedRangeQuery::new(
        day_field,
        schema.source_field,
        "day",
        Some(exists_day),
        InvertedRangeBounds::Date {
            lower: Bound::Included(lo_dt),
            upper: Bound::Included(hi_dt),
        },
        Arc::clone(&err_dt),
    );
    assert_eq!(
        collect_ids(
            &searcher,
            &schema,
            &BooleanQuery::new(vec![
                (Occur::Must, cik7.box_clone()),
                (Occur::Must, Box::new(lazy_dt)),
            ])
        ),
        collect_ids(
            &searcher,
            &schema,
            &BooleanQuery::new(vec![
                (Occur::Must, cik7),
                (Occur::Must, Box::new(native_dt)),
            ])
        ),
    );
    assert!(err_dt.get().is_none());
}

/// Regression for Concern 1: legacy `[null]` doc with a stale `_exists:fid` marker
/// plus a multi-valued `[0, 7]` doc causes `total_tokens == exists_df` even though
/// the segment is neither single-valued nor clean of stale markers. Complete matching
/// ID sets (not just counts) must match native `RangeQuery` exactly.
#[test]
fn legacy_null_exists_marker_and_multivalued_doc_never_swap_ids() {
    let mapping = json!({"properties": {
        "cik": {"type": "long"},
        "fid": {"type": "long", "doc_values": false},
    }});
    let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
    let index = Index::create_in_ram(schema.tantivy_schema.clone());
    let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();

    // 120 positive fid documents (1 token each, 1 _exists each).
    for i in 1..=120i64 {
        let source = json!({"cik": 42, "fid": i});
        writer
            .add_document(schema.build_document(&format!("pos-{i}"), &source).unwrap())
            .unwrap();
    }
    // 1 legacy `[null]` document that has a stale `_exists:fid` marker and 0 fid tokens.
    let mut legacy_doc = schema
        .build_document("legacy-null", &json!({"cik": 42, "fid": [null]}))
        .unwrap();
    legacy_doc.add_text(schema.exists_field, "fid");
    writer.add_document(legacy_doc).unwrap();

    // 1 multi-valued `[0, 7]` document (2 fid tokens, 1 _exists) -> total_tokens == exists_df == 122!
    writer
        .add_document(
            schema
                .build_document("multi-0-7", &json!({"cik": 42, "fid": [0, 7]}))
                .unwrap(),
        )
        .unwrap();
    writer.commit().unwrap();

    let searcher = index.reader().unwrap().searcher();
    let fid_field = schema.field_handle("fid").unwrap();
    let seg = searcher.segment_reader(0);
    // Confirm the exact counterexample condition: total_num_tokens == exists_df == 122.
    assert_eq!(
        seg.inverted_index(fid_field).unwrap().total_num_tokens(),
        122
    );
    assert_eq!(
        seg.inverted_index(schema.exists_field)
            .unwrap()
            .doc_freq(&Term::from_field_text(schema.exists_field, "fid"))
            .unwrap(),
        122
    );

    let native = RangeQuery::new(
        Bound::Excluded(Term::from_field_i64(fid_field, 0)),
        Bound::Unbounded,
    );
    let expected = collect_ids(&searcher, &schema, &native);
    assert_eq!(expected.len(), 121);
    assert!(expected.contains("multi-0-7"));
    assert!(!expected.contains("legacy-null"));

    // Standalone range query
    let standalone =
        compile_es_query(&json!({"range": {"fid": {"gt": 0}}}), &schema, &index).unwrap();
    let actual_standalone = collect_ids(&searcher, &schema, &*standalone.query);
    standalone.check_runtime_error().unwrap();
    assert_eq!(actual_standalone, expected);

    // Conjunction with selective filter (exercises scorer_danger + seek_danger)
    let conjunction = compile_es_query(
        &json!({"bool": {"filter": [{"term": {"cik": 42}}, {"range": {"fid": {"gt": 0}}}]}}),
        &schema,
        &index,
    )
    .unwrap();
    let actual_conj = collect_ids(&searcher, &schema, &*conjunction.query);
    conjunction.check_runtime_error().unwrap();
    assert_eq!(actual_conj, expected);
}

/// Regression for Concern 2: literal dotted keys like `"attr.fid": 61` must match
/// identically both standalone and inside a selective conjunction.
#[test]
fn literal_dotted_keys_match_identically_standalone_and_in_conjunction() {
    let mapping = json!({"properties": {
        "cik": {"type": "long"},
        "attr": {
            "properties": {
                "fid": {"type": "long", "doc_values": false}
            }
        }
    }});
    let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
    let index = Index::create_in_ram(schema.tantivy_schema.clone());
    let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();

    // Populate > 32 distinct values so the broad candidate-driven path activates.
    for i in 1..=80i64 {
        let source = if i == 61 {
            json!({"cik": 99, "attr.fid": 61})
        } else if i == 62 {
            json!({"cik": 99, "attr": {"fid": 62}})
        } else if i == 63 {
            json!({"cik": 99, "attr.fid": [0, 63]})
        } else {
            json!({"cik": i % 5, "attr": {"fid": i}})
        };
        writer
            .add_document(schema.build_document(&format!("doc-{i}"), &source).unwrap())
            .unwrap();
    }
    writer.commit().unwrap();
    let searcher = index.reader().unwrap().searcher();

    let standalone = compile_es_query(
        &json!({"range": {"attr.fid": {"gte": 10}}}),
        &schema,
        &index,
    )
    .unwrap();
    let standalone_ids = collect_ids(&searcher, &schema, &*standalone.query);
    standalone.check_runtime_error().unwrap();
    assert!(standalone_ids.contains("doc-61"));
    assert!(standalone_ids.contains("doc-62"));
    assert!(standalone_ids.contains("doc-63"));

    let conj = compile_es_query(
        &json!({"bool": {"filter": [
            {"term": {"cik": 99}},
            {"range": {"attr.fid": {"gte": 10}}}
        ]}}),
        &schema,
        &index,
    )
    .unwrap();
    let conj_ids = collect_ids(&searcher, &schema, &*conj.query);
    conj.check_runtime_error().unwrap();
    assert_eq!(
        conj_ids,
        BTreeSet::from(["doc-61".into(), "doc-62".into(), "doc-63".into()])
    );
}

/// Regression for Concern 3: missing or malformed stored `_source` during
/// candidate-driven range evaluation must surface an internal error via
/// `check_runtime_error` instead of silently returning empty or partial hits.
#[test]
fn corrupt_or_missing_stored_source_surfaces_runtime_error() {
    let mapping = json!({"properties": {
        "cik": {"type": "long"},
        "fid": {"type": "long", "doc_values": false},
    }});
    let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
    let index = Index::create_in_ram(schema.tantivy_schema.clone());
    let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();

    // Populate > 32 distinct fid terms so the broad candidate-driven path runs.
    for i in 1..=60i64 {
        writer
            .add_document(
                schema
                    .build_document(&format!("ok-{i}"), &json!({"cik": 1, "fid": i}))
                    .unwrap(),
            )
            .unwrap();
    }
    // Document with malformed stored `_source` JSON.
    let mut bad_json = TantivyDocument::new();
    bad_json.add_text(schema.id_field, "bad-json");
    bad_json.add_text(schema.source_field, "{not valid json");
    bad_json.add_i64(schema.field_handle("cik").unwrap(), 2);
    bad_json.add_i64(schema.field_handle("fid").unwrap(), 500);
    bad_json.add_text(schema.exists_field, "fid");
    writer.add_document(bad_json).unwrap();

    // Document missing stored `_source` entirely.
    let mut missing_src = TantivyDocument::new();
    missing_src.add_text(schema.id_field, "missing-src");
    missing_src.add_i64(schema.field_handle("cik").unwrap(), 3);
    missing_src.add_i64(schema.field_handle("fid").unwrap(), 600);
    missing_src.add_text(schema.exists_field, "fid");
    writer.add_document(missing_src).unwrap();
    writer.commit().unwrap();

    let searcher = index.reader().unwrap().searcher();
    for (cik, expected_substr) in [
        (2i64, "invalid stored source JSON"),
        (3i64, "missing stored source"),
    ] {
        let compiled = compile_es_query(
            &json!({"bool": {"filter": [
                {"term": {"cik": cik}},
                {"range": {"fid": {"gt": 0}}}
            ]}}),
            &schema,
            &index,
        )
        .unwrap();
        let err = compiled
            .execute(|q| Ok(searcher.search(q, &Count)?))
            .expect_err("corrupt/missing stored source must fail instead of returning empty");
        match err {
            AppError::Internal(msg) => assert!(
                msg.contains(expected_substr),
                "unexpected error message: {msg}"
            ),
            other => panic!("expected AppError::Internal, got {other:?}"),
        }
    }
}

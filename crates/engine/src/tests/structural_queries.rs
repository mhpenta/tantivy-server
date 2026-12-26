use std::hint::black_box;
use std::time::Instant;

use crate::error::{AppError, Result};
use crate::query::compile_es_query;
use crate::schema::{register_analyzers, CompiledSchema};
use serde_json::{json, Value};
use tantivy::collector::TopDocs;
use tantivy::{DocAddress, Index, Score};

fn fixture() -> Result<(CompiledSchema, Index)> {
    let mapping = json!({"properties":{
        "body":{"type":"text"}, "tag":{"type":"keyword"}, "rank":{"type":"long"},
        "company":{"type":"nested","properties":{"name":{"type":"text"}}}
    }});
    let schema = CompiledSchema::from_es_definition(None, Some(&mapping))?;
    let index = Index::create_in_ram(schema.tantivy_schema.clone());
    register_analyzers(&index);
    let mut writer = index.writer_with_num_threads(1, 20_000_000)?;
    for (rank, (body, tag, name)) in [
        ("market risk factors", "10-X", "Apple Computer"),
        ("risk in the market", "10-X", "Apple"),
        ("credit risk", "10-Y", "Bank"),
        ("market outlook", "10-Y", "Energy"),
    ]
    .into_iter()
    .enumerate()
    {
        let doc = json!({"body":body, "rank":rank, "tag":tag, "company":[{"name":name}]});
        writer.add_document(schema.build_document(&rank.to_string(), &doc)?)?;
    }
    writer.commit()?;
    writer.wait_merging_threads()?;
    Ok((schema, index))
}

// cargo test -p tantivy-server-engine --release --lib tests::structural_queries -- --ignored --nocapture
#[test]
#[ignore = "release benchmark for structural query compilation"]
fn benchmark_structural_query_compilation() -> Result<()> {
    let (schema, index) = fixture()?;
    for (name, raw) in [
        ("term", json!({"term":{"tag":"10-X"}})),
        (
            "conjunction",
            json!({"bool":{
                "filter":[{"range":{"rank":{"gte":0}}},{"term":{"tag":"10-X"}}],
                "must":{"match":{"body":"market risk"}}
            }}),
        ),
        (
            "optional",
            json!({"bool":{
                "should":[{"match":{"body":"market"}},{"term":{"tag":"10-Y"}}],
                "must_not":{"term":{"rank":2}},"minimum_should_match":"50%","boost":2
            }}),
        ),
        (
            "nested",
            json!({"nested":{"path":"company","query":{"match":{"company.name":"Apple"}}}}),
        ),
        (
            "interval_match",
            json!({"intervals":{"body":{"match":{
                "query":"market risk","ordered":true,"max_gaps":0
            }}}}),
        ),
        (
            "all_of",
            json!({"intervals":{"body":{"all_of":{"ordered":false,"max_gaps":4,
                "intervals":[{"match":{"query":"market"}},{"prefix":{"prefix":"RIS"}}]
            }}}}),
        ),
    ] {
        let start = Instant::now();
        for _ in 0..40_000 {
            black_box(compile_es_query(black_box(&raw), &schema, &index)?);
        }
        eprintln!("{name} compile_ns={}", start.elapsed().as_nanos() / 40_000);
    }
    Ok(())
}

#[test]
fn extracting_a_range_preserves_union_scores_and_exclusions() -> Result<()> {
    use crate::fast_field_cache::FastFieldCache;
    use crate::query::compile_es_query_with_cache;
    use std::sync::Arc;

    let (schema, index) = fixture()?;
    let searcher = index.reader()?.searcher();
    let cache = Arc::new(FastFieldCache::new());
    for exclude in [json!([]), json!({"term":{"rank":2}})] {
        let raw = json!({"bool":{
            "must":{"match":{"body":"market risk"}},
            "filter":{"range":{"rank":{"gte":1}}},
            "must_not":exclude,
            "boost":1.25
        }});
        let hits = |cache| -> Result<_> {
            let compiled = compile_es_query_with_cache(&raw, &schema, &index, cache)?;
            Ok(searcher.search(&compiled.query, &TopDocs::with_limit(4).order_by_score())?)
        };
        let actual = hits(Some(&cache))?;
        assert_eq!(actual.len(), if exclude.is_array() { 3 } else { 2 });
        assert_eq!(actual, hits(None)?);
    }
    Ok(())
}

#[test]
fn boolean_groups_keep_defaults_scores_and_highlight_scope() -> Result<()> {
    let (schema, index) = fixture()?;
    let searcher = index.reader()?.searcher();
    let hits = |raw: Value| -> Result<Vec<(Score, DocAddress)>> {
        let compiled = compile_es_query(&raw, &schema, &index)?;
        Ok(searcher.search(&compiled.query, &TopDocs::with_limit(4).order_by_score())?)
    };
    let risk = json!({"match":{"body":"risk"}});
    let market = json!({"match":{"body":"market"}});
    let report = json!({"term":{"tag":"10-X"}});
    assert_eq!(
        hits(json!({"bool":{"must":null,"filter":[],"should":null,"must_not":null,"boost":3}}))?,
        hits(json!({}))?
    );
    assert_eq!(hits(json!({"bool":{"must_not":report}}))?.len(), 2);
    assert_eq!(hits(json!({"bool":{"should":risk}}))?.len(), 3);
    assert_eq!(
        hits(json!({"bool":{"should":[risk,market],"minimum_should_match":"100%"}}))?.len(),
        2
    );
    assert!(hits(json!({"bool":{"should":risk,"minimum_should_match":2}}))?.is_empty());
    assert_eq!(
        hits(json!({"bool":{"must":risk,"should":market}}))?.len(),
        3
    );
    let raw = json!({"bool":{"must":risk,"filter":report,"must_not":{"match":{"body":"factors"}}}});
    let result = hits(raw.clone())?;
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].1.doc_id, 1);
    assert_eq!(
        result,
        hits(json!({"bool":{
            "must":[risk],"filter":[report],"must_not":[{"match":{"body":"factors"}}]
        }}))?
    );
    let hl = compile_es_query(&raw, &schema, &index)?.highlight;
    assert_eq!(hl.fields.len(), 1);
    assert_eq!(hl.fields["body"].terms.len(), 1);
    assert!(hl.fields["body"].terms.contains("risk"));
    Ok(())
}

#[test]
fn dis_max_preserves_scoring_and_filter_context() -> Result<()> {
    let (schema, index) = fixture()?;
    let searcher = index.reader()?.searcher();
    let hits = |raw: Value| -> Result<Vec<(Score, DocAddress)>> {
        let compiled = compile_es_query(&raw, &schema, &index)?;
        Ok(searcher.search(&compiled.query, &TopDocs::with_limit(4).order_by_score())?)
    };
    let risk = json!({"match":{"body":"risk"}});
    let market = json!({"match":{"body":"market"}});
    let group = json!({"dis_max":{"queries":[risk,market]}});
    assert_eq!(
        hits(json!({"dis_max":{"queries":[risk]}}))?,
        hits(risk.clone())?
    );
    let mut individual = hits(risk)?;
    individual.extend(hits(market)?);
    let scores = hits(group.clone())?;
    assert_eq!(scores.len(), 4);
    for (score, addr) in scores {
        let best = individual
            .iter()
            .filter(|(_, doc)| *doc == addr)
            .map(|(s, _)| *s)
            .reduce(Score::max)
            .unwrap();
        assert_eq!(score, best);
    }
    let compiled = compile_es_query(&group, &schema, &index)?;
    assert_eq!(compiled.highlight.fields["body"].terms.len(), 2);
    let filtered = json!({"bool":{"filter":{"dis_max":{"queries":[
        {"match":{"body":"credit"}},{"match":{"body":"outlook"}}
    ]}}}});
    let compiled = compile_es_query(&filtered, &schema, &index)?;
    assert!(compiled.highlight.fields.is_empty());
    assert_eq!(
        searcher.search(&compiled.query, &tantivy::collector::Count)?,
        2
    );
    let repeated = json!({"dis_max":{"queries":[{"match_all":{}},{"match_all":{}}],
        "tie_breaker":0.5}});
    assert_eq!(hits(repeated)?, hits(json!({"match_all":{"boost":1.5}}))?);
    Ok(())
}

#[test]
fn nested_queries_preserve_parent_context_and_dotted_fields() -> Result<()> {
    let (schema, index) = fixture()?;
    let searcher = index.reader()?.searcher();
    let inner = json!({"match":{"company.name":"Apple"}});
    let plain = compile_es_query(&inner, &schema, &index)?;
    let expected = searcher.search(&plain.query, &TopDocs::with_limit(4).order_by_score())?;
    assert_eq!(expected.len(), 2);
    for raw in [
        json!({"nested":{"query":inner}}),
        json!({"nested":{"path":"company","query":inner,"score_mode":"avg"}}),
    ] {
        let compiled = compile_es_query(&raw, &schema, &index)?;
        assert_eq!(compiled.highlight.fields, plain.highlight.fields);
        assert_eq!(
            searcher.search(&compiled.query, &TopDocs::with_limit(4).order_by_score())?,
            expected
        );
    }
    let filtered =
        json!({"bool":{"filter":{"nested":{"query":inner}},"must":{"term":{"tag":"10-X"}}}});
    let compiled = compile_es_query(&filtered, &schema, &index)?;
    assert!(!compiled.highlight.fields.contains_key("company.name"));
    assert_eq!(
        searcher.search(&compiled.query, &tantivy::collector::Count)?,
        2
    );
    Ok(())
}

#[test]
fn interval_rule_selection_boosts_and_short_circuits() -> Result<()> {
    let (schema, index) = fixture()?;
    let searcher = index.reader()?.searcher();
    let phrase = json!({"intervals":{"body":{"boost":2,"prefix":{"prefix":"credit"},
        "match":{"query":"market risk","ordered":true,"max_gaps":0}},"boost":3}});
    let compiled = compile_es_query(&phrase, &schema, &index)?;
    assert_eq!(
        compiled.highlight.fields["body"].phrases[0].terms,
        [(0, "market".into()), (1, "risk".into())]
    );
    let hits = searcher.search(&compiled.query, &TopDocs::with_limit(4).order_by_score())?;
    let boosted = compile_es_query(
        &json!({"match_phrase":{"body":{"query":"market risk","boost":6}}}),
        &schema,
        &index,
    )?;
    let baseline = searcher.search(&boosted.query, &TopDocs::with_limit(4).order_by_score())?;
    assert_eq!(hits.len(), 1);
    assert_eq!(hits, baseline);

    let raw = json!({"intervals":{"body":{"all_of":{"ordered":"ignored","max_gaps":-1,
        "intervals":[{"match":{"query":"market"}},{"prefix":{"prefix":"RIS","max_expansions":null}}]}}}});
    let compiled = compile_es_query(&raw, &schema, &index)?;
    assert_eq!(compiled.highlight.fields["body"].prefixes, ["ris"]);
    assert!(compiled.highlight.fields["body"].terms.contains("market"));
    assert_eq!(
        searcher.search(&compiled.query, &tantivy::collector::Count)?,
        2
    );

    for raw in [
        json!({"intervals":{"unmapped":{"match":{"max_gaps":51}}}}),
        json!({"intervals":{"body":{"all_of":{"intervals":[]}}}}),
        json!({"intervals":{"body":{"all_of":{"intervals":[{"match":{"query":""}},null]}}}}),
    ] {
        let compiled = compile_es_query(&raw, &schema, &index)?;
        assert_eq!(
            searcher.search(&compiled.query, &tantivy::collector::Count)?,
            0,
            "{raw}"
        );
    }
    Ok(())
}

#[test]
fn validation_preserves_first_error_and_clause_specific_messages() -> Result<()> {
    let (schema, index) = fixture()?;
    for (raw, expected) in [
        (
            json!({"term":null,"ids":null}),
            "query clause must have exactly one top-level key, got 2",
        ),
        (json!({"bool":null}), "bool query must be an object"),
        (
            json!({"bool":{"must":[null],"extra":1}}),
            "query clause must be a JSON object",
        ),
        (
            json!({"bool":{"extra":1,"must":[null]}}),
            "unsupported bool option 'extra'",
        ),
        (
            json!({"bool":{"minimum_should_match":null,"filter":{"bad":1}}}),
            "unsupported query clause 'bad'",
        ),
        (
            json!({"bool":{"minimum_should_match":null}}),
            "minimum_should_match must be integer or string",
        ),
        (json!({"nested":false}), "nested query must be an object"),
        (
            json!({"nested":{"path":"company"}}),
            "nested query requires 'query'",
        ),
        (
            json!({"nested":{"query":null}}),
            "query clause must be a JSON object",
        ),
        (
            json!({"intervals":{"boost":"2","body":{},"rank":{}}}),
            "intervals boost must be numeric",
        ),
        (
            json!({"intervals":{"body":{},"rank":{},"boost":-1}}),
            "intervals query must specify exactly one field",
        ),
        (
            json!({"intervals":{"unmapped":false}}),
            "intervals rule must be an object",
        ),
        (
            json!({"intervals":{"body":{"match":{"max_gaps":51}}}}),
            "intervals.match requires 'query'",
        ),
        (
            json!({"intervals":{"body":{"all_of":{"max_gaps":51}}}}),
            "intervals max_gaps must not exceed 50",
        ),
        (
            json!({"intervals":{"body":{"all_of":{"intervals":[{"match":{"query":"risk","boost":2}}]}}}}),
            "unsupported intervals.match option 'boost'",
        ),
        (
            json!({"intervals":{"body":{"all_of":{"intervals":[{"prefix":{}}]}}}}),
            "intervals leaf prefix requires 'prefix'",
        ),
    ] {
        let Err(AppError::Invalid(reason)) = compile_es_query(&raw, &schema, &index) else {
            panic!("expected invalid query for {raw}");
        };
        assert_eq!(reason, expected, "{raw}");
    }
    Ok(())
}

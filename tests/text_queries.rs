use std::hint::black_box;
use std::time::Instant;

use serde_json::{json, Value};
use tantivy::collector::TopDocs;
use tantivy::{DocAddress, Index, Score};
use tantivy_server::engine::query::compile_es_query;
use tantivy_server::engine::schema::{register_analyzers, CompiledSchema};
use tantivy_server::error::{AppError, Result};

fn fixture() -> Result<(CompiledSchema, Index)> {
    let mapping = json!({"properties": {
        "body":{"type":"text"}, "title":{"type":"text"},
        "tag":{"type":"keyword"}, "rank":{"type":"long"}
    }});
    let schema = CompiledSchema::from_es_definition(None, Some(&mapping))?;
    let index = Index::create_in_ram(schema.tantivy_schema.clone());
    register_analyzers(&index);
    let mut writer = index.writer_with_num_threads(1, 20_000_000)?;
    for (rank, (body, title, tag)) in [
        ("market risk", "market risk", "SEC"),
        ("risk factors", "annual report", "sec"),
        ("market outlook", "credit risk", "other"),
    ]
    .into_iter()
    .enumerate()
    {
        let doc = json!({"body":body, "title":title, "rank":rank, "tag":tag});
        writer.add_document(schema.build_document(&rank.to_string(), &doc)?)?;
    }
    writer.commit()?;
    writer.wait_merging_threads()?;
    Ok((schema, index))
}

#[test]
fn shorthand_defaults_and_operator_rules_preserve_scores() -> Result<()> {
    let (schema, index) = fixture()?;
    let searcher = index.reader()?.searcher();
    let hits = |raw: Value| -> Result<Vec<(Score, DocAddress)>> {
        let query = compile_es_query(&raw, &schema, &index)?;
        searcher
            .search(&query.query, &TopDocs::with_limit(3).order_by_score())
            .map_err(Into::into)
    };
    let either = hits(json!({"match":{"body":"market risk"}}))?;
    assert_eq!(either.len(), 3);
    let both = hits(json!({"match":{"body":{"query":"market risk","operator":"AnD"}}}))?;
    assert_eq!(both.len(), 1);
    assert_eq!(
        hits(json!({"match":{"body":{
            "query":"market risk","operator":"bad","boost":"2","analyzer":false,"extra":true
        }}}))?,
        either
    );
    assert_eq!(
        hits(
            json!({"query_string":{"query":"market risk","default_field":"body","default_operator":"AND"}})
        )?,
        both
    );
    assert_eq!(
        hits(json!({"match":{"rank":{"query":1,"fuzziness":"invalid"}}}))?.len(),
        1
    );
    assert_eq!(
        hits(json!({"query_string":{"query":" *:* ","default_operator":"bad"}}))?.len(),
        3
    );
    assert!(hits(json!({"query_string":{"query":12,"default_operator":"bad"}}))?.is_empty());
    assert_eq!(
        hits(json!({"term":{"rank":1}}))?,
        hits(json!({"term":{"rank":{"value":1,"boost":null}}}))?
    );
    assert_eq!(
        hits(json!({"terms":{"tag":["SEC","sec"],"boost":1}}))?.len(),
        2
    );
    assert_eq!(hits(json!({"ids":{"values":[0,"2"]}}))?.len(), 2);
    assert_eq!(hits(json!({"exists":{"field":"body"}}))?.len(), 3);
    Ok(())
}

#[test]
fn pattern_aliases_and_case_handling_preserve_matches() -> Result<()> {
    let (schema, index) = fixture()?;
    let searcher = index.reader()?.searcher();
    for pattern in [
        json!({"prefix":{"tag":"SE"}}),
        json!({"prefix":{"tag":{"value":"SE","case_insensitive":"true"}}}),
        json!({"wildcard":{"tag":{"wildcard":"S?C"}}}),
        json!({"wildcard":{"tag":{"value":"S?C","wildcard":"other"}}}),
    ] {
        let query = compile_es_query(&pattern, &schema, &index)?;
        let result = searcher.search(&query.query, &TopDocs::with_limit(3).order_by_score())?;
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].1.doc_id, 0);
    }
    for pattern in [
        json!({"prefix":{"body":"MAR"}}),
        json!({"wildcard":{"body":{"value":"MaR*"}}}),
    ] {
        let query = compile_es_query(&pattern, &schema, &index)?;
        assert_eq!(
            searcher.search(&query.query, &tantivy::collector::Count)?,
            2
        );
    }
    Ok(())
}

#[test]
fn multi_match_applies_field_and_query_boosts_once() -> Result<()> {
    let (schema, index) = fixture()?;
    let searcher = index.reader()?.searcher();
    for mode in ["best_fields", "most_fields", "phrase", "phrase_prefix"] {
        let score = |fields: Value, boost: f64| -> Result<_> {
            let raw = json!({"multi_match":{
                "query":"market risk", "fields":fields, "type":mode, "boost":boost,
                "tie_breaker":0.25,"analyzer":"keyword"
            }});
            let query = compile_es_query(&raw, &schema, &index)?;
            Ok(searcher.search(&query.query, &TopDocs::with_limit(1).order_by_score())?[0].0)
        };
        let base = score(json!(["body", "title"]), 1.0)?;
        let boosted = score(json!(["body^2", false, "title^2"]), 3.0)?;
        assert!(base > 0.0 && (boosted - 6.0 * base).abs() < 1e-5, "{mode}");
    }
    Ok(())
}

#[test]
fn invalid_text_options_keep_error_messages_and_precedence() -> Result<()> {
    let (schema, index) = fixture()?;
    for (raw, expected) in [
        (
            json!({"match":{"body":{}}}),
            "match object requires 'query'",
        ),
        (
            json!({"match":{"body":{"query":"risk","fuzziness":null}}}),
            "invalid fuzziness value",
        ),
        (
            json!({"multi_match":{"fields":false,"type":"bad"}}),
            "multi_match requires 'query'",
        ),
        (
            json!({"multi_match":{"query":"risk","type":"bad"}}),
            "multi_match requires 'fields' array",
        ),
        (
            json!({"multi_match":{"query":"risk","fields":[],"type":"bad","tie_breaker":2}}),
            "unsupported multi_match type 'bad'",
        ),
        (
            json!({"multi_match":{"query":"risk","fields":[],"tie_breaker":"0"}}),
            "multi_match tie_breaker must be numeric",
        ),
        (
            json!({"query_string":{"query":"(","default_operator":"xor"}}),
            "invalid query_string.default_operator 'xor'",
        ),
        (
            json!({"prefix":{"body":{"wildcard":"x"}}}),
            "prefix object requires 'value'",
        ),
        (
            json!({"wildcard":{"body":{"value":null,"wildcard":"x"}}}),
            "wildcard requires 'value'",
        ),
        (
            json!({"term":{"rank":{"boost":2}}}),
            "term object requires 'value'",
        ),
        (
            json!({"terms":{"rank":42,"tag":[]}}),
            "terms query accepts only one field",
        ),
        (
            json!({"ids":{"values":null}}),
            "ids query requires 'values' array",
        ),
        (
            json!({"exists":{"field":1}}),
            "exists query requires 'field'",
        ),
    ] {
        let Err(AppError::Invalid(reason)) = compile_es_query(&raw, &schema, &index) else {
            panic!("expected invalid query for {raw}");
        };
        assert_eq!(reason, expected, "{raw}");
    }
    Ok(())
}

// cargo test --release --test text_queries -- --ignored --nocapture
#[test]
#[ignore = "release benchmark for text query compilation"]
fn benchmark_text_query_compilation() -> Result<()> {
    let (schema, index) = fixture()?;
    for (name, raw, repeats) in [
        ("shorthand", json!({"match":{"body":"market risk"}}), 40_000),
        (
            "match",
            json!({"match":{"body":{"query":"market risk","operator":"and","boost":1.5}}}),
            40_000,
        ),
        (
            "multi_match",
            json!({"multi_match":{"query":"market risk","fields":["title^2","body"],"tie_breaker":0.3}}),
            30_000,
        ),
        (
            "query_string",
            json!({"query_string":{"query":"market risk","default_operator":"and","default_field":"body"}}),
            30_000,
        ),
        (
            "prefix",
            json!({"prefix":{"tag":{"value":"SE","boost":1.5}}}),
            1000,
        ),
        (
            "wildcard",
            json!({"wildcard":{"tag":{"wildcard":"S?C"}}}),
            1000,
        ),
    ] {
        let start = Instant::now();
        for _ in 0..repeats {
            black_box(compile_es_query(black_box(&raw), &schema, &index)?);
        }
        eprintln!("{name} compile_ns={}", start.elapsed().as_nanos() / repeats);
    }
    Ok(())
}

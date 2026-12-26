use std::hint::black_box;
use std::time::Instant;

use crate::error::{AppError, Result};
use crate::query::compile_es_query;
use crate::schema::{register_analyzers, CompiledSchema};
use serde_json::{json, Value};
use tantivy::collector::TopDocs;
use tantivy::{DocAddress, Index, Score};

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
        ("market risk", "market risk", "TAG"),
        ("risk factors", "annual report", "tag"),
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
    assert!(matches!(
        hits(json!({"match":{"body":{"query":"market risk","operator":"bad"}}})),
        Err(AppError::Invalid(reason)) if reason.contains("operator")
    ));
    // Phrase-only options sent by clients without fuzziness are inert here.
    assert_eq!(
        hits(json!({"match":{"body":{"query":"market risk","slop":1,"max_expansions":5}}}))?,
        either
    );
    assert_eq!(
        hits(
            json!({"query_string":{"query":"market risk","default_field":"body","default_operator":"AND"}})
        )?,
        both
    );
    assert!(matches!(
        hits(json!({"match":{"rank":{"query":1,"fuzziness":"invalid"}}})),
        Err(AppError::Invalid(reason)) if reason.contains("fuzziness")
    ));
    assert_eq!(hits(json!({"query_string":{"query":" *:* "}}))?.len(), 3);
    for text in ["", " \t\n "] {
        assert!(hits(json!({"query_string":{"query":text}}))?.is_empty());
        assert_eq!(
            hits(json!({"bool":{"must_not":{"query_string":{"query":text}}}}))?.len(),
            3
        );
    }
    assert_eq!(
        hits(json!({"term":{"rank":1}}))?,
        hits(json!({"term":{"rank":{"value":1,"boost":null}}}))?
    );
    assert_eq!(
        hits(json!({"terms":{"tag":["TAG","tag"],"boost":1}}))?.len(),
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
        json!({"prefix":{"tag":"TA"}}),
        json!({"prefix":{"tag":{"value":"TA","case_insensitive":false}}}),
        json!({"wildcard":{"tag":"T?G"}}),
        json!({"wildcard":{"tag":{"wildcard":"T?G"}}}),
        json!({"wildcard":{"tag":{"value":"T?G"}}}),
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
    for (kind, key, pattern) in [
        ("prefix", "value", "Ta"),
        ("wildcard", "value", "Ta?"),
        ("wildcard", "wildcard", "Ta?"),
    ] {
        let run = |boost: Score| -> Result<_> {
            let raw = json!({(kind):{"tag":{
                (key):pattern,"case_insensitive":true,"boost":boost,"_name":"tag_match"
            }}});
            let compiled = compile_es_query(&raw, &schema, &index)?;
            use crate::highlight::FoldedMatcher;
            let expected = if kind == "prefix" {
                FoldedMatcher::Prefix(pattern.to_ascii_lowercase())
            } else {
                FoldedMatcher::Wildcard(pattern.to_ascii_lowercase())
            };
            assert_eq!(compiled.highlight.fields["tag"].folded, [expected]);
            let mut hits =
                searcher.search(&compiled.query, &TopDocs::with_limit(3).order_by_score())?;
            hits.sort_by_key(|(_, addr)| addr.doc_id);
            Ok(hits)
        };
        let base = run(1.0)?;
        assert_eq!(base.len(), 2);
        assert_eq!([base[0].1.doc_id, base[1].1.doc_id], [0, 1]);
        assert!(base.iter().all(|(score, _)| *score > 0.0));
        for factor in [0.0, 2.5] {
            let expected: Vec<_> = base
                .iter()
                .map(|(score, addr)| (score * factor, *addr))
                .collect();
            assert_eq!(run(factor)?, expected);
        }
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
            json!({"query_string":{"query":12,"default_operator":"bad"}}),
            "query_string.query must be a string",
        ),
        (
            json!({"query_string":{"query":"*:*","default_operator":"bad"}}),
            "invalid query_string.default_operator 'bad'",
        ),
        (
            json!({"prefix":{"body":{"wildcard":"x"}}}),
            "unsupported prefix option 'wildcard', remove it or use a supported query",
        ),
        (
            json!({"wildcard":{"body":{"value":null,"wildcard":"x"}}}),
            "wildcard accepts either 'value' or 'wildcard', specify only one",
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

// cargo test -p tantivy-server-engine --release --lib tests::text_queries -- --ignored --nocapture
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
            json!({"prefix":{"tag":{"value":"TA","boost":1.5}}}),
            1000,
        ),
        (
            "wildcard",
            json!({"wildcard":{"tag":{"wildcard":"T?G"}}}),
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

#[test]
fn query_string_boosts_each_field_once_and_scopes_highlights() -> Result<()> {
    let (schema, index) = fixture()?;
    let searcher = index.reader()?.searcher();
    let score = |options: Value| -> Result<_> {
        let compiled = compile_es_query(&json!({"query_string":options}), &schema, &index)?;
        let hits = searcher.search(&compiled.query, &TopDocs::with_limit(3).order_by_score())?;
        Ok(hits.into_iter().find(|(_, doc)| doc.doc_id == 0).unwrap().0)
    };
    for text in ["market", "mark*", "\"market risk\""] {
        let base = score(json!({"default_field":"body","query":text}))?;
        let boosted = score(json!({"fields":["bo*^2"],"query":text,"boost":3}))?;
        assert!(
            base > 0.0 && (boosted - 6.0 * base).abs() < 1e-5,
            "{text}: {base} -> {boosted}"
        );
    }
    let body = score(json!({"fields":["body^2"],"query":"risk"}))?;
    let title = score(json!({"fields":["title"],"query":"risk"}))?;
    let both = score(json!({"fields":["body^2","title"],"query":"risk"}))?;
    assert_eq!(both, body.max(title));
    let overlap = score(json!({"fields":["body^2","bo*"],"query":"risk"}))?;
    assert_eq!(overlap, body);
    let raw = json!({"query_string":{"query":"\"market risk\" -title:credit","fields":["body^2"],"phrase_slop":4}});
    let hl = compile_es_query(&raw, &schema, &index)?.highlight;
    assert!(hl.fields["body"].terms.is_empty());
    assert_eq!(hl.fields.len(), 1);
    assert_eq!(hl.fields["body"].phrases[0].slop, 4);
    Ok(())
}

#[test]
fn case_insensitive_terms_match_ascii_variants_of_one_literal() -> Result<()> {
    let mapping =
        json!({"properties":{"tag":{"type":"keyword"},"raw":{"type":"text","analyzer":"keyword"}}});
    let schema = CompiledSchema::from_es_definition(None, Some(&mapping))?;
    let index = Index::create_in_ram(schema.tantivy_schema.clone());
    register_analyzers(&index);
    let mut writer = index.writer_with_num_threads(1, 20_000_000)?;
    for (i, word) in [
        "MiX.É*",
        "mix.É*",
        "MIX.é*",
        "MIXaÉ*",
        "MIX.Étail",
        "/ABC/",
        "LongMixedCaseIdentifier",
    ]
    .iter()
    .enumerate()
    {
        writer.add_document(
            schema.build_document(&i.to_string(), &json!({"tag":word,"raw":word}))?,
        )?;
    }
    writer.commit()?;
    let searcher = index.reader()?.searcher();
    let oversized = json!({"term":{"tag":{"value":"A".repeat(1025),"case_insensitive":true}}});
    assert!(matches!(compile_es_query(&oversized, &schema, &index),
        Err(AppError::Invalid(reason)) if reason.contains("1024")));
    for field in ["tag", "raw"] {
        for (value, n) in [
            ("mix.É*", 2),
            ("mix.é*", 1),
            ("MIX", 0),
            ("longmixedcaseidentifier", 1),
        ] {
            let raw = json!({"term":{(field):{"value":value,"case_insensitive":true}}});
            let compiled = compile_es_query(&raw, &schema, &index)?;
            assert_eq!(
                searcher.search(&compiled.query, &tantivy::collector::Count)?,
                n,
                "{raw}"
            );
        }
    }
    for literal in [r"\/ABC\/", r#""/ABC/""#] {
        let raw = json!({"query_string":{"query":literal,"fields":["tag"]}});
        let compiled = compile_es_query(&raw, &schema, &index)?;
        assert_eq!(
            searcher.search(&compiled.query, &tantivy::collector::Count)?,
            1
        );
    }
    Ok(())
}

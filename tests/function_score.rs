use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use serde_json::{json, Value};
use tantivy::collector::TopDocs;
use tantivy::Index;
use tantivy_server::engine::fast_field_cache::FastFieldCache;
use tantivy_server::engine::query::{compile_es_query, compile_es_query_with_cache};
use tantivy_server::engine::schema::{register_analyzers, CompiledSchema};
use tantivy_server::error::{AppError, Result};

fn fixture(count: usize) -> Result<(CompiledSchema, Index)> {
    let mapping = json!({"properties": {
        "rank": {"type":"long"},
        "price": {"type":"double"},
        "filed": {"type":"date"},
        "form": {"type":"keyword"},
        "uncached": {"type":"long","doc_values":false}
    }});
    let schema = CompiledSchema::from_es_definition(None, Some(&mapping))?;
    let index = Index::create_in_ram(schema.tantivy_schema.clone());
    register_analyzers(&index);
    if count > 0 {
        let mut writer = index.writer_with_num_threads(1, 20_000_000)?;
        for n in 0..count {
            let doc = json!({
                "rank": n, "price": n as f64 * 0.5,
                "filed": 1_735_689_600_000_i64 - n as i64 * 86_400_000,
                "form": if n % 2 == 0 { "10k" } else { "10q" }
            });
            writer.add_document(schema.build_document(&n.to_string(), &doc)?)?;
        }
        writer.commit()?;
        writer.wait_merging_threads()?;
    }
    Ok((schema, index))
}

#[test]
fn score_forms_and_defaults_are_equivalent() -> Result<()> {
    let (schema, index) = fixture(3)?;
    let searcher = index.reader()?.searcher();
    let scores = |options: Value| -> Result<Vec<f32>> {
        let query = compile_es_query(&json!({"function_score": options}), &schema, &index)?;
        let hits = searcher.search(&query.query, &TopDocs::with_limit(3).order_by_score())?;
        query.check_runtime_error()?;
        Ok(hits.into_iter().map(|(score, _)| score).collect())
    };
    for options in [
        json!({}),
        json!({"functions":[]}),
        json!({"query":null,"boost":null,"score_mode":"","boost_mode":false}),
    ] {
        assert_eq!(scores(options)?, [1.0; 3]);
    }
    for options in [
        json!({"weight":2,"exp":null}),
        json!({"functions":[{"filter":null,"weight":2}]}),
        json!({"weight":3,"max_boost":1,"boost":2,"score_mode":false}),
    ] {
        assert_eq!(scores(options)?, [2.0; 3]);
    }
    for function in [
        json!({"exp":{"rank":{"origin":0,"scale":1,"offset":0}}}),
        json!({"gauss":{"multi_value_mode":"min","price":{"origin":0.0,"scale":0.5}}}),
        json!({"linear":{"filed":{"origin":"2025-01-01","scale":"1d","offset":"0"}}}),
    ] {
        let expected = scores(json!({"functions":[function],"min_score":0.5}))?;
        assert_eq!(expected, [1.0, 0.5]);
        let mut shorthand = function;
        shorthand["min_score"] = json!(0.5);
        assert_eq!(scores(shorthand)?, expected);
    }
    Ok(())
}

#[test]
fn invalid_score_options_keep_their_error_paths_and_precedence() -> Result<()> {
    let (schema, index) = fixture(0)?;
    for (options, message) in [
        (json!(null), "function_score must be an object"),
        (
            json!({"filter":null}),
            "function_score: unsupported option 'filter'",
        ),
        (
            json!({"functions":null}),
            "function_score.functions must be an array",
        ),
        (
            json!({"functions":[],"weight":null}),
            "function_score cannot specify both functions and top-level score function options",
        ),
        (
            json!({"weight":null}),
            "function_score must specify weight or one of field_value_factor, exp, gauss, linear",
        ),
        (
            json!({"functions":[{"weight":1},false]}),
            "function_score.functions[1] must be an object",
        ),
        (
            json!({"functions":[{"boost":1}]}),
            "function_score.functions[0]: unsupported option 'boost'",
        ),
        (
            json!({"functions":[{"weight":2,"gauss":{},"linear":{},"exp":null}]}),
            "function_score.functions[0] must specify at most one of field_value_factor, exp, gauss, or linear",
        ),
        (
            json!({"functions":[{"weight":-1,"exp":{},"gauss":{}}]}),
            "function_score.functions[0].weight must be a finite nonnegative number",
        ),
        (
            json!({"exp":{},"gauss":{}}),
            "function_score must specify at most one of field_value_factor, exp, gauss, or linear",
        ),
        (
            json!({"boost":"2"}),
            "function_score.boost must be a finite number",
        ),
        (
            json!({"exp":{"rank":{},"filed":{}}}),
            "function_score.exp must contain exactly one field",
        ),
        (
            json!({"gauss":{"multi_value_mode":null}}),
            "function_score.gauss.multi_value_mode must be a string",
        ),
        (
            json!({"gauss":{"rank":{"bogus":0}}}),
            "function_score.gauss.rank: unsupported option 'bogus'",
        ),
        (
            json!({"linear":{"rank":{"scale":2}}}),
            "function_score.linear.rank.origin is required for numeric decay",
        ),
        (
            json!({"exp":{"price":{"scale":0,"origin":1}}}),
            "function_score.exp.price.scale must be positive",
        ),
        (
            json!({"exp":{"rank":{"decay":1}}}),
            "function_score.exp.rank.decay must be in (0, 1)",
        ),
        (
            json!({"functions":[{"gauss":{"filed":{"scale":null}}}]}),
            "function_score.functions[0].gauss.filed.scale is required",
        ),
    ] {
        let result = compile_es_query(&json!({"function_score":options}), &schema, &index);
        let Err(AppError::Invalid(reason)) = result else {
            panic!("expected invalid query for {options}")
        };
        assert_eq!(reason, message, "{options}");
    }
    let disabled = json!({"function_score":{"exp":{"uncached":{}}}});
    let Err(AppError::QueryShard(reason)) = compile_es_query(&disabled, &schema, &index) else {
        panic!("expected a mapping error for {disabled}")
    };
    assert_eq!(
        reason,
        "function_score.exp: field 'uncached' has doc_values disabled"
    );
    Ok(())
}

// cargo test --release --test function_score -- --ignored --nocapture
#[test]
#[ignore = "release benchmark for query compilation and scored search"]
fn benchmark_function_score() -> Result<()> {
    let (schema, index) = fixture(4096)?;
    let searcher = index.reader()?.searcher();
    let cache = Arc::new(FastFieldCache::new());
    for (name, options) in [
        ("weight", json!({"weight":1.5})),
        (
            "gauss",
            json!({"gauss":{"filed":{"origin":"2025-01-01","scale":"365d","offset":"1d"}}}),
        ),
        (
            "mixed",
            json!({
                "functions": [
                    {"filter":{"term":{"form":"10k"}},"weight":2},
                    {"field_value_factor":{"field":"price","modifier":"log1p"}},
                    {"linear":{"rank":{"origin":0,"scale":4096}}},
                    {"exp":{"filed":{"origin":"2025-01-01","scale":"90d"}}}
                ],
                "score_mode":"sum",
                "boost_mode":"replace"
            }),
        ),
    ] {
        let raw = json!({"function_score":options});
        let compile =
            || compile_es_query_with_cache(&raw, &schema, &index, Some(Arc::clone(&cache)));
        let search = || -> Result<_> {
            let query = compile()?;
            let hits = searcher.search(&query.query, &TopDocs::with_limit(10).order_by_score())?;
            query.check_runtime_error()?;
            Ok(hits)
        };
        let expected = search()?;
        assert_eq!(expected.len(), 10);
        let start = Instant::now();
        for _ in 0..50_000 {
            black_box(compile()?);
        }
        let compile_ns = start.elapsed().as_nanos() / 50_000;
        let start = Instant::now();
        for _ in 0..500 {
            assert_eq!(search()?, expected);
        }
        let search_ns = start.elapsed().as_nanos() / 500;
        eprintln!("{name} compile_ns={compile_ns} search_ns={search_ns}");
    }
    Ok(())
}

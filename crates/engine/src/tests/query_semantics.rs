use crate::error::Result;
use crate::query::compile_es_query;
use crate::schema::{register_analyzers, CompiledSchema};
use serde_json::{json, Value};
use tantivy::collector::TopDocs;
use tantivy::schema::Value as _;
use tantivy::{Index, Score, Searcher, TantivyDocument};

struct Fixture {
    schema: CompiledSchema,
    index: Index,
    searcher: Searcher,
}

impl Fixture {
    fn new(properties: Value, docs: &[Value]) -> Result<Self> {
        let settings = json!({"analysis":{"analyzer":{
            "fold":{"tokenizer":"keyword","filter":["lowercase"]}
        }}});
        let schema = CompiledSchema::from_es_definition(
            Some(&settings),
            Some(&json!({"properties":properties})),
        )?;
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        register_analyzers(&index);
        let mut writer = index.writer_with_num_threads(1, 20_000_000)?;
        for (id, doc) in docs.iter().enumerate() {
            writer.add_document(schema.build_document(&id.to_string(), doc)?)?;
        }
        writer.commit()?;
        writer.wait_merging_threads()?;
        let searcher = index.reader()?.searcher();
        Ok(Self {
            schema,
            index,
            searcher,
        })
    }

    fn hits(&self, raw: &Value) -> Result<Vec<(usize, Score)>> {
        let compiled = compile_es_query(raw, &self.schema, &self.index)?;
        let mut hits = Vec::new();
        for (score, addr) in self
            .searcher
            .search(&compiled.query, &TopDocs::with_limit(32).order_by_score())?
        {
            let doc: TantivyDocument = self.searcher.doc(addr)?;
            let id = doc
                .get_first(self.schema.id_field)
                .unwrap()
                .as_str()
                .unwrap()
                .parse::<usize>()
                .unwrap();
            hits.push((id, score));
        }
        hits.sort_by_key(|h| h.0);
        Ok(hits)
    }

    fn check(&self, query: Value, expected: &[usize]) -> Result<()> {
        let ids: Vec<_> = self.hits(&query)?.into_iter().map(|h| h.0).collect();
        assert_eq!(ids, expected, "{query}");
        Ok(())
    }
}

fn prose() -> Result<Fixture> {
    let docs = [
        "10 new Q",
        "10 alone",
        "Q bond",
        "bond",
        "10-Q bond",
        "other",
    ]
    .map(|text| json!({"body":text,"english":text,"form":"10-Q"}));
    Fixture::new(
        json!({"body":{"type":"text","analyzer":"verbatim"},
        "english":{"type":"text","analyzer":"english"},"form":{"type":"keyword"}}),
        &docs,
    )
}

#[test]
fn percentage_and_integer_thresholds_match_the_same_documents() -> Result<()> {
    let tags: Vec<_> = (0..100).map(|n| format!("tag{n}")).collect();
    let fixture = Fixture::new(
        json!({"tags":{"type":"keyword"}}),
        &[json!({"tags":&tags[..28]}), json!({"tags":&tags[..29]})],
    )?;
    let clauses: Vec<_> = tags
        .iter()
        .map(|tag| json!({"term":{"tags":tag}}))
        .collect();
    for threshold in [json!(29), json!("29%")] {
        fixture.check(
            json!({"bool":{"should":clauses, "minimum_should_match":threshold}}),
            &[1],
        )?;
    }
    Ok(())
}

#[test]
fn exclusions_preserve_analysis_thresholds_and_scores() -> Result<()> {
    let f = prose()?;
    for (options, ids) in [
        (json!({}), vec![0, 1, 2, 3, 4]),
        (
            json!({"default_field":"body","default_operator":"OR"}),
            vec![0, 1, 2, 3, 4],
        ),
        (json!({"fields":["body^2","form"]}), vec![0, 1, 2, 3, 4]),
        (json!({"fields":["form"]}), vec![]),
        (
            json!({"default_field":"body","minimum_should_match":2}),
            vec![0, 2, 4],
        ),
        (
            json!({"fields":["body^3"],"minimum_should_match":"75%"}),
            vec![0, 2, 4],
        ),
        (
            json!({"default_field":"body","default_operator":"AND"}),
            vec![4],
        ),
        (
            json!({"fields":["body","form"],"default_operator":"AND"}),
            vec![4],
        ),
    ] {
        let run = |text: &str| {
            let mut clause = options.clone();
            clause["query"] = json!(text);
            f.hits(&json!({"query_string":clause}))
        };
        let base = run("10-Q bond")?;
        assert_eq!(
            base.iter().map(|h| h.0).collect::<Vec<_>>(),
            ids,
            "{options}"
        );
        for query in [
            "10-Q bond -nonexistent",
            "10-Q bond NOT nonexistent",
            "-nonexistent 10-Q bond",
        ] {
            assert_eq!(run(query)?, base, "{options} {query}");
        }
    }
    Ok(())
}

#[test]
fn unquoted_text_is_boolean_and_explicit_operators_set_clause_boundaries() -> Result<()> {
    let f = prose()?;
    for (query, ids) in [
        ("10-Q", vec![0, 1, 2, 4]),
        (r#""10-Q""#, vec![4]),
        ("+10-Q bond", vec![0, 1, 2, 4]),
        ("bond -10-Q", vec![3]),
        ("10-Q AND bond", vec![2, 4]),
        ("10-Q OR bond", vec![0, 1, 2, 3, 4]),
        ("other 10-Q AND bond", vec![2, 4]),
        ("other AND bond 10-Q", vec![]),
        ("10-Q bond -alone", vec![0, 2, 3, 4]),
        ("body:(10-Q bond -alone)", vec![0, 2, 3, 4]),
        ("10-Q bond +alone", vec![1]),
    ] {
        f.check(
            json!({"query_string":{"query":query,"default_field":"body"}}),
            &ids,
        )?;
    }
    f.check(
        json!({"query_string":{"query":"10-Q","default_field":"body","default_operator":"AND"}}),
        &[0, 4],
    )?;
    for query in ["10-Q", "body:10-Q", "body:(10-Q)"] {
        f.check(
            json!({"query_string":{"query":query,"default_field":"body","minimum_should_match":2}}),
            &[0, 4],
        )?;
    }
    f.check(
        json!({"query_string":{"query":"10-Q OR bond","fields":["body","form"]}}),
        &[0, 1, 2, 3, 4, 5],
    )?;
    f.check(
        json!({"query_string":{"query":"10-Q OR bond","default_field":"body","minimum_should_match":2}}),
        &[2, 4],
    )?;
    let raw = json!({"query_string":{"query":"10-Q bond -alone","fields":["body"]}});
    let hl = compile_es_query(&raw, &f.schema, &f.index)?.highlight;
    assert!(hl.fields["body"].phrases.is_empty());
    assert_eq!(
        hl.fields["body"].terms,
        ["10", "q", "bond"].map(String::from).into()
    );
    Ok(())
}

#[test]
fn partial_quorums_preserve_scores_boosts_and_required_clauses() -> Result<()> {
    let f = prose()?;
    let boolean = json!({"bool":{"minimum_should_match":2,"boost":2,"should":[
        {"match":{"body":"10"}},{"match":{"body":"q"}},{"match":{"body":"bond"}}
    ]}});
    f.check(boolean.clone(), &[0, 2, 4])?;
    let expected = f.hits(&boolean)?;
    for query in [
        json!({"match":{"body":{"query":"10 q bond","minimum_should_match":2,"boost":2}}}),
        json!({"query_string":{"query":"body:(10 OR q OR bond)^2","minimum_should_match":2}}),
        json!({"query_string":{"query":"10 q bond","fields":["body^2"],"minimum_should_match":"75%"}}),
    ] {
        assert_eq!(f.hits(&query)?, expected, "{query}");
    }
    f.check(
        json!({"query_string":{
            "query":"+10 q bond alone -new","default_field":"body","minimum_should_match":2
        }}),
        &[4],
    )?;
    Ok(())
}

#[test]
fn minimum_counts_optional_clauses_at_the_root_after_parsing() -> Result<()> {
    let f = prose()?;
    let either = vec![0, 1, 2, 4];
    for (query, minimum, ids) in [
        ("10-Q", json!(2), vec![0, 4]),
        ("10-Q -absent", json!(2), vec![]),
        ("body:10-Q -absent", json!(2), vec![]),
        ("(10-Q) -absent", json!(2), vec![]),
        ("10 OR Q -absent", json!(2), vec![0, 4]),
        ("10 Q -absent", json!(2), vec![0, 4]),
        ("(10 OR Q) -absent", json!(2), vec![]),
        ("body:(10 OR Q)^2", json!(2), vec![0, 4]),
        ("body:10 OR body:Q -absent", json!(2), vec![0, 4]),
        ("10-Q -absent", json!("100%"), either.clone()),
        ("10 OR Q -absent", json!("100%"), vec![0, 4]),
        ("10-Q -bond", json!(1), vec![0, 1]),
        ("10 OR Q -absent", json!(3), vec![]),
        ("bond", json!(2), vec![2, 3, 4]),
        ("bond -absent", json!(2), vec![]),
        ("+bond 10-Q -absent", json!(1), vec![2, 4]),
        ("+bond 10-Q -absent", json!(2), vec![]),
        ("+bond +10-Q", json!("100%"), vec![2, 4]),
        ("+bond +10-Q", json!(1), vec![]),
        ("+bond", json!(1), vec![]),
        ("10 AND Q", json!(1), vec![]),
        ("-bond", json!(1), vec![]),
    ] {
        f.check(
            json!({"query_string":{
                "query":query,"default_field":"body","minimum_should_match":minimum
            }}),
            &ids,
        )?;
    }
    Ok(())
}

#[test]
fn implicit_multi_field_runs_are_single_disjunctions() -> Result<()> {
    let f = prose()?;
    for (query, minimum, ids) in [
        ("10 Q bond", json!(2), vec![0, 1, 2, 3, 4]),
        ("10 Q bond -absent", json!(2), vec![]),
        ("10 Q bond -absent", json!("100%"), vec![0, 1, 2, 3, 4]),
        ("10 OR Q OR bond", json!(2), vec![0, 2, 4]),
        ("10 OR Q OR bond -absent", json!(2), vec![0, 2, 4]),
        ("10 OR Q OR bond -absent", json!("100%"), vec![4]),
    ] {
        f.check(
            json!({"query_string":{
                "query":query,"fields":["body^2","english","form"],"minimum_should_match":minimum
            }}),
            &ids,
        )?;
    }
    Ok(())
}

#[test]
fn stop_word_removal_can_change_the_root_boolean_query() -> Result<()> {
    let f = prose()?;
    for (query, minimum, ids) in [
        ("the", json!(1), vec![]),
        ("the -bond", json!(0), vec![0, 1, 5]),
        ("the -bond", json!(1), vec![]),
        ("10-Q -the", json!(2), vec![0, 4]),
        ("(10 OR Q)^2 -the", json!(2), vec![0, 4]),
        ("10-Q OR the", json!(2), vec![0, 4]),
        ("the OR 10-Q", json!(2), vec![]),
        ("10 the Q -absent", json!(2), vec![0, 4]),
    ] {
        f.check(
            json!({"query_string":{
                "query":query,"fields":["english^2"],"minimum_should_match":minimum
            }}),
            &ids,
        )?;
    }
    Ok(())
}

#[test]
fn removed_stop_words_do_not_count_as_clauses() -> Result<()> {
    let f = prose()?;
    for (query, ids) in [
        ("10 the bond", vec![4]),
        ("10 the bond -nonexistent", vec![4]),
        ("10 OR the OR bond", vec![4]),
        ("the AND bond", vec![2, 3, 4]),
        ("bond +the", vec![2, 3, 4]),
        ("bond +(the and)^2", vec![2, 3, 4]),
        ("bond OR (the)", vec![2, 3, 4]),
        ("bond +unmapped:the", vec![]),
        ("the", vec![]),
    ] {
        f.check(
            json!({"query_string":{"query":query,"default_field":"english","minimum_should_match":"100%"}}),
            &ids,
        )?;
    }
    Ok(())
}

fn check_presence(f: &Fixture, field: &str, ids: &[usize]) -> Result<()> {
    for query in [
        json!({"query_string":{"query":format!("{field}:*")}}),
        json!({"query_string":{"query":format!("{field}:[* TO *]")}}),
        json!({"query_string":{"fields":[field],"query":"*"}}),
        json!({"exists":{"field":field}}),
        json!({"range":{(field):{}}}),
    ] {
        f.check(query, ids)?;
    }
    Ok(())
}

#[test]
fn legacy_and_modern_bounds_select_and_score_the_same_documents() -> Result<()> {
    let f = Fixture::new(
        json!({
            "fast":{"type":"long"},
            "rank":{"type":"long","doc_values":false},
            "column":{"type":"long","index":false},
            "disabled":{"type":"long","index":false,"doc_values":false},
            "tag":{"type":"keyword"}
        }),
        &[
            json!({"fast":1,"rank":1,"column":1,"disabled":1,"tag":"1"}),
            json!({"fast":2,"rank":2,"column":2,"disabled":2,"tag":"2"}),
            json!({"fast":3,"rank":3,"column":3,"disabled":3,"tag":"3"}),
            json!({}),
        ],
    )?;
    for field in ["fast", "rank", "column", "tag"] {
        let run = |bounds| f.hits(&json!({"range":{(field):bounds}}));
        let modern = run(json!({"gt":"1","lte":2}))?;
        assert_eq!(modern.len(), 1, "{field}");
        assert_eq!(modern[0].0, 1);
        assert_eq!(
            run(json!({"from":"1","to":2,"include_lower":false}))?,
            modern
        );
        assert_eq!(
            run(json!({"gt":1,"to":2,"boost":2.5,"_name":"selected"}))?,
            [(1, 2.5 * modern[0].1)]
        );
        f.check(json!({"range":{(field):{"_name":"present"}}}), &[0, 1, 2])?;
    }
    f.check(json!({"range":{"missing":{"from":1}}}), &[])?;
    f.check(json!({"range":{"disabled":{}}}), &[])?;
    let error = f
        .hits(&json!({"range":{"disabled":{"from":1}}}))
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("field [disabled] is not indexed"));
    Ok(())
}

#[test]
fn keyword_presence_uses_the_values_admitted_to_each_subfield() -> Result<()> {
    let f = Fixture::new(
        json!({"form":{"type":"text","index":false,"fields":{
            "keyword":{"type":"keyword","ignore_above":4,"doc_values":false},
            "full":{"type":"keyword"},
            "column":{"type":"keyword","index":false,"ignore_above":4},
            "disabled":{"type":"keyword","index":false,"doc_values":false}
        }}}),
        &[
            json!({"form":"10-Q"}),
            json!({"form":"10-K"}),
            json!({"form":"10-Q/A"}),
            json!({"form":"10-K/A"}),
            json!({"form":""}),
            json!({"form":[null,"10-Q/A","OK"]}),
            json!({}),
            json!({"form":null}),
            json!({"form":[]}),
            json!({"form":[null,null]}),
            json!({"form":["10-K/A",null]}),
        ],
    )?;
    check_presence(&f, "form.keyword", &[0, 1, 4, 5])?;
    check_presence(&f, "form.column", &[0, 1, 4, 5])?;
    check_presence(&f, "form.full", &[0, 1, 2, 3, 4, 5, 10])?;
    for field in ["form", "form.disabled", "unknown"] {
        check_presence(&f, field, &[])?;
    }
    f.check(json!({"query_string":{"query":"form.column:10-Q"}}), &[])?;
    Ok(())
}

#[test]
fn keyword_presence_reads_legacy_segments_with_only_parent_markers() -> Result<()> {
    let mut f = Fixture::new(
        json!({"form":{"type":"text","index":false,"fields":{
            "keyword":{"type":"keyword","ignore_above":4,"doc_values":false}
        }}}),
        &[],
    )?;
    let field = f.schema.field_handle("form.keyword").unwrap();
    let mut writer = f.index.writer_with_num_threads(1, 20_000_000)?;
    // The old writer marked the parent even for ignored values and [null].
    for (id, accepted) in [Some("10-Q"), None, Some(""), None].into_iter().enumerate() {
        let mut doc = TantivyDocument::new();
        doc.add_text(f.schema.id_field, id.to_string());
        doc.add_text(f.schema.exists_field, "form");
        if let Some(value) = accepted {
            doc.add_text(field, value);
        }
        writer.add_document(doc)?;
    }
    writer.commit()?;
    writer.wait_merging_threads()?;
    f.searcher = f.index.reader()?.searcher();
    check_presence(&f, "form.keyword", &[0, 2])?;
    check_presence(&f, "form", &[])?;
    Ok(())
}

#[test]
fn existence_distinguishes_empty_text_from_absent_values() -> Result<()> {
    let f = Fixture::new(
        json!({"body":{"type":"text","fields":{"alt":{"type":"text","analyzer":"english"}}},
        "rank":{"type":"long","doc_values":false},"fast":{"type":"long","index":false}}),
        &[
            json!({"body":"","rank":0,"fast":0}),
            json!({"body":[null,"the"],"rank":[null,1],"fast":[null,1]}),
            json!({"body":[null],"rank":[null],"fast":[null]}),
            json!({"body":[]}),
            json!({"body":null}),
            json!({}),
        ],
    )?;
    for field in ["body", "body.alt", "rank", "fast"] {
        check_presence(&f, field, &[0, 1])?;
    }
    Ok(())
}

#[test]
fn patterns_follow_mapped_case_and_treat_punctuation_literally() -> Result<()> {
    let docs = [
        "Acme",
        "ACME Labs",
        "Acme.+[A]",
        "AcmeXZ",
        "Acme*Test",
        "AcmeZTest",
    ]
    .map(|s| json!({"raw":s,"tag":s,"lower":s,"fold":s,"body":s}));
    let f = Fixture::new(
        json!({"raw":{"type":"text","analyzer":"keyword"},"tag":{"type":"keyword"},
        "lower":{"type":"keyword","normalizer":"lowercase"},"fold":{"type":"text","analyzer":"fold"},
        "body":{"type":"text"}}),
        &docs,
    )?;
    for field in ["raw", "tag", "lower", "fold", "body"] {
        let exact = matches!(field, "raw" | "tag");
        let expected = if exact {
            vec![0, 2, 3, 4, 5]
        } else {
            vec![0, 1, 2, 3, 4, 5]
        };
        for query in [
            json!({"query_string":{"default_field":field,"query":"Acme*"}}),
            json!({"query_string":{"default_field":field,"query":"Ac?e*"}}),
            json!({"prefix":{(field):"Acme"}}),
            json!({"wildcard":{(field):"Ac?e*"}}),
        ] {
            f.check(query, &expected)?;
        }
        for query in [
            json!({"prefix":{(field):{"value":"ACME","case_insensitive":true}}}),
            json!({"wildcard":{(field):{"value":"Ac?E*","case_insensitive":true}}}),
        ] {
            f.check(query, &[0, 1, 2, 3, 4, 5])?;
        }
    }
    for query in [
        json!({"query_string":{"default_field":"raw","query":r"Acme.\+\[A\]*"}}),
        json!({"prefix":{"raw":"Acme.+[A]"}}),
        json!({"wildcard":{"raw":"Acme.+[?]"}}),
    ] {
        f.check(query, &[2])?;
    }
    for query in [
        json!({"query_string":{"default_field":"raw","query":r"Acme\*T*"}}),
        json!({"prefix":{"raw":"Acme*T"}}),
        json!({"wildcard":{"raw":r"Acme\*T*"}}),
    ] {
        f.check(query, &[4])?;
    }
    Ok(())
}

use super::full_text::compile_match_field;
use super::options::MatchInput;
use super::phrase_prefix::ScoredPhrasePrefixQuery;
use super::seek_union::SeekableTermUnionQuery;
use super::*;
use serde_json::json;
use tantivy::collector::Count;
use tantivy::query::{BooleanQuery, EmptyQuery, TermQuery};

#[test]
fn required_clauses_keep_priority_and_nested_conjunction_context() -> Result<()> {
    let mappings = json!({"properties":{"body":{"type":"text"},"rank":{"type":"long"}}});
    let schema = CompiledSchema::from_es_definition(None, Some(&mappings))?;
    let index = Index::create_in_ram(schema.tantivy_schema.clone());
    crate::schema::register_analyzers(&index);
    let raw = json!({"bool":{"must":[
        {"range":{"rank":{"gte":1}}},
        {"nested":{"query":{"match":{"body":"net income"}}}},
        {"match_phrase_prefix":{"body":"net inc"}},
        {"nested":{"query":{"nested":{"query":{"term":{"rank":1}}}}}},
        {"match":{"body":{"query":"net income","operator":"AnD"}}},
        {"term":{"rank":2}}
    ]}});
    let compiled = compile_es_query(&raw, &schema, &index)?;
    let group = compiled.query.downcast_ref::<BooleanQuery>().unwrap();
    let clauses = group.clauses();
    assert_eq!(clauses.len(), 6);
    assert!(clauses[0].1.is::<TermQuery>());
    assert!(clauses[1].1.is::<BooleanQuery>());
    assert!(clauses[2].1.is::<SeekableTermUnionQuery>());
    assert!(clauses[3].1.is::<ScoredPhrasePrefixQuery>());
    // The nested term stays in place among normal-priority clauses.
    assert!(clauses[4].1.is::<TermQuery>());
    assert!(clauses[5].1.is::<tantivy::query::RangeQuery>());
    Ok(())
}

#[test]
fn match_selects_a_seekable_union_only_for_eligible_clauses() -> Result<()> {
    let mappings = json!({"properties": {"body": {"type": "text"}}});
    let schema = CompiledSchema::from_es_definition(None, Some(&mappings))?;
    let index = Index::create_in_ram(schema.tantivy_schema.clone());
    crate::schema::register_analyzers(&index);
    let compile = |raw: Value, clause| {
        compile_match_field(
            "body",
            MatchInput::try_from(&raw)?,
            0,
            &schema,
            &index,
            clause,
            &mut HighlightSpec::default(),
        )
    };

    let standalone = ClauseMode::Scoring.standalone();
    let required = ClauseContext {
        in_conjunction: true,
        ..standalone
    };
    assert!(compile(json!("net income"), standalone)?.is::<BooleanQuery>());
    for raw in [
        json!("net income"),
        json!("tax ".repeat(32)),
        json!({"query": "US EU", "fuzziness": "AUTO"}),
        json!({"query": "net income", "minimum_should_match": "50%"}),
    ] {
        assert!(compile(raw, required)?.is::<SeekableTermUnionQuery>());
    }
    for raw in [
        json!("tax ".repeat(33)),
        json!({"query": "US risk", "fuzziness": "AUTO"}),
        json!({"query": "net income", "fuzziness": 1}),
        json!({"query": "net income", "minimum_should_match": 2}),
        json!({"query": "net income", "operator": "and", "minimum_should_match": -1}),
    ] {
        assert!(compile(raw, required)?.is::<BooleanQuery>());
    }
    let single = json!({"query": "risk", "minimum_should_match": -1});
    assert!(compile(single, required)?.is::<TermQuery>());
    let impossible = json!({"query": "net income", "minimum_should_match": 3});
    assert!(compile(impossible, required)?.is::<EmptyQuery>());
    let invalid = json!({"query": "net income", "minimum_should_match": -1});
    assert!(compile(invalid, required).is_err());
    Ok(())
}

#[test]
fn analyzed_highlights_preserve_term_phrase_and_prefix_rules() -> Result<()> {
    let mappings = json!({"properties": {"body": {"type": "text"}}});
    let schema = CompiledSchema::from_es_definition(None, Some(&mappings))?;
    let index = Index::create_in_ram(schema.tantivy_schema.clone());
    crate::schema::register_analyzers(&index);
    let highlights = |query: Value| -> Result<HighlightSpec> {
        Ok(compile_es_query(&query, &schema, &index)?.highlight)
    };
    let hl = highlights(json!({"bool": {"must": [
        {"match": {"body": "Revenue"}},
        {"match_phrase": {"body": "Profit"}},
        {"match_phrase_prefix": {"body": "Oper"}},
        {"intervals": {"body": {"match": {"query": "Net Income"}}}},
        {"query_string": {"query": "Cash~1 AND \"Bonds\" NOT \"Tax Rate\" NOT Fee"}}
    ]}}))?;
    assert_eq!(
        hl.fields["body"].terms,
        ["revenue", "profit", "net", "income", "cash", "bonds"]
            .map(String::from)
            .into()
    );
    assert_eq!(hl.fields["body"].prefixes, ["oper"]);
    assert!(hl.fields["body"].phrases.is_empty());

    let clauses = json!([
        {"match": {"body": "Net net income"}},
        {"intervals": {"body": {"all_of": {"intervals": [
            {"match": {"query": "Gross Income"}},
            {"prefix": {"prefix": "Oper"}},
            {"match": {"query": "Gross Margin"}}
        ]}}}}
    ]);
    let hl = highlights(json!({"bool": {"must": clauses}}))?;
    assert_eq!(
        hl.fields["body"].terms,
        ["net", "income", "gross", "margin"]
            .map(String::from)
            .into()
    );
    assert_eq!(hl.fields["body"].prefixes, ["oper"]);
    let filtered = highlights(json!({"bool": {"filter": clauses}}))?;
    assert!(filtered.fields.is_empty());

    for (query, slop, prefix) in [
        (
            json!({"match_phrase": {"body": {"query": "Net Income", "slop": 2}}}),
            2,
            false,
        ),
        (
            json!({"match_phrase_prefix": {"body": "Net Income"}}),
            0,
            true,
        ),
        (
            json!({"intervals": {"body": {"match": {
                "query": "Net Income", "ordered": true, "max_gaps": 0
            }}}}),
            0,
            false,
        ),
        (
            json!({"query_string": {"query": "\"Net Income\"~3"}}),
            3,
            false,
        ),
        (
            json!({"query_string": {"query": "\"Net-Income\""}}),
            0,
            false,
        ),
    ] {
        let hl = highlights(query.clone())?;
        assert!(hl.fields["body"].terms.is_empty());
        let phrases = &hl.fields["body"].phrases;
        assert_eq!(phrases.len(), 1);
        assert_eq!(phrases[0].terms, [(0, "net".into()), (1, "income".into())]);
        assert_eq!(phrases[0].slop, slop);
        assert_eq!(phrases[0].last_is_prefix, prefix);

        let filtered = highlights(json!({"bool": {"filter": query}}))?;
        assert!(filtered.fields.is_empty());
    }
    Ok(())
}

#[test]
fn phrase_queries_preserve_gaps_left_by_stop_words() -> Result<()> {
    let mappings = json!({"properties": {"body": {"type": "text", "analyzer": "english"}}});
    let schema = CompiledSchema::from_es_definition(None, Some(&mappings))?;
    let index = Index::create_in_ram(schema.tantivy_schema.clone());
    crate::schema::register_analyzers(&index);
    let mut writer = index.writer_with_num_threads(1, 15_000_000)?;
    writer.add_document(schema.build_document("1", &json!({"body": "risk and return"}))?)?;
    writer.commit()?;
    let searcher = index.reader()?.searcher();
    for query in [
        json!({"match_phrase": {"body": "risk and return"}}),
        json!({"query_string": {"query": "\"risk and return\""}}),
        json!({"intervals": {"body": {"match": {
            "query": "risk and return", "ordered": true, "max_gaps": 0
        }}}}),
    ] {
        let compiled = compile_es_query(&query, &schema, &index)?;
        assert_eq!(searcher.search(&*compiled.query, &Count)?, 1, "{query}");
    }
    let adjacent = json!({"match_phrase": {"body": "risk return"}});
    let compiled = compile_es_query(&adjacent, &schema, &index)?;
    assert_eq!(searcher.search(&*compiled.query, &Count)?, 0);
    Ok(())
}

#[test]
fn fuzziness_applies_per_analyzed_token() -> Result<()> {
    let mappings = json!({"properties": {
        "title": {"type": "text"}, "tag": {"type": "keyword"}
    }});
    let schema = CompiledSchema::from_es_definition(None, Some(&mappings))?;
    let index = Index::create_in_ram(schema.tantivy_schema.clone());
    crate::schema::register_analyzers(&index);
    let mut writer = index.writer_with_num_threads(1, 15_000_000)?;
    let doc = json!({"title": "ab rust planet éa Maersk", "tag": "rust"});
    writer.add_document(schema.build_document("1", &doc)?)?;
    writer.commit()?;
    let searcher = index.reader()?.searcher();
    let count = |query: Value| -> Result<usize> {
        let compiled = compile_es_query(&query, &schema, &index)?;
        Ok(searcher.search(&*compiled.query, &Count)?)
    };
    let auto = |text: &str| {
        count(json!({"match": {"title": {
            "query": text, "operator": "and", "fuzziness": " AuTo "
        }}}))
    };

    assert_eq!(auto("ab ruts planxx")?, 1);
    assert_eq!(auto("ac ruts planxx")?, 0);
    assert_eq!(auto("éa")?, 1);
    assert_eq!(auto("éé")?, 0);
    assert_eq!(auto("Mærsk")?, 0);
    let fixed = json!({"match": {"title": {"query": "Mærsk", "fuzziness": 2}}});
    assert_eq!(count(fixed)?, 1);
    assert_eq!(count(json!({"match": {"title": "ruts"}}))?, 0);
    let multi = json!({"multi_match": {
        "query": "ruts", "fields": ["title", "tag"], "fuzziness": "1"
    }});
    assert_eq!(count(multi)?, 1);

    // Validate fuzziness only when the field actually produces text tokens.
    let invalid = |field: &str, text: &str| {
        count(json!({"match": {(field): {"query": text, "fuzziness": null}}}))
    };
    assert!(matches!(
        invalid("title", "rust"),
        Err(AppError::Invalid(_))
    ));
    assert_eq!(invalid("title", "")?, 0);
    assert_eq!(invalid("tag", "rust")?, 1);
    assert_eq!(invalid("missing", "rust")?, 0);
    Ok(())
}

//! Tests use only the public engine API. Each case gets its own temporary index.
use serde_json::{json, Value};
use tantivy_server::{
    config::{DataConfig, WriterConfig},
    engine::{
        CreateIndexRequest, Engine, HighlightFieldConfig, HighlightRequest, IndexSelection, Query,
        RefreshPolicy, SearchRequest, SourceFilter,
    },
    error::Result,
};

async fn snippets(field: &str, request: SearchRequest) -> Result<Vec<String>> {
    let dir = tempfile::tempdir()?;
    let data = DataConfig {
        dir: dir.path().to_owned(),
        ..Default::default()
    };
    let engine = Engine::open(
        data,
        WriterConfig {
            heap_mb: 24,
            num_threads: 1,
            ..Default::default()
        },
    )?;
    engine
        .create_index(
            "examples",
            CreateIndexRequest {
                mappings: Some(json!({"properties": {
                    "greek": {"type": "text"},
                    "words": {"type": "text", "analyzer": "english"},
                    "plain": {"type": "text", "fields": {"raw": {"type":"keyword"}}},
                    "titles": {"type":"text", "fields":{"raw":{"type":"keyword"}}},
                    "tag": {"type":"keyword"},
                    "other":{"properties":{"label":{"type":"text"}}},
                    "escaped":{"type":"text"},
                    "company": {"properties": {"name": {"type": "text"}}}
                }})),
                ..Default::default()
            },
        )
        .await?;
    let index = engine.get_index("examples").await?;
    index
        .put_document(
            "1",
            json!({
                "greek": "ΟΣ",
                "words": "running fast red and blue",
                "plain": "alpha",
                "titles": ["Café \"news\"", "Café \"news\""],
                "tag": ["Blue Sky", "RED SKY"],
                "escaped": "<alpha>",
                "other.label": "Ready",
                "company": [{"name": "Star", "private": "hidden"}]
            }),
            RefreshPolicy::WaitFor,
        )
        .await?;
    let selection = IndexSelection::One("examples");
    let response = engine.search(selection, request.clone()).await?;
    assert_eq!(response.hits.len(), 1, "query should return the fixture");
    for filter in [
        SourceFilter::None,
        SourceFilter::Filter {
            includes: vec!["company.*".into(), "plain".into()],
            excludes: vec!["company.private".into()],
        },
    ] {
        let page = engine
            .search(selection, request.clone().with_source_filter(filter))
            .await?;
        assert_eq!(page.hits[0].highlight, response.hits[0].highlight);
    }
    engine.shutdown().await?;
    Ok(response.hits[0]
        .highlight
        .as_ref()
        .and_then(|fields| fields.get(field))
        .cloned()
        .unwrap_or_default())
}

async fn assert_highlight(field: &str, query: Value, expected: &str) -> Result<()> {
    let request = SearchRequest::from_body(json!({
        "query": query, "highlight": {"fields": {(field): {}}}
    }))?;
    let fragments = snippets(field, request).await?;
    assert_eq!(fragments, [expected]);
    Ok(())
}

#[tokio::test]
async fn standard_analyzer_final_sigma() -> Result<()> {
    assert_highlight("greek", json!({"match":{"greek":"ΟΣ"}}), "<em>ΟΣ</em>").await
}

#[tokio::test]
async fn english_stem_renders_the_original_word() -> Result<()> {
    assert_highlight(
        "words",
        json!({"match":{"words":"running"}}),
        "<em>running</em> fast red and blue",
    )
    .await
}

#[tokio::test]
async fn english_phrase_with_stop_word() -> Result<()> {
    assert_highlight(
        "words",
        json!({"match_phrase":{"words":"red and blue"}}),
        "running fast <em>red</em> and <em>blue</em>",
    )
    .await
}

#[tokio::test]
async fn array_of_objects() -> Result<()> {
    assert_highlight(
        "company.name",
        json!({"match":{"company.name":"Star"}}),
        "<em>Star</em>",
    )
    .await
}

#[tokio::test]
async fn literal_dotted_key() -> Result<()> {
    assert_highlight(
        "other.label",
        json!({"match":{"other.label":"ready"}}),
        "<em>Ready</em>",
    )
    .await
}

#[tokio::test]
async fn subfield_uses_parent_source() -> Result<()> {
    assert_highlight(
        "plain.raw",
        json!({"term":{"plain.raw":"alpha"}}),
        "<em>alpha</em>",
    )
    .await
}

#[tokio::test]
async fn keyword_values_are_separate_and_preserve_case() -> Result<()> {
    assert_highlight(
        "tag",
        json!({"match":{"tag":"Blue Sky"}}),
        "<em>Blue Sky</em>",
    )
    .await?;
    assert_highlight(
        "tag",
        json!({"prefix":{"tag":{"value":"Red", "case_insensitive":true}}}),
        "<em>RED SKY</em>",
    )
    .await
}

#[tokio::test]
async fn field_encoder_escapes_source_only() -> Result<()> {
    let request = SearchRequest::from_body(json!({
        "query":{"match":{"escaped":"alpha"}},
        "_source":false,
        "highlight":{"fields":{"escaped":{"encoder":"html"}}}
    }))?;
    assert_eq!(
        snippets("escaped", request).await?,
        ["&lt;<em>alpha</em>&gt;"]
    );
    Ok(())
}

#[tokio::test]
async fn typed_and_json_fragment_limits_agree() -> Result<()> {
    let request = SearchRequest::from_body(json!({
        "query": {"match":{"plain":"alpha"}},
        "highlight": {"fields": {"plain": {"number_of_fragments":0}}}
    }))?;
    let typed = SearchRequest::new(Query::matches("plain", "alpha")).with_highlight(
        HighlightRequest::default().with_field(
            "plain",
            HighlightFieldConfig {
                number_of_fragments: 0,
                ..Default::default()
            },
        ),
    );
    let json_fragments = snippets("plain", request).await?;
    assert_eq!(json_fragments.len(), 1);
    assert_eq!(snippets("plain", typed).await?, json_fragments);
    Ok(())
}

#[tokio::test]
async fn text_and_keyword_subfields_keep_independent_limits_on_escaped_array_values() -> Result<()>
{
    let request = SearchRequest::from_body(json!({
        "query":{"bool":{"must":[
            {"match":{"titles":"café"}},
            {"term":{"titles.raw":"Café \"news\""}}
        ]}},
        "highlight":{"fields":{
            "titles":{"max_analyzed_offset":5},
            "titles.raw":{"number_of_fragments":1}
        }}
    }))?;
    assert_eq!(
        snippets("titles", request.clone()).await?,
        ["<em>Café</em>"]
    );
    assert_eq!(
        snippets("titles.raw", request).await?,
        ["<em>Café \"news\"</em>"]
    );
    Ok(())
}

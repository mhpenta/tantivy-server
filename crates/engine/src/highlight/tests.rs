use super::boundary::snap_boundaries;
use super::*;
use serde_json::json;

#[test]
fn literal_matches_take_precedence_over_prefixes_at_any_term_count() {
    let mut field = FieldMatchers::default();
    field.prefixes.push("rev".into());
    assert_eq!(field.term_matcher()("revenue"), Some("rev"));
    for term in ["revenue", "income"] {
        field.terms.insert(term.into());
        let lookup = field.term_matcher();
        assert_eq!(lookup("revenue"), Some("revenue"));
        assert_eq!(lookup("review"), Some("rev"));
        assert_eq!(lookup("unrelated"), None);
    }
}

#[test]
fn arrays_obey_the_byte_budget_without_splitting_or_copying_a_borrowed_value() {
    let source = json!({"a":[{"b":"café"}, {"b":"hello"}],"a.b":"world"});
    let text = |limit| FieldText::extract(&source, "a.b", limit).map(|value| value.text);
    assert!(matches!(text(4), Some(Cow::Borrowed("caf"))));
    assert!(matches!(text(5), Some(Cow::Borrowed("café"))));
    assert_eq!(text(8).as_deref(), Some("café he"));
    assert_eq!(text(30).as_deref(), Some("café hello world"));
}

#[test]
fn phrase_positions_include_the_gap_between_array_values() {
    let request = HighlightRequest {
        fields: [("body".into(), HighlightFieldConfig::default())]
            .into_iter()
            .collect(),
    };
    let source = json!({"body":["green", "blue"]});
    let mut spec = HighlightSpec::default();
    spec.add_phrase("body", vec!["green".into(), "blue".into()], 0, false);
    assert!(request.highlight_source(&source, &spec).is_none());
    spec.add_phrase("body", vec!["green".into(), "blue".into()], 1, false);
    assert_eq!(
        request.highlight_source(&source, &spec).unwrap()["body"],
        ["<em>green</em> <em>blue</em>"]
    );
}

#[test]
fn typed_field_defaults_match_the_json_highlighter() -> Result<()> {
    let req = HighlightRequest::from_es_value(&json!({
        "fields": {"title": {}, "body": {"fragment_size": 80}}
    }))?;
    assert_eq!(req.fields["title"], HighlightFieldConfig::default());
    assert_eq!(
        req.fields["body"],
        HighlightFieldConfig {
            fragment_size: 80,
            ..Default::default()
        }
    );

    let custom = HighlightRequest::from_es_value(&json!({
        "type": "unified", "fragment_size": 120, "style": "plain", "encoder": "html",
        "fields": {"body": {"fragment_size": 80, "pre_tags": ["["]}}
    }))?;
    let field = &custom.fields["body"];
    assert_eq!(field.pre_tag, "[");
    assert_eq!(field.post_tag, "");
    assert!(field.html_escape);
    assert_eq!(field.boundary_scanner, BoundaryScanner::Sentence);
    assert_eq!(field.boundary_max_scan, 120);
    assert_eq!(field.fragment_size, 80);
    Ok(())
}

#[test]
fn boundary_scanners_ignore_case_and_default_to_words() -> Result<()> {
    let req = HighlightRequest::from_es_value(&json!({
        "fields": {"title": {}, "body": {"boundary_scanner": "ChArS"}}
    }))?;
    assert_eq!(req.fields["title"].boundary_scanner, BoundaryScanner::Word);
    assert_eq!(req.fields["body"].boundary_scanner, BoundaryScanner::Chars);
    assert!(" word ".parse::<BoundaryScanner>().is_err());
    assert!("none".parse::<BoundaryScanner>().is_err());
    Ok(())
}

#[test]
fn large_boundary_scans_stop_at_the_text_edges() {
    let text = "café reports. More";
    for (scanner, end) in [
        (BoundaryScanner::Word, "café"),
        (BoundaryScanner::Sentence, "café reports."),
        (BoundaryScanner::Chars, "café reports"),
    ] {
        let cfg = HighlightFieldConfig {
            boundary_scanner: scanner,
            boundary_chars: ".".into(),
            boundary_max_scan: usize::MAX,
            ..Default::default()
        };
        assert_eq!(snap_boundaries(text, 0, 3, &cfg), (0, end.len()));
    }
}

#[test]
fn omitted_limit_returns_up_to_five_fragments() {
    let mut spec = HighlightSpec::default();
    spec.add_term("body", "revenue".into());
    let req = HighlightRequest::from_es_value(&json!({
        "fields": {"body": {"fragment_size": 40}}
    }))
    .unwrap();
    let text = format!("revenue {}", "neutral ".repeat(10)).repeat(7);
    let result = req.highlight_source(&json!({"body": text}), &spec).unwrap();
    assert_eq!(result["body"].len(), 5);
}

#[test]
fn two_expansions_of_one_prefix_leave_room_for_another_term() {
    let mut spec = HighlightSpec::default();
    spec.add_prefix("body", "restructur".into());
    spec.add_term("body", "revenue".into());
    let gap = "neutral ".repeat(10);
    let text = format!("Restructured twice. {gap} Restructuring costs. {gap} Revenue grew.");
    let req = HighlightRequest::from_es_value(&json!({
        "fields":{"body":{"fragment_size":48,"number_of_fragments":2}}
    }))
    .unwrap();
    let result = req.highlight_source(&json!({"body":text}), &spec).unwrap();
    assert!(result["body"][0].contains("<em>Restructured</em>"));
    assert!(result["body"][1].contains("<em>Revenue</em>"));
}

#[test]
fn overlapping_windows_score_all_visible_hits_and_prefer_fresh_occurrences() {
    let mut spec = HighlightSpec::default();
    spec.add_term("body", "red".into());
    // The first window covers hits at 0 and 30. The second covers 30, 44
    // and 56, so it wins even though only two of those hits are new.
    let text = format!(
        "red {}red {}red {}red {}last red",
        "x ".repeat(13),
        "x ".repeat(5),
        "x ".repeat(4),
        "x ".repeat(30)
    );
    let highlight = |limit| {
        let req = HighlightRequest::from_es_value(&json!({
            "fields":{"body":{"fragment_size":40,"number_of_fragments":limit}}
        }))
        .unwrap();
        req.highlight_source(&json!({"body":text}), &spec)
            .unwrap()
            .remove("body")
            .unwrap()
    };
    let best = highlight(1);
    assert_eq!(best[0].matches("<em>red</em>").count(), 3);
    let two = highlight(2);
    assert_eq!(two[0], best[0]);
    assert!(two[1].contains("last <em>red</em>"));
    assert_eq!(highlight(3).len(), 3);
}

#[test]
fn field_options_inherit_defaults_and_override_tags_and_limits() {
    let req = HighlightRequest::from_es_value(&serde_json::json!({
        "type": "unified",
        "pre_tags": ["<u>"], "post_tags": "</u>",
        "fragment_size": 80, "number_of_fragments": 7,
        "fields": {
            "title": {"pre_tags": "<b>", "number_of_fragments": 0},
            "body": {"fragment_size": 9999, "boundary_scanner": "word"}
        }
    }))
    .unwrap();
    let title = &req.fields["title"];
    assert_eq!(title.pre_tag, "<b>");
    assert_eq!(title.post_tag, "</u>");
    assert_eq!(title.number_of_fragments, 1);
    assert_eq!(title.fragment_size, 80);
    assert_eq!(title.boundary_scanner, BoundaryScanner::Sentence);
    let body = &req.fields["body"];
    assert_eq!(body.pre_tag, "<u>");
    assert_eq!(body.number_of_fragments, 7);
    assert_eq!(body.fragment_size, 4000);
    assert_eq!(body.boundary_scanner, BoundaryScanner::Word);
}

#[test]
fn fragment_coverage_then_phrase_then_repetition() {
    let mut spec = HighlightSpec::default();
    for word in ["gross", "margin"] {
        spec.add_term("body", word.into());
    }
    spec.add_phrase("body", vec!["gross".into(), "margin".into()], 0, false);
    let weights = TermWeights::from([("gross".into(), 0.25), ("margin".into(), 0.25)]);
    spec.fields["body"]
        .prepared
        .set(PreparedField {
            weights,
            ..Default::default()
        })
        .unwrap();
    let req = HighlightRequest::from_es_value(&json!({
        "fields":{"body":{"fragment_size":60,"number_of_fragments":1}}
    }))
    .unwrap();
    let best = |a: &str, b: &str| {
        let text = format!("{a} {} {b}", "neutral ".repeat(16));
        req.highlight_source(&json!({"body":text}), &spec).unwrap()["body"][0].clone()
    };
    assert!(best("gross gross gross", "margin and gross").contains("<em>margin</em>"));
    assert!(
        best("margin and gross gross", "gross margin").contains("<em>gross</em> <em>margin</em>")
    );
    assert!(best("margin", "gross gross").contains("<em>gross</em>"));
    assert!(best("margin", "gross").contains("<em>margin</em>"));
}

#[test]
fn phrase_highlight_does_not_leak_stray_single_words() {
    let mut spec = HighlightSpec::default();
    spec.add_phrase(
        "text_content",
        vec!["gross".into(), "margin".into()],
        0,
        false,
    );

    let req = HighlightRequest::from_es_value(&json!({
        "fields": {
            "text_content": {
                "fragment_size": 300,
                "number_of_fragments": 3,
                "pre_tags": ["<mark>"],
                "post_tags": ["</mark>"]
            }
        }
    }))
    .unwrap();

    let src = json!({
        "text_content": "Our gross revenue grew rapidly, while operating margin improved alongside gross margin expansion."
    });
    let hl = req.highlight_source(&src, &spec).unwrap();
    let frag = &hl["text_content"][0];
    assert!(
        frag.contains("<mark>gross</mark> <mark>margin</mark>"),
        "frag={frag}"
    );
    assert!(
        !frag.contains("Our <mark>gross</mark> revenue"),
        "stray gross highlighted: {frag}"
    );
    assert!(
        !frag.contains("operating <mark>margin</mark>"),
        "stray margin highlighted: {frag}"
    );
}

#[test]
fn generated_unicode_passages_preserve_text_and_escape_only_source() {
    let mut spec = HighlightSpec::default();
    spec.add_term("body", "needle".into());
    let tokens = [
        "é",
        "e\u{301}",
        "東京",
        "👩‍💻",
        "عربي",
        "💡",
        "<",
        ">",
        "&",
        "\"",
        "'",
        "\n",
        "!",
        "ß",
        "—",
        "x",
    ];
    let scanners = [
        BoundaryScanner::None,
        BoundaryScanner::Word,
        BoundaryScanner::Sentence,
        BoundaryScanner::Chars,
    ];
    for seed in 0..512 {
        let mut rng = fastrand::Rng::with_seed(seed);
        let mut words = Vec::new();
        for _ in 0..rng.usize(1..=50) {
            words.push(if rng.u8(0..5) == 0 {
                "needle"
            } else {
                *rng.choice(&tokens).unwrap()
            });
        }
        words.insert(rng.usize(0..=words.len()), "needle");
        let text = words.join(" ");
        let source = json!({"body": text});
        let escaped = text
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
            .replace('"', "&quot;")
            .replace('\'', "&#x27;");
        let cfg = HighlightFieldConfig {
            html_escape: true,
            fragment_size: 4000,
            boundary_scanner: *rng.choice(&scanners).unwrap(),
            boundary_chars: " é。!💡".into(),
            boundary_max_scan: rng.usize(0..=100),
            ..Default::default()
        };
        let full = HighlightRequest::default().with_field("body", cfg.clone());
        let result = full.highlight_source(&source, &spec).unwrap();
        assert_eq!(
            result["body"],
            [escaped.trim().replace("needle", "<em>needle</em>")],
            "seed {seed}"
        );

        let limit = rng.usize(1..=5);
        let short = HighlightRequest::default().with_field(
            "body",
            HighlightFieldConfig {
                fragment_size: rng.usize(1..=90),
                number_of_fragments: limit,
                ..cfg
            },
        );
        let snippets = short.highlight_source(&source, &spec).unwrap();
        assert!((1..=limit).contains(&snippets["body"].len()), "seed {seed}");
        for snippet in &snippets["body"] {
            assert!(snippet.contains("<em>"), "seed {seed}, {snippet}");
            assert_eq!(
                snippet.matches("<em>").count(),
                snippet.matches("</em>").count(),
                "seed {seed}"
            );
            let plain = snippet.replace("<em>", "").replace("</em>", "");
            assert!(escaped.contains(&plain), "seed {seed}, {snippet}");
        }
    }
}

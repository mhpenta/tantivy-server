//! Resolve analyzer names and register the corresponding tokenizers.

use std::collections::{BTreeMap, HashSet};
use std::sync::LazyLock;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tantivy::tokenizer::{
    Language, LowerCaser, RawTokenizer, Stemmer, StopWordFilter, TextAnalyzer,
};
use tantivy::Index;

use crate::error::{AppError, Result};
use crate::tokenizer::{Uax29StandardTokenizer, Uax29Tokenizer};

/// The concrete tokenizer stored in the schema after resolving mapping aliases.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Analyzer {
    #[default]
    Standard,
    Verbatim,
    English,
    Raw,
    KeywordLowercase,
}

impl Analyzer {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Verbatim => "verbatim",
            Self::English => "english",
            Self::Raw => "raw",
            Self::KeywordLowercase => "keyword_lowercase",
        }
    }
}

fn analysis_section(settings: Option<&Value>) -> Option<&Value> {
    let s = settings?;
    s.get("analysis")
        .or_else(|| s.get("index").and_then(|idx| idx.get("analysis")))
}

pub(crate) fn extract_lowercase_normalizers(settings: Option<&Value>) -> HashSet<String> {
    let mut names = HashSet::new();
    names.insert("lowercase".to_string());

    let Some(normalizers) = analysis_section(settings)
        .and_then(|a| a.get("normalizer"))
        .and_then(|n| n.as_object())
    else {
        return names;
    };

    for (name, def) in normalizers {
        if def
            .get("filter")
            .and_then(|f| f.as_array())
            .is_some_and(|filters| {
                filters
                    .iter()
                    .filter_map(Value::as_str)
                    .any(|f| f.eq_ignore_ascii_case("lowercase"))
            })
        {
            names.insert(name.clone());
        }
    }
    names
}

pub(crate) fn extract_custom_analyzers(settings: Option<&Value>) -> BTreeMap<String, Analyzer> {
    let mut map = BTreeMap::new();
    let Some(analyzers) = analysis_section(settings)
        .and_then(|a| a.get("analyzer"))
        .and_then(|a| a.as_object())
    else {
        return map;
    };

    for (name, def) in analyzers {
        let filters: Vec<String> = def
            .get("filter")
            .and_then(|f| f.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(|s| s.to_ascii_lowercase()))
                    .collect()
            })
            .unwrap_or_default();
        let tokenizer = def
            .get("tokenizer")
            .and_then(|v| v.as_str())
            .unwrap_or("standard")
            .to_ascii_lowercase();

        let target = if tokenizer == "keyword" {
            if filters.iter().any(|f| f == "lowercase") {
                Analyzer::KeywordLowercase
            } else {
                Analyzer::Raw
            }
        } else if filters.iter().any(|f| {
            f.contains("stem")
                || f.contains("snowball")
                || f.contains("porter")
                || f.contains("stop")
        }) {
            Analyzer::English
        } else {
            Analyzer::Standard
        };
        map.insert(name.to_ascii_lowercase(), target);
    }
    map
}

pub(crate) fn resolve_analyzer_name(
    name: &str,
    custom_analyzers: &BTreeMap<String, Analyzer>,
) -> Result<Analyzer> {
    let lower = name.trim().to_ascii_lowercase();
    if let Some(mapped) = custom_analyzers.get(&lower) {
        return Ok(*mapped);
    }
    normalize_analyzer_name(&lower)
}

pub(crate) fn normalize_analyzer_name(name: &str) -> Result<Analyzer> {
    match name.trim().to_ascii_lowercase().as_str() {
        "" | "standard" | "default" => Ok(Analyzer::Standard),
        "verbatim" | "simple" => Ok(Analyzer::Verbatim),
        "en" | "english" => Ok(Analyzer::English),
        "keyword" | "raw" => Ok(Analyzer::Raw),
        other => Err(AppError::Invalid(format!("unsupported analyzer '{other}'"))),
    }
}

/// Register all supported built-in analyzers on a Tantivy `Index`.
pub(crate) fn register_analyzers(index: &Index) {
    for kind in [
        Analyzer::Verbatim,
        Analyzer::Standard,
        Analyzer::English,
        Analyzer::KeywordLowercase,
    ] {
        index.tokenizers().register(kind.as_str(), kind.build());
    }
}

impl Analyzer {
    pub(crate) fn build(self) -> TextAnalyzer {
        // The filter shares its word set across analyzers and highlighted hits.
        #[expect(
            clippy::expect_used,
            reason = "Tantivy ships a built-in list for English"
        )]
        static ENGLISH_STOP_WORDS: LazyLock<StopWordFilter> =
            LazyLock::new(|| StopWordFilter::new(Language::English).expect("english stop words"));
        match self {
            Self::Standard | Self::Verbatim => {
                TextAnalyzer::builder(Uax29StandardTokenizer).build()
            }
            Self::English => TextAnalyzer::builder(Uax29StandardTokenizer)
                .filter(ENGLISH_STOP_WORDS.clone())
                .filter(Stemmer::new(Language::English))
                .build(),
            Self::Raw => TextAnalyzer::builder(RawTokenizer::default()).build(),
            Self::KeywordLowercase => TextAnalyzer::builder(RawTokenizer::default())
                .filter(LowerCaser)
                .build(),
        }
    }
}

/// Tokenize input text using the specified named analyzer on `index`.
pub(crate) fn analyze_terms(
    index: &Index,
    analyzer_name: &str,
    text: &str,
) -> Vec<(usize, String)> {
    let mut analyzer = index.tokenizers().get(analyzer_name).unwrap_or_else(|| {
        TextAnalyzer::builder(Uax29Tokenizer)
            .filter(LowerCaser)
            .build()
    });
    let mut stream = analyzer.token_stream(text);
    let mut out = Vec::new();
    while stream.advance() {
        let tok = stream.token_mut();
        // Keep the scratch buffer for subsequent tokens. At the end of the
        // input we can move it into the result, including for a one-word query.
        let word = if tok.offset_to == text.len() {
            std::mem::take(&mut tok.text)
        } else {
            tok.text.clone()
        };
        out.push((tok.position, word));
    }
    out
}

use serde_json::{json, Value};
use tantivy::tokenizer::TokenStream;

use super::schema::{
    extract_custom_analyzers, extract_lowercase_normalizers, resolve_analyzer_name, Analyzer,
    CompiledSchema, FieldKind,
};
use crate::error::{AppError, Result};

/// A resolved analyzer and the position gap between input values.
pub struct Analysis {
    kind: Analyzer,
    gap: usize,
}

impl Analysis {
    /// Select a built-in analyzer, defaulting to `standard`.
    ///
    /// # Errors
    ///
    /// Returns an error if the name is unknown.
    pub fn global(name: Option<&str>) -> Result<Self> {
        Ok(Self {
            kind: named(name.unwrap_or("standard"), None)?,
            gap: 0,
        })
    }

    pub(super) fn mapped(
        schema: &CompiledSchema,
        settings: &Value,
        field: Option<&str>,
        analyzer: Option<&str>,
        normalizer: Option<&str>,
    ) -> Result<Self> {
        if let Some(name) = normalizer {
            if field.is_some() || analyzer.is_some() {
                return Err(AppError::IllegalArgument(
                    "normalizer cannot be combined with field or analyzer".into(),
                ));
            }
            if !extract_lowercase_normalizers(Some(settings)).contains(name) {
                return Err(AppError::IllegalArgument(format!(
                    "unknown normalizer [{name}]"
                )));
            }
            return Ok(Self {
                kind: Analyzer::KeywordLowercase,
                gap: 0,
            });
        }
        let kind = if let Some(name) = analyzer {
            named(name, Some(settings))?
        } else if let Some(spec) = field.and_then(|name| schema.field_spec(name)) {
            match spec.kind {
                FieldKind::Text => spec.analyzer.unwrap_or_default(),
                FieldKind::Keyword => {
                    return Ok(Self {
                        kind: if spec.lowercases_terms() {
                            Analyzer::KeywordLowercase
                        } else {
                            Analyzer::Raw
                        },
                        gap: 0,
                    })
                }
                _ => {
                    return Err(AppError::IllegalArgument(format!(
                        "cannot analyze field [{}], choose a text or keyword field",
                        spec.index_path
                    )))
                }
            }
        } else {
            // Elasticsearch falls back to the index default for unmapped fields.
            named("default", Some(settings))?
        };
        // Tantivy 0.27 PostingsWriter::index_text inserts one position
        // between text values. Keep existing indexes and diagnostics in sync.
        Ok(Self { kind, gap: 1 })
    }

    /// Analyze the values in order and return tokens with positions and offsets.
    ///
    /// # Errors
    ///
    /// Returns an error if the result exceeds 10,000 tokens.
    pub fn tokens(self, texts: &[String]) -> Result<Value> {
        let mut analyzer = self.kind.build();
        let keyword = matches!(self.kind, Analyzer::Raw | Analyzer::KeywordLowercase);
        let mut tokens = Vec::new();
        let mut offset = 0;
        let mut position = 0;
        for (i, text) in texts.iter().enumerate() {
            let mut stream = analyzer.token_stream(text);
            let mut last_byte = 0;
            let mut end_position = position;
            while stream.advance() {
                if tokens.len() == 10_000 {
                    return Err(AppError::IllegalArgument(
                        "analysis exceeds the limit of 10000 tokens".into(),
                    ));
                }
                let token = stream.token();
                // Tantivy offsets count bytes. ES counts UTF-16 code units in the
                // original text, even for stemmed or case-folded tokens.
                let original = &text[token.offset_from..token.offset_to];
                offset += text[last_byte..token.offset_from].encode_utf16().count();
                let start = offset;
                offset += original.encode_utf16().count();
                last_byte = token.offset_to;
                let kind = if keyword {
                    "word"
                } else if original.chars().any(char::is_numeric)
                    && !original.chars().any(char::is_alphabetic)
                {
                    "<NUM>"
                } else {
                    "<ALPHANUM>"
                };
                // Only emitted tokens advance the indexed end position. Leading
                // stop words still contribute to the next token's position.
                let start_position = position + token.position;
                end_position = end_position.max(start_position + token.position_length);
                tokens.push(json!({
                    "token": token.text, "start_offset": start, "end_offset": offset,
                    "type": kind, "position": start_position
                }));
            }
            if i + 1 < texts.len() {
                offset += text[last_byte..].encode_utf16().count() + 1;
                position = end_position + self.gap;
            }
        }
        Ok(Value::from_iter([("tokens", Value::Array(tokens))]))
    }
}

fn named(name: &str, settings: Option<&Value>) -> Result<Analyzer> {
    resolve_analyzer_name(name, &extract_custom_analyzers(settings))
        .map_err(|_| AppError::IllegalArgument(format!("failed to find analyzer [{name}]")))
}

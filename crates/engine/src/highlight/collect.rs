//! Collect only the strings a hit needs, whether they come from a decoded
//! document or directly from the stored JSON.

use super::render::render_fragment;
use super::spec::{FieldMatchers, HighlightAnalysis, PreparedField, TermWeights};
use super::{
    highlight_text, FieldText, HighlightFieldConfig, HighlightRequest, HighlightSpec, Span,
};
use crate::error::Result;
use crate::schema::{Analyzer, CompiledSchema, KeywordOptions};
use crate::source_extract::{is_path_prefix, visit_source_strings};
use serde_json::Value;
use smallvec::SmallVec;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ops::ControlFlow;
use tantivy::Searcher;

type Fragments = BTreeMap<String, Vec<String>>;

impl HighlightRequest {
    pub(crate) fn prepare<'a, 'doc>(
        &'a self,
        spec: &'a HighlightSpec,
        searcher: &Searcher,
        schema: &CompiledSchema,
    ) -> Result<Highlights<'a, 'doc>> {
        let mut fields = SmallVec::with_capacity(self.fields.len().min(spec.fields.len()));
        self.visit_fields(
            spec,
            |name, field| field.prepare(name, searcher, schema),
            |field| fields.push(field),
        )?;
        Ok(Highlights { fields })
    }

    pub(crate) fn highlight_hit(
        &self,
        source: &Value,
        spec: &HighlightSpec,
        searcher: &Searcher,
        schema: &CompiledSchema,
    ) -> Result<Option<Fragments>> {
        self.highlight_fields(source, spec, |name, field| {
            field.prepare(name, searcher, schema)
        })
    }

    // Unit fixtures have no index snapshot and use the standard analyzer.
    #[cfg(test)]
    pub(crate) fn highlight_source(
        &self,
        source: &Value,
        spec: &HighlightSpec,
    ) -> Option<Fragments> {
        self.highlight_fields(source, spec, |_, field| {
            Ok(field.prepared.get_or_init(PreparedField::default))
        })
        .unwrap()
    }

    // Full source already owns the strings. Render each field immediately
    // instead of keeping a collection of partially populated fields.
    fn highlight_fields<'a>(
        &'a self,
        source: &Value,
        spec: &'a HighlightSpec,
        prepare: impl Fn(&str, &'a FieldMatchers) -> Result<&'a PreparedField>,
    ) -> Result<Option<Fragments>> {
        let mut out = Fragments::new();
        self.visit_fields(spec, prepare, |mut field| {
            field.read_source(source);
            field.render(&mut out);
        })?;
        Ok((!out.is_empty()).then_some(out))
    }

    fn visit_fields<'a, 'doc>(
        &'a self,
        spec: &'a HighlightSpec,
        prepare: impl Fn(&str, &'a FieldMatchers) -> Result<&'a PreparedField>,
        mut visit: impl FnMut(Field<'a, 'doc>),
    ) -> Result<()> {
        for (name, cfg) in &self.fields {
            let Some(matchers) = spec.fields.get(name) else {
                continue;
            };
            let prepared = prepare(name, matchers)?;
            let values = match prepared.analysis {
                HighlightAnalysis::Text(analyzer) => Values::Text {
                    analyzer,
                    weights: &prepared.weights,
                    text: None,
                },
                HighlightAnalysis::Keyword(options) => Values::Keywords {
                    options,
                    fragments: Vec::new(),
                },
            };
            visit(Field {
                name,
                path: prepared.source_path.as_deref().unwrap_or(name),
                cfg,
                matchers,
                remaining: Some(cfg.max_analyzed_offset),
                values,
            });
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct Highlights<'a, 'doc> {
    // The usual single highlighted field needs no heap allocation per hit.
    fields: SmallVec<[Field<'a, 'doc>; 1]>,
}

impl<'doc> Highlights<'_, 'doc> {
    pub(crate) fn needs(&self, path: &str) -> bool {
        self.fields
            .iter()
            .any(|field| field.remaining.is_some() && is_path_prefix(path, field.path))
    }

    // Multi-fields can share a source path but have different analyzers and limits.
    pub(crate) fn record(&mut self, path: &str, value: SourceText<'doc, '_>) {
        for field in &mut self.fields {
            if field.path == path {
                field.push(value);
            }
        }
    }

    pub(crate) fn finish(self) -> Option<Fragments> {
        let mut out = Fragments::new();
        for field in self.fields {
            field.render(&mut out);
        }
        (!out.is_empty()).then_some(out)
    }
}

struct Field<'a, 'doc> {
    name: &'a str,
    path: &'a str,
    cfg: &'a HighlightFieldConfig,
    matchers: &'a FieldMatchers,
    // None ends collection. A zero initial budget can still match an empty keyword.
    remaining: Option<usize>,
    values: Values<'a, 'doc>,
}

enum Values<'a, 'doc> {
    Text {
        analyzer: Analyzer,
        weights: &'a TermWeights,
        text: Option<FieldText<'doc>>,
    },
    Keywords {
        options: KeywordOptions,
        fragments: Vec<String>,
    },
}

// Serde lends unescaped strings for the life of the document. An escaped
// string lives only until the deserializer reuses its scratch buffer.
#[derive(Clone, Copy)]
pub(crate) enum SourceText<'doc, 'scratch> {
    Borrowed(&'doc str),
    Escaped(&'scratch str),
}

impl SourceText<'_, '_> {
    fn as_str(&self) -> &str {
        match self {
            Self::Borrowed(s) => s,
            Self::Escaped(s) => s,
        }
    }
}

impl<'doc> Field<'_, 'doc> {
    fn read_source(&mut self, source: &'doc Value) {
        let _ = visit_source_strings(source, self.path, &mut |text| {
            self.push(SourceText::Borrowed(text));
            if self.remaining.is_none() {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        });
    }

    fn render(self, out: &mut Fragments) {
        let fragments = match self.values {
            Values::Text {
                text: Some(text),
                analyzer,
                weights,
            } => highlight_text(&text, self.cfg, self.matchers, analyzer, weights),
            Values::Text { text: None, .. } => return,
            Values::Keywords { fragments, .. } => fragments,
        };
        if !fragments.is_empty() {
            out.insert(self.name.to_owned(), fragments);
        }
    }

    fn push(&mut self, value: SourceText<'doc, '_>) {
        let Some(mut remaining) = self.remaining else {
            return;
        };
        match &mut self.values {
            Values::Text { text, .. } => FieldText::append(text, value, &mut remaining),
            // The raw tokenizer emits one token per value. Joining keywords
            // would create a term that never existed in the index.
            Values::Keywords { options, fragments } => {
                let value = value.as_str();
                if !options.accepts(value) {
                    return;
                }
                if value.len() > remaining {
                    self.remaining = None;
                    return;
                }
                remaining -= value.len();
                let term = options.normalize(Cow::Borrowed(value));
                if self.matchers.term_matcher()(&term).is_some() {
                    let span = Span {
                        start: 0,
                        end: value.len(),
                        term: None,
                        phrase_end: 0,
                    };
                    let end = value.ceil_char_boundary(self.cfg.fragment_size);
                    fragments.push(render_fragment(value, 0, end, &[span], self.cfg));
                    if fragments.len() >= self.cfg.number_of_fragments {
                        remaining = 0;
                    }
                }
            }
        }
        self.remaining = (remaining > 0).then_some(remaining);
    }
}

impl<'doc> FieldText<'doc> {
    fn append(field: &mut Option<Self>, part: SourceText<'doc, '_>, remaining: &mut usize) {
        if let Some(field) = field {
            field.separators.push(field.text.len());
            field.text.to_mut().push(' ');
            *remaining -= 1;
        }
        let value = part.as_str();
        let end = value.floor_char_boundary(*remaining);
        *remaining = remaining.saturating_sub(value.len());
        if let Some(field) = field {
            field.text.to_mut().push_str(&value[..end]);
        } else {
            let text = match part {
                SourceText::Borrowed(s) => Cow::Borrowed(&s[..end]),
                SourceText::Escaped(s) => Cow::Owned(s[..end].to_owned()),
            };
            *field = Some(Self {
                text,
                separators: Vec::new(),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn arrays_obey_the_byte_budget_without_splitting_or_copying_a_borrowed_value() {
        let source = json!({"a":[{"b":"café"}, {"b":"hello"}],"a.b":"world"});
        let text = |limit| {
            let mut request = HighlightRequest::new("a.b");
            request.fields.get_mut("a.b").unwrap().max_analyzed_offset = limit;
            let mut spec = HighlightSpec::default();
            spec.add_term("a.b", "hello".into());
            let mut result = None;
            request
                .visit_fields(
                    &spec,
                    |_, field| Ok(field.prepared.get_or_init(PreparedField::default)),
                    |mut field| {
                        field.read_source(&source);
                        if let Values::Text { text, .. } = field.values {
                            result = text.map(|t| t.text);
                        }
                    },
                )
                .unwrap();
            result.unwrap()
        };
        assert!(matches!(text(4), Cow::Borrowed("caf")));
        assert!(matches!(text(5), Cow::Borrowed("café")));
        assert_eq!(text(8), "café he");
        assert_eq!(text(30), "café hello world");
    }
}

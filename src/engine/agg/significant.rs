//! Bounded foreground reanalysis with live document frequencies for the
//! background. Never silently sample the first N matching passages.
use serde::Deserialize;
use serde_json::{json, Value};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use tantivy::collector::Count;
use tantivy::query::{EnableScoring, TermQuery};
use tantivy::schema::IndexRecordOption;
use tantivy::{DocAddress, TantivyDocument, Term, TERMINATED};

use super::{AggContext, PartialAggregation};
use crate::engine::schema::{analyze_terms, FieldKind, FieldSpec};
use crate::engine::source_extract::{visit_source_paths, JsonLeaf};
use crate::error::{AppError, Result};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Options {
    field: String,
    size: Option<usize>,
    min_doc_count: Option<u64>,
    #[serde(default)]
    filter_duplicate_text: bool,
    #[serde(default)]
    exclude: HashSet<String>,
    include: Option<HashSet<String>>,
}

#[derive(Default)]
struct Foreground {
    docs: u64,
    bytes: usize,
    tokens: usize,
    // Intern terms for exact, compact duplicate detection across passages.
    ids: HashMap<String, usize>,
    counts: Vec<u64>,
    shingles: HashSet<[usize; 6]>,
}

fn limit(what: &str) -> AppError {
    AppError::Invalid(format!(
        "significant_text exceeds {what}, narrow the foreground query"
    ))
}

impl Foreground {
    fn passage(
        &mut self,
        ctx: &AggContext<'_>,
        analyzer: &str,
        text: &str,
        dedup: bool,
        seen: &mut HashSet<usize>,
    ) -> Result<()> {
        if text.len() > 262144 {
            return Err(limit("256 KiB per text value"));
        }
        let words = analyze_terms(ctx.index, analyzer, text);
        self.tokens += words.len();
        if self.tokens > 1_000_000 {
            return Err(limit("one million tokens"));
        }
        let mut ids = Vec::with_capacity(words.len());
        for (_, word) in words {
            let id = *self.ids.entry(word).or_insert_with(|| {
                self.counts.push(0);
                self.counts.len() - 1
            });
            if self.counts.len() > 32768 {
                return Err(limit("32768 distinct terms"));
            }
            ids.push(id);
        }
        if !dedup {
            seen.extend(ids);
            return Ok(());
        }
        // Suppress only tokens covered by a repeated six-token sequence.
        // A new sentence in an amendment must still contribute its own words.
        let mut repeated = vec![false; ids.len()];
        for (pos, window) in ids.windows(6).enumerate() {
            if !self
                .shingles
                .insert(window.try_into().expect("six token window"))
            {
                repeated[pos..pos + 6].fill(true);
            }
            if self.shingles.len() > 131072 {
                return Err(limit("131072 distinct six-token sequences"));
            }
        }
        for (id, duplicate) in ids.into_iter().zip(repeated) {
            if !duplicate {
                seen.insert(id);
            }
        }
        Ok(())
    }

    fn scan(&mut self, ctx: &AggContext<'_>, opts: &Options, spec: &FieldSpec) -> Result<()> {
        let analyzer = spec.analyzer.unwrap_or_default().as_str();
        let scoring = if ctx.force_scoring {
            EnableScoring::enabled_from_searcher(ctx.searcher)
        } else {
            EnableScoring::disabled_from_searcher(ctx.searcher)
        };
        let weight = ctx.query.weight(scoring)?;
        let mut seen = HashSet::new();
        for (ord, seg) in ctx.searcher.segment_readers().iter().enumerate() {
            let mut scorer = weight.scorer(seg, 1.)?;
            let mut doc = scorer.doc();
            while doc != TERMINATED {
                if !seg.is_deleted(doc) {
                    self.docs += 1;
                    if self.docs > 10_000 {
                        return Err(limit("10000 matching records"));
                    }
                    let stored: TantivyDocument =
                        ctx.searcher.doc(DocAddress::new(ord as u32, doc))?;
                    let raw = stored
                        .get_first(ctx.schema.source_field)
                        .and_then(|v| tantivy::schema::Value::as_str(&v))
                        .ok_or_else(|| AppError::Internal("missing stored source".into()))?;
                    self.bytes += raw.len();
                    if self.bytes > 32 * 1024 * 1024 {
                        return Err(limit("32 MiB of stored source"));
                    }
                    seen.clear();
                    let mut result = Ok(());
                    visit_source_paths(raw, &[&spec.source_path], &mut |_, leaf| {
                        if result.is_ok() {
                            let text = match leaf {
                                JsonLeaf::Str(s) => Cow::Borrowed(s),
                                JsonLeaf::Bool(v) => {
                                    Cow::Borrowed(if v { "true" } else { "false" })
                                }
                                JsonLeaf::I64(v) => Cow::Owned(v.to_string()),
                                JsonLeaf::U64(v) => Cow::Owned(v.to_string()),
                                JsonLeaf::F64(v) => {
                                    Cow::Owned(serde_json::Value::from(v).to_string())
                                }
                            };
                            result = self.passage(
                                ctx,
                                analyzer,
                                &text,
                                opts.filter_duplicate_text,
                                &mut seen,
                            );
                        }
                    })
                    .map_err(AppError::StoredJson)?;
                    result?;
                    for &id in &seen {
                        self.counts[id] += 1;
                    }
                }
                doc = scorer.advance();
            }
        }
        Ok(())
    }
}

pub(super) fn execute(raw: &Value, shards: &[AggContext<'_>]) -> Result<PartialAggregation<Value>> {
    let opts = Options::deserialize(raw)
        .map_err(|e| AppError::Invalid(format!("significant_text: {e}")))?;
    let size = opts.size.unwrap_or(10);
    let min = opts.min_doc_count.unwrap_or(3);
    if !(1..=100).contains(&size)
        || min == 0
        || opts.exclude.len() > 4096
        || opts.include.as_ref().is_some_and(|v| v.len() > 4096)
    {
        return Err(AppError::Invalid("significant_text requires size 1-100, positive min_doc_count and at most 4096 include or exclude terms".into()));
    }
    let mut fg = Foreground::default();
    let mut background = 0;
    let mut readers = Vec::new();
    let mut analyzer = None;
    for ctx in shards {
        let spec = ctx
            .schema
            .field_spec(&opts.field)
            .filter(|s| s.kind == FieldKind::Text && s.indexed)
            .ok_or_else(|| {
                AppError::Invalid(format!(
                    "significant_text requires indexed text field '{}'",
                    opts.field
                ))
            })?;
        let mapped = spec.analyzer.unwrap_or_default();
        if analyzer.replace(mapped).is_some_and(|prev| prev != mapped) {
            return Err(AppError::Invalid(
                "incompatible significant_text analyzers".into(),
            ));
        }
        let field = ctx
            .schema
            .field_handle(&opts.field)
            .ok_or_else(|| AppError::Invalid("unmapped significant_text field".into()))?;
        let deleted = ctx
            .searcher
            .segment_readers()
            .iter()
            .any(|s| s.num_deleted_docs() > 0);
        fg.scan(ctx, &opts, spec)?;
        readers.push((ctx.searcher, field, deleted));
        background += ctx.searcher.num_docs();
    }
    let mut ranked = Vec::new();
    for (word, id) in fg.ids {
        let count = fg.counts[id];
        if count < min
            || opts.exclude.contains(&word)
            || opts
                .include
                .as_ref()
                .is_some_and(|terms| !terms.contains(&word))
        {
            continue;
        }
        let mut bg = 0;
        for &(searcher, field, deleted) in &readers {
            let term = Term::from_field_text(field, &word);
            bg += if deleted {
                searcher.search(&TermQuery::new(term, IndexRecordOption::Basic), &Count)? as u64
            } else {
                searcher.doc_freq(&term)?
            };
        }
        let subset_rate = count as f64 / fg.docs as f64;
        let population_rate = bg as f64 / background as f64;
        if population_rate > 0. && subset_rate > population_rate {
            let score = (subset_rate - population_rate) * (subset_rate / population_rate);
            ranked.push((score, word, count, bg));
        }
    }
    ranked.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    let buckets=ranked.into_iter().take(size).map(|(score,key,count,bg)|json!({"key":key,"doc_count":count,"score":score,"bg_count":bg})).collect::<Vec<_>>();
    Ok(PartialAggregation {
        value: json!({"doc_count":fg.docs,"bg_count":background,"buckets":buckets}),
        total: Some(fg.docs),
    })
}

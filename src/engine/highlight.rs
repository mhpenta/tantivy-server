use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::str::FromStr;
use std::sync::OnceLock;

use serde::Deserialize;
use serde_json::Value;

use tantivy::tokenizer::{TokenStream, Tokenizer};
use tantivy::{Searcher, Term};

use crate::engine::query::{HighlightPhrase, HighlightSpec};
use crate::engine::schema::{CompiledSchema, FieldKind};
use crate::engine::tokenizer::Uax29Tokenizer;
use crate::error::{AppError, Result};

// 1 gives Quickwit's 1 / (1 + df). Lower toward 0 to soften the preference
// for rare words without changing document scores or the set of matches.
const RARITY_EXPONENT: f64 = 1.0;
const DEFAULT_NUMBER_OF_FRAGMENTS: usize = 5;

type TermWeights = BTreeMap<String, f64>;
pub(super) type HighlightWeights = BTreeMap<String, OnceLock<TermWeights>>;

impl HighlightSpec {
    // Separate cells allow inner_hits and top_hits to request different fields.
    pub(super) fn prepare_weights(
        &self,
        req: &HighlightRequest,
        searcher: &Searcher,
        schema: &CompiledSchema,
    ) -> Result<()> {
        let fields = self.weights.get_or_init(|| {
            self.terms
                .keys()
                .chain(self.phrases.keys())
                .map(|name| (name.clone(), OnceLock::new()))
                .collect()
        });
        for name in req.fields.keys() {
            let Some(cell) = fields.get(name) else {
                continue;
            };
            if cell.get().is_some() {
                continue;
            }
            let weights = self.term_weights(name, searcher, schema)?;
            // Concurrent hits can compute identical weights on the same snapshot.
            let _ = cell.set(weights);
        }
        Ok(())
    }

    fn term_weights(
        &self,
        name: &str,
        searcher: &Searcher,
        schema: &CompiledSchema,
    ) -> Result<TermWeights> {
        let mut weights = TermWeights::new();
        let Some(field) = schema.field_handle(name) else {
            return Ok(weights);
        };
        let phrases = self.phrases.get(name).map_or(&[][..], Vec::as_slice);
        // Patterns have no single posting list. Avoid expanding them or giving
        // unknown matches an arbitrary advantage over literal terms.
        if !schema
            .field_spec(name)
            .is_some_and(|s| s.indexed && s.kind == FieldKind::Text)
            || self.prefixes.contains_key(name)
            || self.wildcards.contains_key(name)
            || phrases.iter().any(|p| p.last_is_prefix)
        {
            return Ok(weights);
        }
        let terms = self.terms.get(name);
        if terms.map_or(0, |terms| terms.len()) + phrases.len() < 2 {
            return Ok(weights);
        }
        for word in terms
            .into_iter()
            .flatten()
            .chain(phrases.iter().flat_map(|p| &p.terms))
        {
            weights.insert(word.clone(), 0.0);
        }
        for (word, weight) in &mut weights {
            let df = searcher.doc_freq(&Term::from_field_text(field, word))?;
            *weight = (1.0 + df as f64).powf(-RARITY_EXPONENT);
        }
        Ok(weights)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundaryScanner {
    None,
    Sentence,
    Word,
    Chars,
}

impl FromStr for BoundaryScanner {
    type Err = AppError;

    fn from_str(raw: &str) -> Result<Self> {
        if raw.eq_ignore_ascii_case("sentence") {
            Ok(Self::Sentence)
        } else if raw.eq_ignore_ascii_case("word") {
            Ok(Self::Word)
        } else if raw.eq_ignore_ascii_case("chars") {
            Ok(Self::Chars)
        } else {
            Err(AppError::Invalid(format!(
                "unsupported boundary_scanner '{}'",
                raw.to_ascii_lowercase()
            )))
        }
    }
}

#[derive(Debug, Clone)]
pub struct HighlightFieldConfig {
    pub pre_tag: String,
    pub post_tag: String,
    pub fragment_size: usize,
    pub number_of_fragments: usize,
    pub boundary_scanner: BoundaryScanner,
    pub boundary_max_scan: usize,
    pub boundary_chars: String,
    pub html_escape: bool,
    pub max_analyzed_offset: usize,
}

#[derive(Debug, Clone)]
pub struct HighlightRequest {
    pub fields: BTreeMap<String, HighlightFieldConfig>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Tags<'a> {
    One(&'a str),
    Many(#[serde(borrow)] Vec<&'a str>),
}

impl<'a> Tags<'a> {
    fn first(&self) -> Option<&'a str> {
        match self {
            Self::One(tag) => Some(tag),
            Self::Many(tags) => tags.first().copied(),
        }
    }
}

// Both the request and each field accept the same fragment and boundary options.
#[derive(Default, Deserialize)]
struct HighlightOptions<'a> {
    #[serde(borrow)]
    pre_tags: Option<Tags<'a>>,
    #[serde(borrow)]
    post_tags: Option<Tags<'a>>,
    fragment_size: Option<usize>,
    number_of_fragments: Option<usize>,
    boundary_scanner: Option<&'a str>,
    boundary_max_scan: Option<usize>,
    boundary_chars: Option<&'a str>,
    max_analyzed_offset: Option<i64>,
    style: Option<&'a str>,
    encoder: Option<&'a str>,
    #[serde(rename = "type")]
    highlighter: Option<&'a str>,
}

impl HighlightOptions<'_> {
    fn offset(&self) -> Option<usize> {
        self.max_analyzed_offset.and_then(|n| n.try_into().ok())
    }

    fn fragment_size(&self) -> Option<usize> {
        self.fragment_size.map(|n| n.clamp(1, 4000))
    }
}

impl HighlightRequest {
    pub fn from_es_value(raw: &Value) -> Result<Self> {
        let obj = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid("highlight must be an object".into()))?;
        let fields_obj = obj
            .get("fields")
            .and_then(Value::as_object)
            .ok_or_else(|| AppError::Invalid("highlight requires 'fields' object".into()))?;
        let defaults = HighlightOptions::deserialize(raw).map_err(AppError::invalid_json)?;
        let plain = defaults
            .style
            .is_some_and(|s| s.eq_ignore_ascii_case("plain"));
        let pre = defaults
            .pre_tags
            .as_ref()
            .and_then(Tags::first)
            .unwrap_or(if plain { "" } else { "<em>" });
        let post = defaults
            .post_tags
            .as_ref()
            .and_then(Tags::first)
            .unwrap_or(if plain { "" } else { "</em>" });
        let html_escape = defaults
            .encoder
            .is_some_and(|s| s.eq_ignore_ascii_case("html"));
        let hl_type = defaults.highlighter.unwrap_or_default();
        let scanner = match defaults.boundary_scanner {
            Some(raw) => raw.parse()?,
            None if hl_type.eq_ignore_ascii_case("unified") => BoundaryScanner::Sentence,
            None => BoundaryScanner::Word,
        };
        let size = defaults.fragment_size().unwrap_or(150);
        let max_scan =
            defaults
                .boundary_max_scan
                .unwrap_or(if scanner == BoundaryScanner::Sentence {
                    size
                } else {
                    20
                });

        let mut fields = BTreeMap::new();
        for (name, value) in fields_obj {
            let opts = if value.is_object() {
                HighlightOptions::deserialize(value).map_err(AppError::invalid_json)?
            } else {
                HighlightOptions::default()
            };
            fields.insert(
                name.clone(),
                HighlightFieldConfig {
                    pre_tag: opts
                        .pre_tags
                        .as_ref()
                        .and_then(Tags::first)
                        .unwrap_or(pre)
                        .to_owned(),
                    post_tag: opts
                        .post_tags
                        .as_ref()
                        .and_then(Tags::first)
                        .unwrap_or(post)
                        .to_owned(),
                    fragment_size: opts.fragment_size().unwrap_or(size),
                    number_of_fragments: opts
                        .number_of_fragments
                        .or(defaults.number_of_fragments)
                        .unwrap_or(DEFAULT_NUMBER_OF_FRAGMENTS)
                        .clamp(1, 20),
                    boundary_scanner: match opts.boundary_scanner {
                        Some(s) => s.parse()?,
                        None => scanner,
                    },
                    boundary_max_scan: opts.boundary_max_scan.unwrap_or(max_scan),
                    boundary_chars: opts
                        .boundary_chars
                        .or(defaults.boundary_chars)
                        .unwrap_or(".,!? \t\n")
                        .to_owned(),
                    html_escape,
                    max_analyzed_offset: opts
                        .offset()
                        .or_else(|| defaults.offset())
                        .unwrap_or(1_000_000),
                },
            );
        }
        Ok(Self { fields })
    }

    pub fn highlight_source(
        &self,
        source: &Value,
        spec: &HighlightSpec,
    ) -> Option<BTreeMap<String, Vec<String>>> {
        let mut out = BTreeMap::new();
        for (field, cfg) in &self.fields {
            let Some(text) = extract_source_string(source, field) else {
                continue;
            };
            let frags = highlight_text(&text, field, cfg, spec);
            if !frags.is_empty() {
                out.insert(field.clone(), frags);
            }
        }
        if out.is_empty() {
            None
        } else {
            Some(out)
        }
    }
}

fn extract_source_string<'a>(source: &'a Value, path: &str) -> Option<Cow<'a, str>> {
    let mut cur = source;
    for part in path.split('.') {
        cur = cur.get(part)?;
    }
    match cur {
        Value::String(s) => Some(Cow::Borrowed(s)),
        Value::Array(arr) => {
            let mut parts = arr.iter().filter_map(Value::as_str);
            let mut text = Cow::Borrowed(parts.next()?);
            for part in parts {
                text.to_mut().push(' ');
                text.to_mut().push_str(part);
            }
            Some(text)
        }
        _ => None,
    }
}

struct Span<'a> {
    start: usize,
    end: usize,
    term: Option<&'a str>,
    phrase_end: usize,
}

#[derive(Clone, Copy, Default)]
struct TokenMatch {
    matched: bool,
    // End byte of a complete exact phrase starting here, or zero.
    phrase_end: usize,
}

struct Fragment<'a> {
    start: usize,
    end: usize,
    hits: Range<usize>,
    terms: Vec<&'a str>,
    coverage: f64,
    exact_phrases: usize,
    // Only these two values change as we select other fragments.
    new_coverage: f64,
    repeats_hit: bool,
}

impl Fragment<'_> {
    fn priority(&self, other: &Self) -> Ordering {
        self.new_coverage
            .total_cmp(&other.new_coverage)
            .then_with(|| other.repeats_hit.cmp(&self.repeats_hit))
            .then_with(|| self.coverage.total_cmp(&other.coverage))
            .then_with(|| self.exact_phrases.cmp(&other.exact_phrases))
            .then_with(|| self.hits.len().cmp(&other.hits.len()))
            .then_with(|| other.start.cmp(&self.start))
    }
}

struct TokSpan {
    start: usize,
    end: usize,
    lower: String,
}

/// Tokenize ASCII/Unicode word spans with exact byte offsets and highlight matching
/// standalone terms, prefixes, and exact/slop phrases without leaking stray single-word
/// highlights from phrase-only queries.
fn highlight_text(
    full_text: &str,
    field: &str,
    cfg: &HighlightFieldConfig,
    spec: &HighlightSpec,
) -> Vec<String> {
    let text = if full_text.len() > cfg.max_analyzed_offset {
        let mut cut = cfg.max_analyzed_offset;
        while cut > 0 && !full_text.is_char_boundary(cut) {
            cut -= 1;
        }
        &full_text[..cut]
    } else {
        full_text
    };

    let field_terms = spec.terms.get(field);
    let field_prefixes = spec.prefixes.get(field);
    let field_wildcards = spec.wildcards.get(field);
    let field_phrases = spec.phrases.get(field);
    if field_terms.is_none()
        && field_prefixes.is_none()
        && field_wildcards.is_none()
        && field_phrases.is_none()
    {
        return Vec::new();
    }

    // Collect matched token byte spans using the exact UAX #29 tokenizer used at index time.
    let weights = spec
        .weights
        .get()
        .and_then(|fields| fields.get(field))
        .and_then(OnceLock::get)
        .filter(|w| !w.is_empty());
    let standalone = |word: &str| matching_term(word, field_terms, field_prefixes, field_wildcards);
    let mut matches = Vec::new();
    let mut tok = Uax29Tokenizer;

    if let Some(phrases) = field_phrases.filter(|p| !p.is_empty()) {
        // Phrase-aware pass: buffer tokens so phrases only highlight participating positions.
        let mut tokens: Vec<TokSpan> = Vec::new();
        let mut stream = tok.token_stream(text);
        while stream.advance() {
            let t = stream.token();
            tokens.push(TokSpan {
                start: t.offset_from,
                end: t.offset_to,
                lower: t.text.to_lowercase(),
            });
        }
        if tokens.is_empty() {
            return Vec::new();
        }
        let mut marked = vec![TokenMatch::default(); tokens.len()];

        for phrase in phrases {
            mark_phrase_matches(&tokens, phrase, &mut marked);
        }

        for (token, mark) in tokens.iter().zip(marked) {
            let term = standalone(&token.lower);
            if mark.matched || term.is_some() {
                matches.push(Span {
                    start: token.start,
                    end: token.end,
                    term: term.or_else(|| {
                        weights?
                            .get_key_value(&token.lower)
                            .map(|(t, _)| t.as_str())
                    }),
                    phrase_end: mark.phrase_end,
                });
            }
        }
    } else {
        // Fast streaming path when no phrase matchers exist for this field.
        // A single literal needs only occurrence counts.
        let track_terms = field_prefixes.is_some()
            || field_wildcards.is_some()
            || field_terms.is_some_and(|terms| terms.len() > 1);
        let mut stream = tok.token_stream(text);
        while stream.advance() {
            let t = stream.token();
            let word = if t
                .text
                .bytes()
                .all(|b| b.is_ascii() && !b.is_ascii_uppercase())
            {
                Cow::Borrowed(t.text.as_str())
            } else {
                Cow::Owned(t.text.to_lowercase())
            };
            if let Some(term) = standalone(&word) {
                matches.push(Span {
                    start: t.offset_from,
                    end: t.offset_to,
                    term: track_terms.then_some(term),
                    phrase_end: 0,
                });
            }
        }
    }

    let candidates = fragment_candidates(text, &matches, cfg, weights);
    let selected = select_fragments(candidates, cfg.number_of_fragments, weights);
    let mut fragments = Vec::with_capacity(selected.len());
    for window in selected {
        let frag = render_fragment(text, window.start, window.end, &matches[window.hits], cfg);
        let trimmed = frag.trim();
        if !trimmed.is_empty() {
            fragments.push(trimmed.to_string());
        }
    }
    fragments
}

fn fragment_candidates<'a>(
    text: &str,
    matches: &[Span<'a>],
    cfg: &HighlightFieldConfig,
    weights: Option<&TermWeights>,
) -> Vec<Fragment<'a>> {
    let mut windows = Vec::new();
    let mut next = 0;
    while let Some(anchor) = matches.get(next) {
        let half = cfg.fragment_size / 2;
        let raw_start = floor_char_boundary(text, anchor.start.saturating_sub(half));
        let raw_end = ceil_char_boundary(text, (raw_start + cfg.fragment_size).min(text.len()));
        let (start, end) = snap_boundaries(text, raw_start, raw_end, cfg);

        // The anchor advances past the previous window, but the new window can
        // reach back into it. Score and render the same slice of matches.
        let first = matches.partition_point(|m| m.end <= start);
        let past = matches.partition_point(|m| m.start < end);
        let visible = &matches[first..past];
        next = past.max(next + 1);

        // Sum once per distinct word in a deterministic order.
        let mut terms: Vec<_> = visible.iter().filter_map(|m| m.term).collect();
        terms.sort_unstable();
        terms.dedup();
        let coverage = weights.map_or(0.0, |w| terms.iter().map(|term| w[*term]).sum());
        let exact_phrases = visible
            .iter()
            .filter(|m| m.start >= start && m.phrase_end != 0 && m.phrase_end <= end)
            .count();
        windows.push(Fragment {
            start,
            end,
            hits: first..past,
            terms,
            coverage,
            exact_phrases,
            new_coverage: coverage,
            repeats_hit: false,
        });
    }
    windows
}

fn select_fragments<'a>(
    mut candidates: Vec<Fragment<'a>>,
    limit: usize,
    weights: Option<&TermWeights>,
) -> Vec<Fragment<'a>> {
    // Candidates are already in reading order when they all fit.
    if candidates.len() <= limit {
        return candidates;
    }

    let mut selected = Vec::with_capacity(limit);
    let mut covered = BTreeSet::new();
    while selected.len() < limit {
        let (best, _) = candidates
            .iter()
            .enumerate()
            .max_by(|(_, a), (_, b)| a.priority(b))
            .expect("more candidates than requested fragments");
        let winner = candidates.swap_remove(best);
        if selected.len() + 1 < limit {
            covered.extend(winner.terms.iter().copied());
            for candidate in &mut candidates {
                // Shared context is fine. Prefer a different occurrence of a word.
                candidate.repeats_hit |= candidate.hits.start < winner.hits.end
                    && winner.hits.start < candidate.hits.end;
                // Patterns have no document frequency. Count an unseen pattern once.
                candidate.new_coverage = candidate
                    .terms
                    .iter()
                    .copied()
                    .filter(|term| !covered.contains(term))
                    .map(|term| weights.map_or(1.0, |w| w[term]))
                    .sum();
            }
        }
        selected.push(winner);
    }
    selected.sort_by_key(|w| w.start);
    selected
}

fn mark_phrase_matches(tokens: &[TokSpan], phrase: &HighlightPhrase, marked: &mut [TokenMatch]) {
    let m = phrase.terms.len();
    if m == 0 || tokens.len() < m {
        return;
    }

    let term_matches = |tok_lower: &str, idx_in_phrase: usize| -> bool {
        let target = phrase.terms[idx_in_phrase].as_str();
        if phrase.last_is_prefix && idx_in_phrase + 1 == m {
            tok_lower.starts_with(target)
        } else {
            tok_lower == target
        }
    };

    if phrase.slop == 0 {
        for start in 0..=(tokens.len() - m) {
            let mut ok = true;
            for j in 0..m {
                if !term_matches(&tokens[start + j].lower, j) {
                    ok = false;
                    break;
                }
            }
            if ok {
                if !phrase.last_is_prefix {
                    marked[start].phrase_end =
                        marked[start].phrase_end.max(tokens[start + m - 1].end);
                }
                for mark in &mut marked[start..start + m] {
                    mark.matched = true;
                }
            }
        }
        return;
    }

    // Slop > 0:
    // 1. Ordered pass: greedily match each subsequent phrase token within remaining gap budget.
    let mut positions = Vec::with_capacity(m);
    for start in 0..tokens.len() {
        if !term_matches(&tokens[start].lower, 0) {
            continue;
        }
        positions.clear();
        positions.push(start);
        let mut prev = start;
        let mut gaps_used = 0usize;
        let mut matched_all = true;

        for j in 1..m {
            let remaining = phrase.slop.saturating_sub(gaps_used);
            let max_pos = (prev + 1 + remaining).min(tokens.len().saturating_sub(1));
            let found = ((prev + 1)..=max_pos).find(|&cand| term_matches(&tokens[cand].lower, j));
            if let Some(next_pos) = found {
                gaps_used += next_pos - prev - 1;
                prev = next_pos;
                positions.push(next_pos);
            } else {
                matched_all = false;
                break;
            }
        }

        if matched_all {
            if gaps_used == 0 && !phrase.last_is_prefix {
                marked[start].phrase_end = marked[start].phrase_end.max(tokens[start + m - 1].end);
            }
            for &p in &positions {
                marked[p].matched = true;
            }
        }
    }

    // 2. Unordered / transposed phrase slop pass (matching Lucene / Tantivy PhraseQuery::set_slop,
    // where swapping two adjacent terms costs edit distance 2; applies to non-prefix phrases).
    if !phrase.last_is_prefix && phrase.slop >= 2 {
        if m == 2 {
            // Reversed order: term[1] at p1 < p0 where term[0] is at p0.
            // Lucene/Tantivy transposition distance for (p1, p0) is (p0 - p1) + 1.
            let max_span = phrase.slop - 1;
            for p1 in 0..tokens.len() {
                if !term_matches(&tokens[p1].lower, 1) {
                    continue;
                }
                let max_p0 = (p1 + max_span).min(tokens.len().saturating_sub(1));
                for p0 in (p1 + 1)..=max_p0 {
                    if term_matches(&tokens[p0].lower, 0) {
                        marked[p1].matched = true;
                        marked[p0].matched = true;
                    }
                }
            }
        } else {
            // General m >= 3 unordered slop window: find shortest distinct-position match per anchor.
            let window_span = m + phrase.slop;
            for anchor in 0..tokens.len() {
                if !(0..m).any(|j| term_matches(&tokens[anchor].lower, j)) {
                    continue;
                }
                let win_end = (anchor + window_span).min(tokens.len());
                let mut chosen = Vec::with_capacity(m);
                let mut used = vec![false; win_end - anchor];
                for j in 0..m {
                    let Some(p) = (anchor..win_end)
                        .find(|&p| !used[p - anchor] && term_matches(&tokens[p].lower, j))
                    else {
                        break;
                    };
                    chosen.push(p);
                    used[p - anchor] = true;
                }
                if chosen.len() == m {
                    let min_p = *chosen.iter().min().unwrap();
                    let max_p = *chosen.iter().max().unwrap();
                    let gaps = (max_p - min_p + 1).saturating_sub(m);
                    let mut inversions = 0usize;
                    for a in 0..m {
                        for b in (a + 1)..m {
                            if chosen[a] > chosen[b] {
                                inversions += 1;
                            }
                        }
                    }
                    if gaps + 2 * inversions <= phrase.slop {
                        for &p in &chosen {
                            marked[p].matched = true;
                        }
                    }
                }
            }
        }
    }
}

// Return the query term, so different expansions of a prefix count together.
fn matching_term<'a>(
    word: &str,
    terms: Option<&'a std::collections::HashSet<String>>,
    prefixes: Option<&'a Vec<String>>,
    wildcards: Option<&'a Vec<String>>,
) -> Option<&'a str> {
    terms
        .and_then(|terms| terms.get(word))
        .or_else(|| prefixes?.iter().find(|p| word.starts_with(p.as_str())))
        .or_else(|| wildcards?.iter().find(|p| wildcard_matches(p, word)))
        .map(String::as_str)
}

/// Glob wildcard matcher (`*` matches 0+ chars, `?` matches 1 char) for highlight spans.
pub(super) fn wildcard_matches(mut pattern: &str, mut text: &str) -> bool {
    // Both cursors always point at Unicode scalar boundaries. After a '*'
    // retry the suffix with one more character consumed by that star.
    let mut star = None;
    while let Some(ch) = text.chars().next() {
        if let Some(rest) = pattern.strip_prefix('*') {
            pattern = rest;
            star = Some((pattern, text));
        } else if let Some(rest) = pattern
            .strip_prefix('?')
            .or_else(|| pattern.strip_prefix(ch))
        {
            pattern = rest;
            text = &text[ch.len_utf8()..];
        } else if let Some((suffix, matched)) = star {
            let Some(next) = matched.chars().next() else {
                return false;
            };
            text = &matched[next.len_utf8()..];
            pattern = suffix;
            star = Some((suffix, text));
        } else {
            return false;
        }
    }
    pattern.trim_start_matches('*').is_empty()
}

fn snap_boundaries(
    text: &str,
    raw_start: usize,
    raw_end: usize,
    cfg: &HighlightFieldConfig,
) -> (usize, usize) {
    match cfg.boundary_scanner {
        BoundaryScanner::None => (raw_start, raw_end),
        BoundaryScanner::Sentence => {
            let start = snap_start_sentence(text, raw_start, cfg.boundary_max_scan);
            let end = snap_end_sentence(text, raw_end, cfg.boundary_max_scan);
            (start, end.max(start))
        }
        BoundaryScanner::Word => {
            let start = snap_start_word(text, raw_start, cfg.boundary_max_scan);
            let end = snap_end_word(text, raw_end, cfg.boundary_max_scan);
            (start, end.max(start))
        }
        BoundaryScanner::Chars => {
            let start =
                snap_start_chars(text, raw_start, cfg.boundary_max_scan, &cfg.boundary_chars);
            let end = snap_end_chars(text, raw_end, cfg.boundary_max_scan, &cfg.boundary_chars);
            (start, end.max(start))
        }
    }
}

fn snap_start_sentence(text: &str, pos: usize, max_scan: usize) -> usize {
    if pos == 0 {
        return 0;
    }
    let lo = floor_char_boundary(text, pos.saturating_sub(max_scan));
    let slice = &text[lo..pos];
    if let Some(rel) = slice.rfind(['.', '!', '?', '\n']) {
        let mut next = lo + rel + text[lo + rel..].chars().next().map_or(1, |c| c.len_utf8());
        while next < text.len() && text[next..].starts_with(char::is_whitespace) {
            next += text[next..].chars().next().map_or(1, |c| c.len_utf8());
        }
        return next;
    }
    snap_start_word(text, pos, max_scan.min(20))
}

fn snap_end_sentence(text: &str, pos: usize, max_scan: usize) -> usize {
    if pos >= text.len() {
        return text.len();
    }
    let hi = ceil_char_boundary(text, (pos + max_scan).min(text.len()));
    let slice = &text[pos..hi];
    if let Some(rel) = slice.find(['.', '!', '?', '\n']) {
        let ch_len = slice[rel..].chars().next().map_or(1, |c| c.len_utf8());
        return pos + rel + ch_len;
    }
    snap_end_word(text, pos, max_scan.min(20))
}

fn snap_start_word(text: &str, pos: usize, max_scan: usize) -> usize {
    if pos == 0 {
        return 0;
    }
    let lo = floor_char_boundary(text, pos.saturating_sub(max_scan));
    if let Some(rel) = text[lo..pos].rfind(char::is_whitespace) {
        return lo + rel + text[lo + rel..].chars().next().map_or(1, |c| c.len_utf8());
    }
    pos
}

fn snap_end_word(text: &str, pos: usize, max_scan: usize) -> usize {
    if pos >= text.len() {
        return text.len();
    }
    let hi = ceil_char_boundary(text, (pos + max_scan).min(text.len()));
    if let Some(rel) = text[pos..hi].find(char::is_whitespace) {
        return pos + rel;
    }
    pos
}

fn snap_start_chars(text: &str, pos: usize, max_scan: usize, chars: &str) -> usize {
    if pos == 0 {
        return 0;
    }
    let lo = floor_char_boundary(text, pos.saturating_sub(max_scan));
    if let Some(rel) = text[lo..pos].rfind(|c| chars.contains(c)) {
        return lo + rel + text[lo + rel..].chars().next().map_or(1, |c| c.len_utf8());
    }
    pos
}

fn snap_end_chars(text: &str, pos: usize, max_scan: usize, chars: &str) -> usize {
    if pos >= text.len() {
        return text.len();
    }
    let hi = ceil_char_boundary(text, (pos + max_scan).min(text.len()));
    if let Some(rel) = text[pos..hi].find(|c| chars.contains(c)) {
        return pos + rel;
    }
    pos
}

fn render_fragment(
    text: &str,
    win_start: usize,
    win_end: usize,
    matches: &[Span],
    cfg: &HighlightFieldConfig,
) -> String {
    let mut out = String::with_capacity(win_end - win_start + 32);
    let mut cursor = win_start;
    for m in matches {
        let s = m.start.max(win_start);
        let e = m.end.min(win_end);
        if s > cursor {
            push_escaped(&mut out, &text[cursor..s], cfg.html_escape);
        }
        out.push_str(&cfg.pre_tag);
        push_escaped(&mut out, &text[s..e], cfg.html_escape);
        out.push_str(&cfg.post_tag);
        cursor = e;
    }
    if cursor < win_end {
        push_escaped(&mut out, &text[cursor..win_end], cfg.html_escape);
    }
    out
}

fn push_escaped(out: &mut String, s: &str, html_escape: bool) {
    if !html_escape {
        out.push_str(s);
        return;
    }
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#x27;"),
            c => out.push(c),
        }
    }
}

fn floor_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

fn ceil_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx < s.len() && !s.is_char_boundary(idx) {
        idx += 1;
    }
    idx
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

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
    fn wildcard_backtracks_at_unicode_boundaries() {
        assert!(wildcard_matches("*é?月", "béé🚀月"));
        assert!(wildcard_matches("**?*?", "猫犬"));
        assert!(!wildcard_matches("??", "猫"));
        assert!(wildcard_matches("***", ""));
        assert!(!wildcard_matches("*月", "月曜"));
    }

    #[test]
    fn fragment_coverage_then_phrase_then_repetition() {
        let mut spec = HighlightSpec::default();
        for word in ["gross", "margin"] {
            spec.add_term("body", word.into());
        }
        spec.add_phrase("body", vec!["gross".into(), "margin".into()], 0, false);
        let weights = TermWeights::from([("gross".into(), 0.25), ("margin".into(), 0.25)]);
        spec.weights
            .set(BTreeMap::from([("body".into(), OnceLock::from(weights))]))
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
        assert!(best("margin and gross gross", "gross margin")
            .contains("<em>gross</em> <em>margin</em>"));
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
}

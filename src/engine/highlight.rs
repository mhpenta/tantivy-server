use std::borrow::Cow;
use std::collections::BTreeMap;

use serde_json::Value;

use tantivy::tokenizer::{TokenStream, Tokenizer};

use crate::engine::query::{HighlightPhrase, HighlightSpec};
use crate::engine::tokenizer::Uax29Tokenizer;
use crate::error::{AppError, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundaryScanner {
    None,
    Sentence,
    Word,
    Chars,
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

impl HighlightRequest {
    pub fn from_es_value(raw: &Value) -> Result<Self> {
        let obj = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid("highlight must be an object".into()))?;

        let style = obj
            .get("style")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        let default_pre = if style == "plain" { "" } else { "<em>" };
        let default_post = if style == "plain" { "" } else { "</em>" };

        let global_pre = extract_tag(obj.get("pre_tags"), default_pre);
        let global_post = extract_tag(obj.get("post_tags"), default_post);
        let global_frag_size = obj
            .get("fragment_size")
            .and_then(|v| v.as_u64())
            .unwrap_or(150)
            .clamp(1, 4000) as usize;
        let global_num_frags = obj
            .get("number_of_fragments")
            .and_then(|v| v.as_u64())
            .unwrap_or(3)
            .clamp(1, 20) as usize;
        let global_html_escape = obj
            .get("encoder")
            .and_then(|v| v.as_str())
            .map(|e| e.eq_ignore_ascii_case("html"))
            .unwrap_or(false);
        let global_type = obj.get("type").and_then(|v| v.as_str()).unwrap_or("");
        let global_scanner = parse_scanner(obj.get("boundary_scanner"), global_type)?;
        let global_max_scan = obj
            .get("boundary_max_scan")
            .and_then(|v| v.as_u64())
            .map(|v| v as usize)
            .unwrap_or(if global_scanner == BoundaryScanner::Sentence {
                global_frag_size
            } else {
                20
            });
        let global_boundary_chars = obj
            .get("boundary_chars")
            .and_then(|v| v.as_str())
            .unwrap_or(".,!? \t\n")
            .to_string();
        let global_max_offset = obj
            .get("max_analyzed_offset")
            .and_then(|v| v.as_u64())
            .unwrap_or(1_000_000) as usize;

        let fields_obj = obj
            .get("fields")
            .and_then(|v| v.as_object())
            .ok_or_else(|| AppError::Invalid("highlight requires 'fields' object".into()))?;

        let mut fields = BTreeMap::new();
        for (fname, fval) in fields_obj {
            let fobj = fval.as_object();
            let pre_tag = fobj
                .and_then(|o| o.get("pre_tags"))
                .map(|v| extract_tag(Some(v), &global_pre))
                .unwrap_or_else(|| global_pre.clone());
            let post_tag = fobj
                .and_then(|o| o.get("post_tags"))
                .map(|v| extract_tag(Some(v), &global_post))
                .unwrap_or_else(|| global_post.clone());
            let fragment_size = fobj
                .and_then(|o| o.get("fragment_size"))
                .and_then(|v| v.as_u64())
                .map(|v| v.clamp(1, 4000) as usize)
                .unwrap_or(global_frag_size);
            let number_of_fragments = fobj
                .and_then(|o| o.get("number_of_fragments"))
                .and_then(|v| v.as_u64())
                .map(|v| v.clamp(1, 20) as usize)
                .unwrap_or(global_num_frags);
            let boundary_scanner = match fobj.and_then(|o| o.get("boundary_scanner")) {
                Some(v) => parse_scanner(Some(v), global_type)?,
                None => global_scanner,
            };
            let boundary_max_scan = fobj
                .and_then(|o| o.get("boundary_max_scan"))
                .and_then(|v| v.as_u64())
                .map(|v| v as usize)
                .unwrap_or(global_max_scan);
            let boundary_chars = fobj
                .and_then(|o| o.get("boundary_chars"))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
                .unwrap_or_else(|| global_boundary_chars.clone());
            let max_analyzed_offset = fobj
                .and_then(|o| o.get("max_analyzed_offset"))
                .and_then(|v| v.as_u64())
                .map(|v| v as usize)
                .unwrap_or(global_max_offset);

            fields.insert(
                fname.clone(),
                HighlightFieldConfig {
                    pre_tag,
                    post_tag,
                    fragment_size,
                    number_of_fragments,
                    boundary_scanner,
                    boundary_max_scan,
                    boundary_chars,
                    html_escape: global_html_escape,
                    max_analyzed_offset,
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

fn extract_tag(v: Option<&Value>, default: &str) -> String {
    match v {
        Some(Value::Array(arr)) => arr
            .first()
            .and_then(|x| x.as_str())
            .unwrap_or(default)
            .to_string(),
        Some(Value::String(s)) => s.clone(),
        _ => default.to_string(),
    }
}

fn parse_scanner(v: Option<&Value>, hl_type: &str) -> Result<BoundaryScanner> {
    match v.and_then(|x| x.as_str()) {
        Some(s) => match s.to_ascii_lowercase().as_str() {
            "sentence" => Ok(BoundaryScanner::Sentence),
            "word" => Ok(BoundaryScanner::Word),
            "chars" => Ok(BoundaryScanner::Chars),
            other => Err(AppError::Invalid(format!(
                "unsupported boundary_scanner '{other}'"
            ))),
        },
        None => {
            if hl_type.eq_ignore_ascii_case("unified") {
                Ok(BoundaryScanner::Sentence)
            } else {
                Ok(BoundaryScanner::Word)
            }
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

#[derive(Debug, Clone)]
struct Span {
    start: usize,
    end: usize,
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
    let mut matches: Vec<Span> = Vec::new();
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
        let mut marked = vec![false; tokens.len()];

        // 1. Standalone terms, prefixes, and wildcards (e.g. from non-phrase clauses in a bool/OR query).
        if field_terms.is_some() || field_prefixes.is_some() || field_wildcards.is_some() {
            for (idx, tk) in tokens.iter().enumerate() {
                if is_matched_word(&tk.lower, field_terms, field_prefixes, field_wildcards) {
                    marked[idx] = true;
                }
            }
        }

        // 2. Ordered phrases (with optional slop / final prefix).
        for phrase in phrases {
            mark_phrase_matches(&tokens, phrase, &mut marked);
        }

        for (idx, is_hit) in marked.into_iter().enumerate() {
            if is_hit {
                matches.push(Span {
                    start: tokens[idx].start,
                    end: tokens[idx].end,
                });
            }
        }
    } else {
        // Fast streaming path when no phrase matchers exist for this field.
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
            if is_matched_word(&word, field_terms, field_prefixes, field_wildcards) {
                matches.push(Span {
                    start: t.offset_from,
                    end: t.offset_to,
                });
            }
        }
    }

    if matches.is_empty() {
        return Vec::new();
    }

    // Build non-overlapping candidate windows centered on match clusters, scored by match count.
    let mut windows: Vec<(usize, usize, usize)> = Vec::new(); // (start_byte, end_byte, score)
    let mut i = 0usize;
    while i < matches.len() {
        let anchor = &matches[i];
        let half = cfg.fragment_size / 2;
        let raw_start = floor_char_boundary(text, anchor.start.saturating_sub(half));
        let raw_end = ceil_char_boundary(text, (raw_start + cfg.fragment_size).min(text.len()));

        let (win_start, win_end) = snap_boundaries(text, raw_start, raw_end, cfg);

        // Count matches inside [win_start, win_end] and advance past covered matches.
        let mut count = 0usize;
        let mut j = i;
        while j < matches.len() && matches[j].start < win_end {
            if matches[j].start >= win_start && matches[j].end <= win_end {
                count += 1;
            }
            j += 1;
        }
        windows.push((win_start, win_end, count.max(1)));
        i = j.max(i + 1);
    }

    // Pick top N windows by match count (tie-break by document order), then sort selected in order.
    windows.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.0.cmp(&b.0)));
    windows.truncate(cfg.number_of_fragments);
    windows.sort_by_key(|w| w.0);

    let mut fragments = Vec::with_capacity(windows.len());
    for (ws, we, _) in windows {
        let frag = render_fragment(text, ws, we, &matches, cfg);
        let trimmed = frag.trim();
        if !trimmed.is_empty() {
            fragments.push(trimmed.to_string());
        }
    }
    fragments
}

fn mark_phrase_matches(tokens: &[TokSpan], phrase: &HighlightPhrase, marked: &mut [bool]) {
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
                for j in 0..m {
                    marked[start + j] = true;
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
            let mut found = None;
            for cand in (prev + 1)..=max_pos {
                if term_matches(&tokens[cand].lower, j) {
                    found = Some(cand);
                    break;
                }
            }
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
            for &p in &positions {
                marked[p] = true;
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
                        marked[p1] = true;
                        marked[p0] = true;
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
                let mut chosen = vec![usize::MAX; m];
                let mut used = vec![false; win_end - anchor];
                let mut ok = true;
                for j in 0..m {
                    let mut best = None;
                    for p in anchor..win_end {
                        if !used[p - anchor] && term_matches(&tokens[p].lower, j) {
                            best = Some(p);
                            break;
                        }
                    }
                    if let Some(p) = best {
                        chosen[j] = p;
                        used[p - anchor] = true;
                    } else {
                        ok = false;
                        break;
                    }
                }
                if ok {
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
                            marked[p] = true;
                        }
                    }
                }
            }
        }
    }
}

fn is_matched_word(
    word: &str,
    terms: Option<&std::collections::HashSet<String>>,
    prefixes: Option<&Vec<String>>,
    wildcards: Option<&Vec<String>>,
) -> bool {
    if let Some(ts) = terms {
        if ts.contains(word) {
            return true;
        }
    }
    if let Some(ps) = prefixes {
        if ps.iter().any(|p| word.starts_with(p.as_str())) {
            return true;
        }
    }
    if let Some(ws) = wildcards {
        if ws.iter().any(|pat| wildcard_matches(pat, word)) {
            return true;
        }
    }
    false
}

/// Glob wildcard matcher (`*` matches 0+ chars, `?` matches 1 char) for highlight spans.
fn wildcard_matches(mut pattern: &str, mut text: &str) -> bool {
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
            let start = snap_start_chars(text, raw_start, cfg.boundary_max_scan, &cfg.boundary_chars);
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
    if let Some(rel) = slice.rfind(|c| matches!(c, '.' | '!' | '?' | '\n')) {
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
    if let Some(rel) = slice.find(|c| matches!(c, '.' | '!' | '?' | '\n')) {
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
        if m.end <= win_start {
            continue;
        }
        if m.start >= win_end {
            break;
        }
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
    fn wildcard_backtracks_at_unicode_boundaries() {
        assert!(wildcard_matches("*é?月", "béé🚀月"));
        assert!(wildcard_matches("**?*?", "猫犬"));
        assert!(!wildcard_matches("??", "猫"));
        assert!(wildcard_matches("***", ""));
        assert!(!wildcard_matches("*月", "月曜"));
    }

    #[test]
    fn phrase_highlight_does_not_leak_stray_single_words() {
        let mut spec = HighlightSpec::default();
        spec.add_phrase("text_content", vec!["gross".into(), "margin".into()], 0, false);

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
        assert!(frag.contains("<mark>gross</mark> <mark>margin</mark>"), "frag={frag}");
        assert!(!frag.contains("Our <mark>gross</mark> revenue"), "stray gross highlighted: {frag}");
        assert!(!frag.contains("operating <mark>margin</mark>"), "stray margin highlighted: {frag}");
    }
}

//! Adjust highlight fragments to UTF-8, sentence, word or custom character boundaries.

use std::str::FromStr;

use super::HighlightFieldConfig;
use crate::error::{AppError, Result};

/// How the highlighter adjusts the edges of a fragment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundaryScanner {
    /// Keep the requested window aligned to UTF-8 boundaries.
    None,
    /// Look for sentence breaks.
    Sentence,
    /// Look for word boundaries.
    Word,
    /// Look for a delimiter in the field's configured boundary characters.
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

pub(super) fn snap_boundaries(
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
    let lo = text.floor_char_boundary(pos.saturating_sub(max_scan));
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
    let hi = text.ceil_char_boundary(pos.saturating_add(max_scan));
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
    let lo = text.floor_char_boundary(pos.saturating_sub(max_scan));
    if let Some(rel) = text[lo..pos].rfind(char::is_whitespace) {
        return lo + rel + text[lo + rel..].chars().next().map_or(1, |c| c.len_utf8());
    }
    pos
}

fn snap_end_word(text: &str, pos: usize, max_scan: usize) -> usize {
    if pos >= text.len() {
        return text.len();
    }
    let hi = text.ceil_char_boundary(pos.saturating_add(max_scan));
    if let Some(rel) = text[pos..hi].find(char::is_whitespace) {
        return pos + rel;
    }
    pos
}

fn snap_start_chars(text: &str, pos: usize, max_scan: usize, chars: &str) -> usize {
    if pos == 0 {
        return 0;
    }
    let lo = text.floor_char_boundary(pos.saturating_sub(max_scan));
    if let Some(rel) = text[lo..pos].rfind(|c| chars.contains(c)) {
        return lo + rel + text[lo + rel..].chars().next().map_or(1, |c| c.len_utf8());
    }
    pos
}

fn snap_end_chars(text: &str, pos: usize, max_scan: usize, chars: &str) -> usize {
    if pos >= text.len() {
        return text.len();
    }
    let hi = text.ceil_char_boundary(pos.saturating_add(max_scan));
    if let Some(rel) = text[pos..hi].find(|c| chars.contains(c)) {
        return pos + rel;
    }
    pos
}

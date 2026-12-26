//! Render selected byte ranges using the requested tags and escaping.

use super::{HighlightFieldConfig, Span};

pub(super) fn render_fragment(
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

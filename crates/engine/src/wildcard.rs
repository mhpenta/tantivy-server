//! Unicode glob matching for field selectors and highlight terms.

/// Glob wildcard matcher (`*` matches 0+ chars, `?` matches 1 char).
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

#[cfg(test)]
mod tests {
    use super::wildcard_matches;

    #[test]
    fn wildcard_backtracks_at_unicode_boundaries() {
        assert!(wildcard_matches("*é?月", "béé🚀月"));
        assert!(wildcard_matches("**?*?", "猫犬"));
        assert!(!wildcard_matches("??", "猫"));
        assert!(wildcard_matches("***", ""));
        assert!(!wildcard_matches("*月", "月曜"));
    }
}

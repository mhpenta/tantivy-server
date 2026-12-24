use tantivy::tokenizer::{Token, TokenStream, Tokenizer};
use unicode_segmentation::{UWordBoundIndices, UnicodeSegmentation};

/// Unicode UAX #29 word-boundary tokenizer matching Elasticsearch's `standard`
/// tokenizer.
///
/// Unlike Tantivy's `SimpleTokenizer` (which splits on every non-alphanumeric
/// character), UAX #29 preserves mid-word apostrophes (`don't`), formatted
/// numbers (`1,234.56`, `3.5`), identifiers with underscores (`foo_bar`), and
/// dotted abbreviations (`U.S`) while still splitting on hyphens (`10-X`),
/// punctuation, and whitespace, and splitting CJK ideographs individually.
#[derive(Clone, Default, Debug)]
pub struct Uax29Tokenizer;

const CLS_PLAIN: u8 = 0;
const CLS_ALNUM: u8 = 1;
const CLS_MID: u8 = 2;
const CLS_UNDER: u8 = 3;
const CLS_NON_ASCII: u8 = 4;

const BYTE_CLASS: [u8; 256] = {
    let mut table = [CLS_NON_ASCII; 256];
    let mut i = 0usize;
    while i < 128 {
        let b = i as u8;
        table[i] = if b.is_ascii_alphanumeric() {
            CLS_ALNUM
        } else if matches!(b, b'.' | b'\'' | b':' | b',' | b';') {
            CLS_MID
        } else if b == b'_' {
            CLS_UNDER
        } else {
            CLS_PLAIN
        };
        i += 1;
    }
    table
};

#[inline]
fn is_ascii_plain_boundary(b: u8) -> bool {
    BYTE_CLASS[b as usize] == CLS_PLAIN
}

/// ASCII boundary safe for ending a `unicode_segmentation` fallback slice when the
/// immediately following byte is also ASCII (`< 0x80`), guaranteeing identical word
/// boundaries to running UAX #29 on the full string.
#[inline]
fn is_ascii_resync_boundary(b: u8) -> bool {
    matches!(
        b,
        b' ' | b'\n' | b'\r' | b'\t' | b'(' | b')' | b'[' | b']' | b'{' | b'}' | b'/' | b'-'
    )
}

/// Fused UAX #29 + `RemoveLongFilter(256)` + `LowerCaser` tokenizer for the
/// `standard`, `verbatim`, and `english` analyzers. Avoids per-token virtual
/// filter hops and lowercases ASCII tokens inline during the single copy.
#[derive(Clone, Default, Debug)]
pub struct Uax29StandardTokenizer;

impl Tokenizer for Uax29StandardTokenizer {
    type TokenStream<'a> = Uax29TokenStream<'a, true>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        Uax29TokenStream {
            text,
            pos: 0,
            fallback: None,
            token: Token::default(),
            next_position: 0,
        }
    }
}

impl Tokenizer for Uax29Tokenizer {
    type TokenStream<'a> = Uax29TokenStream<'a, false>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        Uax29TokenStream {
            text,
            pos: 0,
            fallback: None,
            token: Token::default(),
            next_position: 0,
        }
    }
}

pub struct Uax29TokenStream<'a, const FUSED_STD: bool = false> {
    text: &'a str,
    pos: usize,
    fallback: Option<(usize, UWordBoundIndices<'a>)>,
    token: Token,
    next_position: usize,
}

impl<'a, const FUSED_STD: bool> Uax29TokenStream<'a, FUSED_STD> {
    #[inline]
    fn emit_ascii(&mut self, offset_from: usize, offset_to: usize) -> bool {
        let len = offset_to - offset_from;
        let position = self.next_position;
        self.next_position += 1;
        if FUSED_STD && len >= 256 {
            return false;
        }
        self.token.offset_from = offset_from;
        self.token.offset_to = offset_to;
        self.token.position = position;
        self.token.position_length = 1;
        self.token.text.clear();
        if FUSED_STD {
            // SAFETY: input slice is pure ASCII (`CLS_ALNUM`), and `to_ascii_lowercase`
            // preserves ASCII (valid UTF-8).
            let dst = unsafe { self.token.text.as_mut_vec() };
            dst.reserve(len);
            dst.extend(
                self.text.as_bytes()[offset_from..offset_to]
                    .iter()
                    .map(u8::to_ascii_lowercase),
            );
        } else {
            self.token.text.push_str(&self.text[offset_from..offset_to]);
        }
        true
    }

    #[inline]
    fn emit_general(
        token: &mut Token,
        next_position: &mut usize,
        text: &str,
        offset_from: usize,
        offset_to: usize,
    ) -> bool {
        let word = &text[offset_from..offset_to];
        let position = *next_position;
        *next_position += 1;
        if FUSED_STD && word.len() >= 256 {
            return false;
        }
        token.offset_from = offset_from;
        token.offset_to = offset_to;
        token.position = position;
        token.position_length = 1;
        token.text.clear();
        if FUSED_STD {
            if word.is_ascii() {
                // SAFETY: `word.is_ascii()` guarantees valid UTF-8 after ASCII lowercasing.
                let dst = unsafe { token.text.as_mut_vec() };
                dst.reserve(word.len());
                dst.extend(word.as_bytes().iter().map(u8::to_ascii_lowercase));
            } else {
                for ch in word.chars() {
                    for lc in ch.to_lowercase() {
                        token.text.push(lc);
                    }
                }
            }
        } else {
            token.text.push_str(word);
        }
        true
    }

    fn start_fallback(&mut self, span_start: usize) {
        let bytes = self.text.as_bytes();
        let len = bytes.len();
        let mut chunk_end = span_start + 1;
        while chunk_end < len {
            if is_ascii_resync_boundary(bytes[chunk_end])
                && (chunk_end + 1 == len || bytes[chunk_end + 1] < 0x80)
            {
                break;
            }
            chunk_end += 1;
        }
        self.pos = chunk_end;
        self.fallback = Some((
            span_start,
            self.text[span_start..chunk_end].split_word_bound_indices(),
        ));
    }
}

impl<'a, const FUSED_STD: bool> TokenStream for Uax29TokenStream<'a, FUSED_STD> {
    fn advance(&mut self) -> bool {
        let bytes = self.text.as_bytes();
        let len = bytes.len();

        loop {
            if let Some((base, ref mut iter)) = self.fallback {
                for (rel_from, word) in iter.by_ref() {
                    if !has_alphanumeric(word) {
                        continue;
                    }
                    let offset_from = base + rel_from;
                    if Self::emit_general(
                        &mut self.token,
                        &mut self.next_position,
                        self.text,
                        offset_from,
                        offset_from + word.len(),
                    ) {
                        return true;
                    }
                }
                self.fallback = None;
            }

            while self.pos < len && BYTE_CLASS[bytes[self.pos] as usize] == CLS_PLAIN {
                if self.pos + 1 < len && bytes[self.pos + 1] >= 0x80 {
                    break;
                }
                self.pos += 1;
            }
            if self.pos >= len {
                return false;
            }

            let cls = BYTE_CLASS[bytes[self.pos] as usize];
            if cls == CLS_ALNUM {
                let start = self.pos;
                let mut end = start + 1;
                while end < len && BYTE_CLASS[bytes[end] as usize] == CLS_ALNUM {
                    end += 1;
                }
                if end == len {
                    self.pos = len;
                    if self.emit_ascii(start, end) {
                        return true;
                    }
                    continue;
                }
                let next_cls = BYTE_CLASS[bytes[end] as usize];
                if next_cls == CLS_PLAIN {
                    self.pos = if end + 1 < len && bytes[end + 1] >= 0x80 {
                        end
                    } else {
                        end + 1
                    };
                    if self.emit_ascii(start, end) {
                        return true;
                    }
                    continue;
                }
                if next_cls == CLS_MID {
                    if end + 1 == len {
                        self.pos = len;
                        if self.emit_ascii(start, end) {
                            return true;
                        }
                        continue;
                    }
                    if is_ascii_plain_boundary(bytes[end + 1]) {
                        self.pos = if end + 2 < len && bytes[end + 2] >= 0x80 {
                            end + 1
                        } else {
                            end + 2
                        };
                        if self.emit_ascii(start, end) {
                            return true;
                        }
                        continue;
                    }
                }
                self.start_fallback(start);
            } else if cls == CLS_MID
                && (self.pos + 1 == len || is_ascii_plain_boundary(bytes[self.pos + 1]))
            {
                self.pos += 1;
            } else {
                let span_start = self.pos;
                self.start_fallback(span_start);
            }
        }
    }

    fn token(&self) -> &Token {
        &self.token
    }

    fn token_mut(&mut self) -> &mut Token {
        &mut self.token
    }
}

#[inline]
fn has_alphanumeric(s: &str) -> bool {
    // Fast path for ASCII spans (the common case for English text).
    if s.is_ascii() {
        return s.bytes().any(|b| b.is_ascii_alphanumeric());
    }
    s.chars().any(char::is_alphanumeric)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tantivy::tokenizer::{LowerCaser, RemoveLongFilter, TextAnalyzer};

    fn tokenize_raw(input: &str) -> Vec<(usize, usize, usize, String)> {
        let mut tok = Uax29Tokenizer;
        let mut stream = tok.token_stream(input);
        let mut out = Vec::new();
        while stream.advance() {
            let t = stream.token();
            out.push((t.position, t.offset_from, t.offset_to, t.text.clone()));
        }
        out
    }

    fn tokenize_verbatim(input: &str) -> Vec<String> {
        let mut analyzer = TextAnalyzer::builder(Uax29Tokenizer)
            .filter(RemoveLongFilter::limit(256))
            .filter(LowerCaser)
            .build();
        let mut stream = analyzer.token_stream(input);
        let mut out = Vec::new();
        while stream.advance() {
            out.push(stream.token().text.clone());
        }
        out
    }

    #[test]
    fn financial_and_es_standard_parity() {
        assert_eq!(
            tokenize_verbatim("Revenue grew 3.5% to $1,234.56 million in U.S. Form 10-X."),
            vec![
                "revenue", "grew", "3.5", "to", "1,234.56", "million", "in", "u.s", "form", "10",
                "x"
            ]
        );
        assert_eq!(
            tokenize_verbatim("Management doesn't expect non-GAAP foo_bar changes."),
            vec![
                "management",
                "doesn't",
                "expect",
                "non",
                "gaap",
                "foo_bar",
                "changes"
            ]
        );
        assert_eq!(
            tokenize_verbatim("S&P 500 ___ email user@example.com"),
            vec!["s", "p", "500", "email", "user", "example.com"]
        );
    }

    #[test]
    fn preserves_exact_byte_offsets_and_positions() {
        let input = "  $1,234.56 — don't! ";
        let tokens = tokenize_raw(input);
        assert_eq!(tokens.len(), 2);
        assert_eq!(tokens[0], (0, 3, 11, "1,234.56".to_string()));
        assert_eq!(&input[tokens[0].1..tokens[0].2], "1,234.56");
        assert_eq!(tokens[1], (1, 16, 21, "don't".to_string()));
        assert_eq!(&input[tokens[1].1..tokens[1].2], "don't");
    }

    #[test]
    fn handles_unicode_and_cjk() {
        assert_eq!(tokenize_verbatim("café naïve"), vec!["café", "naïve"]);
        assert_eq!(tokenize_verbatim("東京2026"), vec!["東", "京", "2026"]);
    }

    #[test]
    fn ascii_fast_path_matches_unicode_segmentation_exactly() {
        let cases = [
            "",
            "   \t\r\n  ",
            "hello world",
            "Revenue grew 3.5% to $1,234.56 million in U.S. Form 10-X.",
            "Management doesn't expect non-GAAP foo_bar changes; see note 1;2 and 12:30.",
            "a. b, c: d; e' f_ g_h _lead trail_ .. ,, '' :: ;;",
            "café naïve résumé — don’t \"quote\" 10-Q/A",
            "Hebrew א\"ב and א'ב and space \u{093E}after",
            "combining a\u{0301} b \u{0301}c emoji 🇺🇸👨‍👩‍👧‍👦 end",
            "{\"timestamp\":\"2026-11-14T12:37:33.759825-07:00\",\"severity\":\"INFO\",\"cik\":3521}",
            "東京2026年12月24日 (foo.bar) [baz_1] user@example.com/path?a=1&b=2",
        ];
        for input in cases {
            let expected: Vec<(usize, usize, usize, String)> = input
                .split_word_bound_indices()
                .filter(|(_, w)| has_alphanumeric(w))
                .enumerate()
                .map(|(pos, (from, w))| (pos, from, from + w.len(), w.to_owned()))
                .collect();
            assert_eq!(tokenize_raw(input), expected, "mismatch on: {input:?}");
        }
    }

    #[test]
    fn fused_standard_tokenizer_matches_filter_chain_exactly() {
        let len255 = "A".repeat(255);
        let len256 = "B".repeat(256);
        let len257 = "C".repeat(257);
        let long_case =
            format!("head {len255} {len256} {len257} TAIL CAFÉ İstanbul don't 1,234.56");
        let cases = [
            "Revenue grew 3.5% to $1,234.56 million in U.S. Form 10-X.",
            "CAFÉ NAÏVE 東京2026 foo_BAR don't",
            long_case.as_str(),
        ];
        let mut chain = TextAnalyzer::builder(Uax29Tokenizer)
            .filter(RemoveLongFilter::limit(256))
            .filter(LowerCaser)
            .build();
        let mut fused = Uax29StandardTokenizer;
        for input in cases {
            let mut expected = Vec::new();
            let mut s1 = chain.token_stream(input);
            while s1.advance() {
                let t = s1.token();
                expected.push((t.position, t.offset_from, t.offset_to, t.text.clone()));
            }
            let mut actual = Vec::new();
            let mut s2 = fused.token_stream(input);
            while s2.advance() {
                let t = s2.token();
                actual.push((t.position, t.offset_from, t.offset_to, t.text.clone()));
            }
            assert_eq!(actual, expected, "fused mismatch on: {input:?}");
        }
    }
}

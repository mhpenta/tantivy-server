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

impl Tokenizer for Uax29Tokenizer {
    type TokenStream<'a> = Uax29TokenStream<'a>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        Uax29TokenStream {
            iter: text.split_word_bound_indices(),
            token: Token::default(),
            next_position: 0,
        }
    }
}

pub struct Uax29TokenStream<'a> {
    iter: UWordBoundIndices<'a>,
    token: Token,
    next_position: usize,
}

impl<'a> TokenStream for Uax29TokenStream<'a> {
    fn advance(&mut self) -> bool {
        for (offset_from, word) in self.iter.by_ref() {
            if !has_alphanumeric(word) {
                continue;
            }
            self.token.offset_from = offset_from;
            self.token.offset_to = offset_from + word.len();
            self.token.position = self.next_position;
            self.token.position_length = 1;
            self.token.text.clear();
            self.token.text.push_str(word);
            self.next_position += 1;
            return true;
        }
        false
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
}

//! Tokenize query strings while preserving escapes and field, range and boost syntax.

use std::borrow::Cow;
use std::str::Chars;

use tantivy::Score;

use crate::error::{AppError, Result};

#[derive(Debug, Clone, PartialEq)]
pub(super) enum QsToken<'a> {
    LParen,
    RParen,
    GroupBoost(Score),
    And,
    Or,
    Not,
    Plus,
    Minus,
    FieldPrefix(Cow<'a, str>),
    Exists {
        boost: Option<Score>,
    },
    Phrase {
        text: String,
        slop: u32,
        boost: Option<Score>,
    },
    Range {
        lower_incl: bool,
        upper_incl: bool,
        lower: &'a str,
        upper: &'a str,
        boost: Option<Score>,
    },
    Term {
        text: Cow<'a, str>,
        has_unescaped_wildcard: bool,
        fuzziness: Option<u8>,
        boost: Option<Score>,
    },
}

pub(super) fn lex_qs(input: &str, phrase_slop: u32) -> Result<Vec<QsToken<'_>>> {
    let mut chars = input.chars();
    let mut tokens = Vec::new();

    while let Some(ch) = chars.clone().next() {
        match ch {
            c if c.is_whitespace() => {
                chars.next();
            }
            '(' | ')' | '!' => {
                chars.next();
                tokens.push(match ch {
                    '(' => QsToken::LParen,
                    ')' => QsToken::RParen,
                    _ => QsToken::Not,
                });
            }
            '&' if chars.as_str().starts_with("&&") => {
                chars.nth(1);
                tokens.push(QsToken::And);
            }
            '|' if chars.as_str().starts_with("||") => {
                chars.nth(1);
                tokens.push(QsToken::Or);
            }
            '+' | '-' => {
                chars.next();
                if chars
                    .clone()
                    .next()
                    .is_some_and(|c| !c.is_whitespace() && c != ')')
                {
                    tokens.push(if ch == '+' {
                        QsToken::Plus
                    } else {
                        QsToken::Minus
                    });
                }
            }
            '"' => tokens.push(lex_phrase(&mut chars, phrase_slop)?),
            '[' | '{' => tokens.push(lex_range(&mut chars, ch)?),
            ']' | '}' | '~' => {
                return Err(AppError::Invalid(format!(
                    "query_string syntax error: unexpected '{}'",
                    ch
                )));
            }
            '^' => {
                if matches!(tokens.last(), Some(QsToken::RParen)) {
                    if let Some(b) = lex_optional_boost(&mut chars)? {
                        tokens.push(QsToken::GroupBoost(b));
                        continue;
                    }
                }
                return Err(AppError::Invalid(
                    "query_string syntax error: unexpected '^'".into(),
                ));
            }
            ':' => {
                return Err(AppError::Invalid(
                    "query_string syntax error: unexpected ':' without field name".into(),
                ));
            }
            '/' if starts_regex(chars.as_str()) => {
                return Err(AppError::Invalid(
                    "query_string slash regex is unsupported, use OR or a wildcard, or quote literal slashes".into(),
                ));
            }
            _ => tokens.push(lex_term(&mut chars)?),
        }
    }
    Ok(tokens)
}

fn lex_phrase(chars: &mut Chars<'_>, phrase_slop: u32) -> Result<QsToken<'static>> {
    chars.next();
    let mut text = String::new();
    loop {
        let c = chars.next().ok_or_else(|| {
            AppError::Invalid("query_string syntax error: unterminated quoted phrase".into())
        })?;
        match c {
            '\\' => text.push(chars.next().ok_or_else(|| {
                AppError::Invalid(
                    "query_string syntax error: dangling escape in quoted phrase".into(),
                )
            })?),
            '"' => break,
            _ => text.push(c),
        }
    }
    let mut slop = phrase_slop;
    if chars.as_str().starts_with('~') {
        chars.next();
        let num_str = take_while(chars, |c| c.is_ascii_digit());
        if num_str.is_empty() {
            return Err(AppError::Invalid(
                "query_string syntax error: phrase proximity '~' requires a non-negative integer"
                    .into(),
            ));
        }
        slop = num_str
            .parse::<u32>()
            .ok()
            .filter(|&n| i32::try_from(n).is_ok())
            .ok_or_else(|| {
                AppError::Invalid(format!(
                    "query_string syntax error: invalid phrase slop '{num_str}'"
                ))
            })?;
    }
    let boost = lex_optional_boost(chars)?;
    if let Some(ch) = chars.clone().next().filter(|&c| !is_token_boundary(c)) {
        return Err(AppError::Invalid(format!(
            "query_string syntax error: unexpected character '{}' after quoted phrase",
            ch
        )));
    }
    Ok(QsToken::Phrase { text, slop, boost })
}

fn lex_range<'a>(chars: &mut Chars<'a>, ch: char) -> Result<QsToken<'a>> {
    let lower_incl = ch == '[';
    chars.next();
    let inner = take_while(chars, |c| c != ']' && c != '}');
    let Some(close_ch) = chars.next() else {
        return Err(AppError::Invalid(
            "query_string syntax error: unterminated range expression".into(),
        ));
    };
    let upper_incl = close_ch == ']';
    let (lower, upper) = split_range_bounds(inner).ok_or_else(|| {
        AppError::Invalid(format!(
            "query_string syntax error: invalid range '[{inner}]'; expected '[lower TO upper]'"
        ))
    })?;
    if chars.as_str().starts_with('~') {
        return Err(AppError::Invalid(
            "query_string syntax error: proximity '~' is not valid after bracket expression".into(),
        ));
    }
    let boost = lex_optional_boost(chars)?;
    if let Some(ch) = chars.clone().next().filter(|&c| !is_token_boundary(c)) {
        return Err(AppError::Invalid(format!(
            "query_string syntax error: unexpected character '{}' after range",
            ch
        )));
    }
    if lower == "*" && upper == "*" {
        return Ok(QsToken::Exists { boost });
    }
    Ok(QsToken::Range {
        lower_incl,
        upper_incl,
        lower,
        upper,
        boost,
    })
}

// Most terms are contiguous slices of the input. Only decoding an escape
// needs owned storage. Wildcard patterns retain their original escapes.
fn lex_term<'a>(chars: &mut Chars<'a>) -> Result<QsToken<'a>> {
    let start = chars.as_str();
    let mut decoded = None;
    let mut has_unescaped_wildcard = false;
    while let Some(c) = chars.clone().next() {
        if c == '\\' {
            let text = decoded
                .get_or_insert_with(|| start[..start.len() - chars.as_str().len()].to_owned());
            chars.next();
            text.push(chars.next().ok_or_else(|| {
                AppError::Invalid("query_string syntax error: dangling escape '\\'".into())
            })?);
        } else if is_token_boundary(c)
            || matches!(c, ':' | '"' | '[' | ']' | '{' | '}' | '~' | '^')
            || chars.as_str().starts_with("&&")
            || chars.as_str().starts_with("||")
        {
            break;
        } else {
            has_unescaped_wildcard |= matches!(c, '*' | '?');
            if let Some(text) = &mut decoded {
                text.push(c);
            }
            chars.next();
        }
    }
    let raw = &start[..start.len() - chars.as_str().len()];
    if chars.as_str().starts_with(':') {
        chars.next();
        return Ok(QsToken::FieldPrefix(
            decoded.map_or(Cow::Borrowed(raw), Cow::Owned),
        ));
    }
    let text = match (decoded, has_unescaped_wildcard) {
        (_, true) => Cow::Borrowed(raw),
        (Some(text), false) => Cow::Owned(text),
        (None, false) => match raw {
            "AND" => return Ok(QsToken::And),
            "OR" => return Ok(QsToken::Or),
            "NOT" => return Ok(QsToken::Not),
            _ => Cow::Borrowed(raw),
        },
    };

    let fuzziness = lex_fuzziness(chars)?;
    let boost = lex_optional_boost(chars)?;
    if let Some(ch) = chars.clone().next().filter(|&c| !is_token_boundary(c)) {
        return Err(AppError::Invalid(format!(
            "query_string syntax error: unexpected character '{}' after term '{text}'",
            ch
        )));
    }

    if has_unescaped_wildcard && text == "*" && fuzziness.is_none() {
        return Ok(QsToken::Exists { boost });
    }
    Ok(QsToken::Term {
        text,
        has_unescaped_wildcard,
        fuzziness,
        boost,
    })
}

fn lex_fuzziness(chars: &mut Chars<'_>) -> Result<Option<u8>> {
    if !chars.as_str().starts_with('~') {
        return Ok(None);
    }
    chars.next();
    let fstr = take_while(chars, |c| !is_token_boundary(c) && c != '^');
    if fstr.is_empty() {
        return Ok(Some(2));
    }
    let dist = fstr.parse::<u8>().map_err(|_| {
        AppError::Invalid(format!(
            "query_string syntax error: invalid fuzziness '~{fstr}'"
        ))
    })?;
    if dist > 2 {
        return Err(AppError::Invalid(format!(
            "query_string syntax error: fuzziness '~{dist}' exceeds maximum of 2"
        )));
    }
    Ok(Some(dist))
}

fn is_token_boundary(ch: char) -> bool {
    ch.is_whitespace() || matches!(ch, '(' | ')')
}

// Chars keeps the cursor on UTF-8 boundaries. Borrow the consumed slice for
// numeric suffixes and ranges instead of building temporary strings.
fn take_while<'a>(chars: &mut Chars<'a>, accept: impl Fn(char) -> bool) -> &'a str {
    let start = chars.as_str();
    while chars.clone().next().is_some_and(&accept) {
        chars.next();
    }
    &start[..start.len() - chars.as_str().len()]
}

fn lex_optional_boost(chars: &mut Chars<'_>) -> Result<Option<Score>> {
    if !chars.as_str().starts_with('^') {
        return Ok(None);
    }
    chars.next();
    let s = take_while(chars, |c| !is_token_boundary(c));
    if s.is_empty() {
        return Err(AppError::Invalid(
            "query_string syntax error: '^' requires a numeric boost".into(),
        ));
    }
    let b = s.parse::<Score>().map_err(|_| {
        AppError::Invalid(format!("query_string syntax error: invalid boost '^{s}'"))
    })?;
    if !b.is_finite() || b < 0.0 {
        return Err(AppError::Invalid(format!(
            "query_string syntax error: boost must be non-negative finite number, got '{s}'"
        )));
    }
    Ok(Some(b))
}

// A slash inside a token (10-Q/A), a quoted slash or an escaped slash
// is literal. Check the closing delimiter before lexing regex metacharacters.
fn starts_regex(input: &str) -> bool {
    let mut chars = input[1..].chars();
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => {
                chars.next();
            }
            '/' => {
                return chars
                    .next()
                    .is_none_or(|c| is_token_boundary(c) || matches!(c, '^' | '~'))
            }
            _ => {}
        }
    }
    false
}

fn split_range_bounds(inner: &str) -> Option<(&str, &str)> {
    let mut parts = inner.split_whitespace();
    let lower = parts.next()?;
    if parts.next()? != "TO" {
        return None;
    }
    let upper = parts.next()?;
    parts.next().is_none().then_some((lower, upper))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_words_and_wildcards_borrow_the_input_and_literals_decode_escapes() {
        use QsToken::{FieldPrefix, Term};
        let tokens = lex_qs(r"body:market risk\ factors 星\** AND\:", 0).unwrap();
        assert!(matches!(tokens.as_slice(), [
            FieldPrefix(Cow::Borrowed("body")),
            Term { text: Cow::Borrowed("market"), .. },
            Term { text: Cow::Owned(words), .. },
            Term { text: Cow::Borrowed(r"星\**"), has_unescaped_wildcard: true, .. },
            Term { text: Cow::Owned(literal), .. },
        ] if words == "risk factors" && literal == "AND:"));
    }

    #[test]
    fn unicode_escapes_and_suffixes_keep_character_boundaries() {
        use QsToken::*;
        assert_eq!(
            lex_qs(r#"+名:("café \"猫\""~2^1.5 OR 雪\ 山~1)^3 && [ä TO 月}"#, 0).unwrap(),
            vec![
                Plus,
                FieldPrefix("名".into()),
                LParen,
                Phrase {
                    text: "café \"猫\"".into(),
                    slop: 2,
                    boost: Some(1.5)
                },
                Or,
                Term {
                    text: "雪 山".into(),
                    has_unescaped_wildcard: false,
                    fuzziness: Some(1),
                    boost: None
                },
                RParen,
                GroupBoost(3.0),
                And,
                Range {
                    lower_incl: true,
                    upper_incl: false,
                    lower: "ä",
                    upper: "月",
                    boost: None
                },
            ]
        );
        for invalid in [
            "é\\",
            "\"月\\",
            "月^猫",
            "月~猫",
            "[ä TO 雪 extra]",
            "\"猫\"~",
        ] {
            assert!(lex_qs(invalid, 0).is_err(), "{invalid}");
        }
    }
}

//! Tokenize query strings while preserving escapes and field, range and boost syntax.

use tantivy::Score;

use crate::error::{AppError, Result};

#[derive(Debug, Clone, PartialEq)]
pub(super) enum QsToken {
    LParen,
    RParen,
    GroupBoost(Score),
    And,
    Or,
    Not,
    Plus,
    Minus,
    FieldPrefix(String),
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
        lower: String,
        upper: String,
        boost: Option<Score>,
    },
    Term {
        text: String,
        has_unescaped_wildcard: bool,
        fuzziness: Option<u8>,
        boost: Option<Score>,
    },
}

pub(super) fn lex_qs(input: &str, phrase_slop: u32) -> Result<Vec<QsToken>> {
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
            '"' => {
                chars.next();
                let mut text = String::new();
                let mut closed = false;
                while let Some(c) = chars.next() {
                    match c {
                        '\\' => text.push(chars.next().ok_or_else(|| {
                            AppError::Invalid(
                                "query_string syntax error: dangling escape in quoted phrase"
                                    .into(),
                            )
                        })?),
                        '"' => {
                            closed = true;
                            break;
                        }
                        _ => text.push(c),
                    }
                }
                if !closed {
                    return Err(AppError::Invalid(
                        "query_string syntax error: unterminated quoted phrase".into(),
                    ));
                }
                let mut slop = phrase_slop;
                if chars.as_str().starts_with('~') {
                    chars.next();
                    let num_str = take_while(&mut chars, |c| c.is_ascii_digit());
                    if num_str.is_empty() {
                        return Err(AppError::Invalid(
                            "query_string syntax error: phrase proximity '~' requires a non-negative integer".into(),
                        ));
                    }
                    slop = num_str.parse::<i32>().map_err(|_| {
                        AppError::Invalid(format!(
                            "query_string syntax error: invalid phrase slop '{num_str}'"
                        ))
                    })? as u32;
                }
                let boost = lex_optional_boost(&mut chars)?;
                if let Some(ch) = chars.clone().next().filter(|&c| !is_token_boundary(c)) {
                    return Err(AppError::Invalid(format!(
                        "query_string syntax error: unexpected character '{}' after quoted phrase",
                        ch
                    )));
                }
                tokens.push(QsToken::Phrase { text, slop, boost });
            }
            '[' | '{' => {
                let lower_incl = ch == '[';
                chars.next();
                let inner = take_while(&mut chars, |c| c != ']' && c != '}');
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
                let boost = lex_optional_boost(&mut chars)?;
                if let Some(ch) = chars.clone().next().filter(|&c| !is_token_boundary(c)) {
                    return Err(AppError::Invalid(format!(
                        "query_string syntax error: unexpected character '{}' after range",
                        ch
                    )));
                }
                if lower == "*" && upper == "*" {
                    tokens.push(QsToken::Exists { boost });
                    continue;
                }
                tokens.push(QsToken::Range {
                    lower_incl,
                    upper_incl,
                    lower,
                    upper,
                    boost,
                });
            }
            ']' | '}' => {
                return Err(AppError::Invalid(format!(
                    "query_string syntax error: unexpected '{}'",
                    ch
                )));
            }
            '~' => {
                return Err(AppError::Invalid(
                    "query_string syntax error: unexpected '~'".into(),
                ));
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
            _ => {
                let mut text = String::new();
                let raw_term = chars.as_str();
                let mut has_unescaped_wildcard = false;
                let mut has_escape = false;
                let mut is_field_prefix = false;
                while let Some(c) = chars.clone().next() {
                    if c == '\\' {
                        has_escape = true;
                        chars.next();
                        text.push(chars.next().ok_or_else(|| {
                            AppError::Invalid(
                                "query_string syntax error: dangling escape '\\'".into(),
                            )
                        })?);
                    } else if c == ':' {
                        chars.next();
                        is_field_prefix = true;
                        break;
                    } else if is_token_boundary(c)
                        || matches!(c, '"' | '[' | ']' | '{' | '}' | '~' | '^')
                        || chars.as_str().starts_with("&&")
                        || chars.as_str().starts_with("||")
                    {
                        break;
                    } else {
                        has_unescaped_wildcard |= matches!(c, '*' | '?');
                        text.push(c);
                        chars.next();
                    }
                }

                if is_field_prefix {
                    if text.is_empty() {
                        return Err(AppError::Invalid(
                            "query_string syntax error: empty field name before ':'".into(),
                        ));
                    }
                    tokens.push(QsToken::FieldPrefix(text));
                    continue;
                }

                if has_escape && has_unescaped_wildcard {
                    // Retain escapes for the wildcard compiler so a literal
                    // star in the same pattern as a real star stays literal.
                    text.clear();
                    text.push_str(&raw_term[..raw_term.len() - chars.as_str().len()]);
                }
                if !has_escape && !has_unescaped_wildcard {
                    match text.as_str() {
                        "AND" => {
                            tokens.push(QsToken::And);
                            continue;
                        }
                        "OR" => {
                            tokens.push(QsToken::Or);
                            continue;
                        }
                        "NOT" => {
                            tokens.push(QsToken::Not);
                            continue;
                        }
                        _ => {}
                    }
                }

                let mut fuzziness = None;
                if chars.as_str().starts_with('~') {
                    chars.next();
                    let fstr = take_while(&mut chars, |c| !is_token_boundary(c) && c != '^');
                    if fstr.is_empty() {
                        fuzziness = Some(2);
                    } else {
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
                        fuzziness = Some(dist);
                    }
                }

                let boost = lex_optional_boost(&mut chars)?;
                if let Some(ch) = chars.clone().next().filter(|&c| !is_token_boundary(c)) {
                    return Err(AppError::Invalid(format!(
                        "query_string syntax error: unexpected character '{}' after term '{text}'",
                        ch
                    )));
                }

                if has_unescaped_wildcard && text == "*" && fuzziness.is_none() {
                    tokens.push(QsToken::Exists { boost });
                    continue;
                }
                tokens.push(QsToken::Term {
                    text,
                    has_unescaped_wildcard,
                    fuzziness,
                    boost,
                });
            }
        }
    }

    Ok(tokens)
}

fn is_token_boundary(ch: char) -> bool {
    ch.is_whitespace() || matches!(ch, '(' | ')')
}

// Chars keeps the cursor on UTF-8 boundaries. Borrow the consumed slice for
// numeric suffixes and ranges instead of building temporary strings.
fn take_while<'a>(chars: &mut std::str::Chars<'a>, accept: impl Fn(char) -> bool) -> &'a str {
    let start = chars.as_str();
    while chars.clone().next().is_some_and(&accept) {
        chars.next();
    }
    &start[..start.len() - chars.as_str().len()]
}

fn lex_optional_boost(chars: &mut std::str::Chars<'_>) -> Result<Option<Score>> {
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

fn split_range_bounds(inner: &str) -> Option<(String, String)> {
    let mut parts = inner.split_whitespace();
    let lower = parts.next()?;
    if parts.next()? != "TO" {
        return None;
    }
    let upper = parts.next()?;
    parts
        .next()
        .is_none()
        .then(|| (lower.to_owned(), upper.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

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
                    lower: "ä".into(),
                    upper: "月".into(),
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

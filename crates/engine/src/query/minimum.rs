//! Parse absolute and percentage thresholds for Boolean and text queries.

use crate::error::{AppError, Result};
use serde_json::Value;

// Shift the decimal point two places for percent, then multiply from the
// least significant digit. Only the carry is needed for the rounded-down
// clause count, even for fractions too long to fit in an integer.
fn percentage_count(raw: &str, count: usize) -> Result<usize> {
    let invalid = || AppError::Invalid(format!("invalid percentage '{raw}%'"));
    let out_of_range = || {
        AppError::Invalid(format!(
            "minimum_should_match percentage out of range: '{raw}%'"
        ))
    };
    let (number, exponent) = match raw.split_once(['e', 'E']) {
        Some((number, exp)) => (number, exp.parse::<isize>().map_err(|_| invalid())?),
        None => (raw, 0),
    };
    let unsigned = number.strip_prefix(['+', '-']).unwrap_or(number);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let digits = whole.bytes().chain(fraction.bytes());
    if whole.is_empty() && fraction.is_empty() || !digits.clone().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    let Some(first) = digits.clone().position(|b| b != b'0') else {
        return Ok(0);
    };
    if number.starts_with('-') {
        return Err(out_of_range());
    }
    let places = (fraction.len() + 2)
        .checked_sub_signed(exponent)
        .ok_or_else(out_of_range)?;
    let significant = whole.len() + fraction.len() - first;
    if significant > places {
        // The only allowed value with a nonzero integer part is exactly 100%.
        let mut digits = digits.skip(first);
        return if significant == places + 1
            && digits.next() == Some(b'1')
            && digits.all(|d| d == b'0')
        {
            Ok(count)
        } else {
            Err(out_of_range())
        };
    }
    let mut carry = digits.rev().take(significant).fold(0u128, |carry, digit| {
        (u128::from(digit - b'0') * count as u128 + carry) / 10
    });
    // Leading fractional zeroes, including those implied by a negative exponent.
    for _ in significant..places {
        if carry == 0 {
            break;
        }
        carry /= 10;
    }
    Ok(carry as usize)
}

pub(super) fn parse_min_should_match(
    raw: Option<&Value>,
    clause_count: usize,
    has_must_or_filter: bool,
) -> Result<usize> {
    let Some(v) = raw else {
        return Ok(if has_must_or_filter || clause_count == 0 {
            0
        } else {
            1
        });
    };
    let required = match v {
        Value::Number(n) => n
            .as_i64()
            .ok_or_else(|| AppError::Invalid("minimum_should_match must be integer".into()))?,
        Value::String(s) => {
            let trimmed = s.trim();
            if let Some(pct) = trimmed.strip_suffix('%') {
                return percentage_count(pct, clause_count);
            }
            trimmed
                .parse()
                .map_err(|_| AppError::Invalid(format!("invalid minimum_should_match '{s}'")))?
        }
        _ => {
            return Err(AppError::Invalid(
                "minimum_should_match must be integer or string".into(),
            ))
        }
    };
    if required < 0 {
        return Err(AppError::Invalid(
            "negative minimum_should_match not supported".into(),
        ));
    }
    usize::try_from(required)
        .map_err(|_| AppError::Invalid("minimum_should_match is too large".into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn minimum_percentages_round_down_exactly() -> Result<()> {
        for clauses in [0, 3, 50, 100, 200, usize::MAX] {
            for pct in 0..=100u128 {
                let raw = json!(format!("{pct}%"));
                let expected = (clauses as u128 * pct / 100) as usize;
                assert_eq!(
                    parse_min_should_match(Some(&raw), clauses, false)?,
                    expected
                );
            }
        }
        for (pct, expected) in [
            ("29.5", 59),
            ("29.49999999999999999999", 58),
            (".5", 1),
            ("2.9e1", 58),
            ("000100.0", 200),
            ("1e-1000000", 0),
        ] {
            assert_eq!(percentage_count(pct, 200)?, expected, "{pct}%");
        }
        for pct in [
            "",
            ".",
            "NaN",
            "-1",
            "1.2.3",
            "1e3",
            "100.00000000000000001",
        ] {
            assert!(percentage_count(pct, 100).is_err(), "{pct}%");
        }
        Ok(())
    }
}

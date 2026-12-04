//! MySQL tokens paired with their byte offsets in the source SQL, so a
//! statement can be edited at token boundaries while every other byte,
//! string literals included, stays exactly as the client sent it.

use sqlparser::dialect::MySqlDialect;
use sqlparser::tokenizer::{Token, Tokenizer};

/// One token and the byte range it covers in the source SQL.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SpannedToken {
    pub token: Token,
    pub start: usize,
    pub end: usize,
}

impl SpannedToken {
    /// Whitespace and comments.
    pub fn is_trivia(&self) -> bool {
        matches!(self.token, Token::Whitespace(_))
    }
}

/// Tokenizes `query` with the MySQL dialect. `None` when the SQL cannot be
/// tokenized (for example an unterminated string literal).
pub(crate) fn tokenize(query: &str) -> Option<Vec<SpannedToken>> {
    let tokens = Tokenizer::new(&MySqlDialect {}, query)
        .tokenize_with_location()
        .ok()?;

    // Token locations are 1-based line and column, counted in chars.
    let mut line_starts = vec![0usize];
    line_starts.extend(query.match_indices('\n').map(|(i, _)| i + 1));
    let byte_offset = |line: u64, column: u64| -> usize {
        let start = line_starts[(line as usize).saturating_sub(1).min(line_starts.len() - 1)];
        query[start..]
            .char_indices()
            .nth((column as usize).saturating_sub(1))
            .map_or(query.len(), |(i, _)| start + i)
    };

    let starts: Vec<usize> = tokens
        .iter()
        .map(|t| byte_offset(t.location.line, t.location.column))
        .collect();
    Some(
        tokens
            .into_iter()
            .enumerate()
            .filter(|(_, t)| t.token != Token::EOF)
            .map(|(i, t)| SpannedToken {
                token: t.token,
                start: starts[i],
                end: starts.get(i + 1).copied().unwrap_or(query.len()),
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spans_cover_the_source_exactly() {
        let sql = "SELECT 'it''s', `a``b` -- note\nFROM t";
        let tokens = tokenize(sql).expect("tokens");
        let rebuilt: String = tokens.iter().map(|t| &sql[t.start..t.end]).collect();
        assert_eq!(rebuilt, sql);
        let comment = tokens
            .iter()
            .find(|t| sql[t.start..t.end].starts_with("--"))
            .expect("comment token");
        assert!(comment.is_trivia());
    }

    #[test]
    fn spans_are_byte_offsets_after_multibyte_text() {
        let sql = "SELECT 'é', ?";
        let tokens = tokenize(sql).expect("tokens");
        let placeholder = tokens
            .iter()
            .find(|t| matches!(&t.token, Token::Placeholder(p) if p == "?"))
            .expect("placeholder");
        assert_eq!(&sql[placeholder.start..placeholder.end], "?");
    }

    #[test]
    fn untokenizable_sql_is_rejected() {
        assert_eq!(tokenize("SELECT 'open"), None);
    }
}

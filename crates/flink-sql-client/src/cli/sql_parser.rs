//! Incremental statement splitting shared by the terminal and script runner.
use crate::{invalid, Result};

#[derive(Default)]
enum State {
    #[default]
    Sql,
    Quoted(char),
    LineComment,
    BlockComment,
    Hint,
}

#[derive(Default)]
pub struct SqlParser {
    buffer: String,
    state: State,
}

impl SqlParser {
    pub fn is_pending(&self) -> bool {
        !matches!(self.state, State::Sql | State::LineComment) || !self.buffer.trim().is_empty()
    }

    /// Supply a line including its newline, or a whole script. A statement
    /// can end part way through the line and another can start immediately.
    pub fn push_line(&mut self, line: &str) -> Vec<String> {
        let mut complete = Vec::new();
        let mut chars = line.chars().peekable();
        while let Some(ch) = chars.next() {
            match self.state {
                State::Sql => match ch {
                    ';' => {
                        if let Some(sql) = self.take_statement() {
                            complete.push(sql);
                        }
                    }
                    '\'' | '"' | '`' => {
                        self.buffer.push(ch);
                        self.state = State::Quoted(ch);
                    }
                    '-' if chars.peek() == Some(&'-') => {
                        chars.next();
                        self.buffer.push(' ');
                        self.state = State::LineComment;
                    }
                    '/' if chars.peek() == Some(&'*') => {
                        chars.next();
                        if chars.peek() == Some(&'+') {
                            self.buffer.push_str("/*");
                            self.state = State::Hint;
                        } else {
                            self.buffer.push(' ');
                            self.state = State::BlockComment;
                        }
                    }
                    _ => self.buffer.push(ch),
                },
                State::Quoted(delimiter) => {
                    self.buffer.push(ch);
                    if ch == delimiter {
                        if chars.peek() == Some(&delimiter) {
                            chars.next();
                            self.buffer.push(ch);
                        } else {
                            self.state = State::Sql;
                        }
                    }
                }
                State::LineComment => {
                    if matches!(ch, '\n' | '\r') {
                        self.state = State::Sql;
                        self.buffer.push(ch);
                    }
                }
                State::BlockComment | State::Hint => {
                    let hint = matches!(self.state, State::Hint);
                    if hint || ch == '\n' {
                        self.buffer.push(ch);
                    }
                    if ch == '*' && chars.peek() == Some(&'/') {
                        chars.next();
                        if hint {
                            self.buffer.push('/');
                        }
                        self.state = State::Sql;
                    }
                }
            }
        }
        if !self.is_pending() {
            self.buffer.clear();
        }
        complete
    }

    fn take_statement(&mut self) -> Option<String> {
        let sql = self.buffer.trim();
        let statement = (!sql.is_empty()).then(|| sql.to_owned());
        self.buffer.clear();
        statement
    }

    /// Batch input may omit the final semicolon, but must close quotes and
    /// block comments. An unfinished interactive line is never auto-submitted.
    pub fn finish(mut self) -> Result<Option<String>> {
        match self.state {
            State::Sql | State::LineComment => Ok(self.take_statement()),
            State::Quoted(_) => Err(invalid("Unterminated quoted string or identifier")),
            State::BlockComment | State::Hint => Err(invalid("Unterminated block comment")),
        }
    }
}

pub fn split_statements(script: &str) -> Result<Vec<String>> {
    let mut parser = SqlParser::default();
    let mut statements = parser.push_line(script);
    statements.extend(parser.finish()?);
    Ok(statements)
}

// Keep byte offsets so catalog rewrites can leave expression text, literal
// values and identifiers unchanged, including multi-byte UTF-8 characters.
#[derive(Clone, Copy)]
pub(super) struct Token<'a> {
    pub text: &'a str,
    pub start: usize,
}

impl Token<'_> {
    pub fn end(&self) -> usize {
        self.start + self.text.len()
    }

    pub fn is(&self, keyword: &str) -> bool {
        self.text.eq_ignore_ascii_case(keyword)
    }
}

pub(super) fn tokens(sql: &str) -> Vec<Token<'_>> {
    let mut input = sql.char_indices().peekable();
    let mut tokens = Vec::new();
    while let Some((start, ch)) = input.next() {
        if ch.is_whitespace() {
            continue;
        }
        if matches!(ch, '\'' | '"' | '`') {
            while let Some((_, next)) = input.next() {
                if next == ch && input.next_if(|&(_, c)| c == ch).is_none() {
                    break;
                }
            }
        } else if ch == '/' && sql[start..].starts_with("/*+") {
            while let Some((_, next)) = input.next() {
                if next == '*' && input.next_if(|&(_, c)| c == '/').is_some() {
                    break;
                }
            }
            continue;
        } else if word_char(ch) {
            while input.next_if(|&(_, c)| word_char(c)).is_some() {}
        }
        let end = input.peek().map_or(sql.len(), |&(i, _)| i);
        tokens.push(Token {
            text: &sql[start..end],
            start,
        });
    }
    tokens
}

fn word_char(ch: char) -> bool {
    ch.is_alphanumeric() || matches!(ch, '_' | '$')
}

pub(super) fn unquote(text: &str) -> Result<String> {
    let text = text.trim();
    match text.chars().next() {
        Some(q @ ('\'' | '"' | '`')) => {
            let inner = text[1..]
                .strip_suffix(q)
                .ok_or_else(|| invalid("Invalid quoted value"))?;
            let mut chars = inner.chars();
            let mut value = String::new();
            while let Some(ch) = chars.next() {
                if ch == q && chars.next() != Some(q) {
                    return Err(invalid("Unexpected text after quoted value"));
                }
                value.push(ch);
            }
            Ok(value)
        }
        Some(_) => Ok(text.into()),
        None => Err(invalid("Missing key or value")),
    }
}

pub(super) fn key(text: &str) -> Result<String> {
    let key = unquote(text)?;
    if key.is_empty() || key.contains(char::is_whitespace) {
        return Err(invalid("Expected a single configuration key"));
    }
    Ok(key)
}

pub(super) fn assignment(text: &str) -> Result<(String, String)> {
    let eq = tokens(text)
        .into_iter()
        .find(|token| token.is("="))
        .ok_or_else(|| invalid("Expected SET '<key>' = '<value>'"))?;
    Ok((key(&text[..eq.start])?, unquote(&text[eq.end()..])?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quoted_and_commented_terminators() {
        let mut parser = SqlParser::default();
        assert!(parser.push_line("-- skip ;\nSELECT/*;\n").is_empty());
        assert!(parser.is_pending());
        let statements = parser.push_line("*/ 'a'';b', \"c;\"\"d\", `e;``f`; -- ;\n;QUIT;");
        assert_eq!(
            statements,
            ["SELECT \n 'a'';b', \"c;\"\"d\", `e;``f`", "QUIT"]
        );
        assert!(!parser.is_pending());
        assert_eq!(
            split_statements("SELECT '/*;*/' -- x").unwrap(),
            ["SELECT '/*;*/'"]
        );
        assert_eq!(
            split_statements("SELECT/*+ x;y */1;").unwrap(),
            ["SELECT/*+ x;y */1"]
        );
        assert!(split_statements("SELECT 'abc;").is_err());
        assert!(split_statements("/* never closed").is_err());
    }

    #[test]
    fn quoted_assignment_and_equals_in_values() {
        assert_eq!(
            assignment("'k=x' = 'it''s;ok'").unwrap(),
            ("k=x".into(), "it's;ok".into())
        );
        assert_eq!(
            assignment("f.k = a=b").unwrap(),
            ("f.k".into(), "a=b".into())
        );
        assert!(assignment("x = 'y' z").is_err());
        assert!(assignment("x =").is_err());
        assert!(assignment("x").is_err());
    }
}

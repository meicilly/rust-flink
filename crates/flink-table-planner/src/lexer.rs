//! SQL tokens with one-based source positions.

use crate::invalid;
use rh_common_error::Result;
use std::{fmt, iter::Peekable, str::Chars};

macro_rules! keywords {
    ($($word:ident),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum Keyword { SystemTime, $($word),+ }

        impl Keyword {
            fn lookup(word: &str) -> Option<Self> {
                if word.eq_ignore_ascii_case("SYSTEM_TIME") {
                    return Some(Self::SystemTime);
                }
                match word {
                    $(s if s.eq_ignore_ascii_case(stringify!($word)) => Some(Self::$word),)+
                    _ => None,
                }
            }
        }
    };
}

keywords! {
    Create, Table, Select, From, Where, Group, By, As, And, Or, Not, Insert, Into, Values,
    With, Tumble, Interval, Second, Seconds, Minute, Minutes, Hour, Hours, Day, Days,
    True, False, Null, Sum, Count, Min, Max, Avg, Int, Integer, BigInt, Double, Float,
    Boolean, String, VarChar, Timestamp, Primary, Key, Enforced, Watermark, For,
    Join, Inner, Left, Right, Full, Outer, On, Between, Of, Millisecond, Milliseconds,
}

#[derive(Debug, Clone, PartialEq)]
pub enum TokenKind {
    Keyword(Keyword),
    Identifier(String),
    Integer(i64),
    Float(f64),
    String(String),
    Hint(String),
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    Plus,
    Minus,
    Star,
    Slash,
    Comma,
    LParen,
    RParen,
    Semicolon,
    Dot,
    Eof,
}

impl fmt::Display for TokenKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Keyword(Keyword::SystemTime) => f.write_str("SYSTEM_TIME"),
            Self::Keyword(k) => f.write_str(&format!("{k:?}").to_ascii_uppercase()),
            Self::Identifier(s) => write!(f, "identifier {s:?}"),
            Self::Integer(n) => write!(f, "{n}"),
            Self::Float(n) => write!(f, "{n}"),
            Self::String(_) => f.write_str("a string literal"),
            Self::Hint(_) => f.write_str("a SQL hint"),
            Self::Eq => f.write_str("'='"),
            Self::NotEq => f.write_str("'<>'"),
            Self::Lt => f.write_str("'<'"),
            Self::LtEq => f.write_str("'<='"),
            Self::Gt => f.write_str("'>'"),
            Self::GtEq => f.write_str("'>='"),
            Self::Plus => f.write_str("'+'"),
            Self::Minus => f.write_str("'-'"),
            Self::Star => f.write_str("'*'"),
            Self::Slash => f.write_str("'/'"),
            Self::Comma => f.write_str("','"),
            Self::LParen => f.write_str("'('"),
            Self::RParen => f.write_str("')'"),
            Self::Semicolon => f.write_str("';'"),
            Self::Dot => f.write_str("'.'"),
            Self::Eof => f.write_str("end of input"),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Token {
    pub kind: TokenKind,
    pub line: usize,
    pub column: usize,
}

pub struct Lexer<'a> {
    input: Peekable<Chars<'a>>,
    line: usize,
    column: usize,
}

impl<'a> Lexer<'a> {
    pub fn new(sql: &'a str) -> Self {
        Self {
            input: sql.chars().peekable(),
            line: 1,
            column: 1,
        }
    }

    fn bump(&mut self) -> Option<char> {
        let ch = self.input.next()?;
        if ch == '\n' {
            self.line += 1;
            self.column = 1;
        } else {
            self.column += 1;
        }
        Some(ch)
    }

    fn eat(&mut self, expected: char) -> bool {
        if self.input.peek() == Some(&expected) {
            self.bump();
            true
        } else {
            false
        }
    }

    fn consume_while(&mut self, buf: &mut String, predicate: impl Fn(char) -> bool) {
        while self.input.peek().is_some_and(|&ch| predicate(ch)) {
            buf.push(self.bump().unwrap());
        }
    }

    fn number(&mut self, first: char) -> Option<TokenKind> {
        let digit = |c: char| c.is_ascii_digit();
        let mut s = String::from(first);
        self.consume_while(&mut s, digit);
        let mut float = first == '.';
        if !float && self.eat('.') {
            float = true;
            s.push('.');
            self.consume_while(&mut s, digit);
        }
        if self.eat('e') || self.eat('E') {
            float = true;
            s.push('e');
            if self.eat('-') {
                s.push('-');
            } else {
                self.eat('+');
            }
            self.consume_while(&mut s, digit);
        }
        if float {
            s.parse::<f64>()
                .ok()
                .filter(|v| v.is_finite())
                .map(TokenKind::Float)
        } else {
            s.parse().ok().map(TokenKind::Integer)
        }
    }

    // SQL doubles a delimiter to include it in a literal or quoted identifier.
    fn quoted(&mut self, delimiter: char) -> Option<TokenKind> {
        let mut value = String::new();
        loop {
            let ch = self.bump()?;
            if ch == delimiter && !self.eat(delimiter) {
                return Some(if delimiter == '\'' {
                    TokenKind::String(value)
                } else {
                    TokenKind::Identifier(value)
                });
            }
            value.push(ch);
        }
    }

    /// Includes an EOF token so incomplete statements point to the end of input.
    pub fn tokenize(mut self) -> Result<Vec<Token>> {
        use TokenKind as T;
        let mut tokens = Vec::new();
        loop {
            let (line, column) = (self.line, self.column);
            let error = |msg: &str| invalid(format!("line {line}, column {column}: {msg}"));
            let kind = match self.bump() {
                None => T::Eof,
                Some(ch) if ch.is_whitespace() => continue,
                Some('-') if self.eat('-') => {
                    while self.input.peek().is_some_and(|&c| c != '\n') {
                        self.bump();
                    }
                    continue;
                }
                Some('/') if self.eat('*') => {
                    let hint = self.eat('+');
                    let mut body = String::new();
                    loop {
                        let ch = self
                            .bump()
                            .ok_or_else(|| error("unterminated block comment"))?;
                        if ch == '*' && self.eat('/') {
                            break;
                        }
                        if hint {
                            body.push(ch);
                        }
                    }
                    if !hint {
                        continue;
                    }
                    T::Hint(body)
                }
                Some(ch @ ('\'' | '"' | '`')) => self.quoted(ch).ok_or_else(|| {
                    error(if ch == '\'' {
                        "unterminated string"
                    } else {
                        "unterminated identifier"
                    })
                })?,
                Some(ch) if ch == '_' || ch.is_alphabetic() => {
                    let mut s = String::from(ch);
                    self.consume_while(&mut s, |c| c.is_alphanumeric() || matches!(c, '_' | '$'));
                    Keyword::lookup(&s)
                        .map(T::Keyword)
                        .unwrap_or(T::Identifier(s))
                }
                Some('.') if !self.input.peek().is_some_and(char::is_ascii_digit) => T::Dot,
                Some(ch @ ('0'..='9' | '.')) => self
                    .number(ch)
                    .ok_or_else(|| error("invalid or out-of-range number"))?,
                Some('=') => T::Eq,
                Some('!') if self.eat('=') => T::NotEq,
                Some('<') if self.eat('>') => T::NotEq,
                Some('<') if self.eat('=') => T::LtEq,
                Some('>') if self.eat('=') => T::GtEq,
                Some('<') => T::Lt,
                Some('>') => T::Gt,
                Some('+') => T::Plus,
                Some('-') => T::Minus,
                Some('*') => T::Star,
                Some('/') => T::Slash,
                Some(',') => T::Comma,
                Some('(') => T::LParen,
                Some(')') => T::RParen,
                Some(';') => T::Semicolon,
                Some(ch) => return Err(error(&format!("unexpected character {ch:?}"))),
            };
            let done = kind == T::Eof;
            tokens.push(Token { kind, line, column });
            if done {
                return Ok(tokens);
            }
        }
    }
}

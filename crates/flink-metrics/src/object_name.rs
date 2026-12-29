//! JMX ObjectNames have unordered key properties. Quoted commas belong to
//! values, and an escaped wildcard inside a quoted value is a literal.

use crate::Labels;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Serialize, Serializer};
use std::{collections::BTreeMap, fmt, str::FromStr};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ObjectName {
    domain: String,
    properties: Labels,
}

fn invalid() -> RhError {
    RhError::new(ErrorCode::Config, "invalid JMX ObjectName or pattern")
}

fn valid_key(key: &str) -> bool {
    !key.is_empty() && !key.contains([':', ',', '=', '"', '\n', '*', '?'])
}

impl ObjectName {
    pub fn new(domain: impl Into<String>, properties: Labels) -> Result<Self> {
        let domain = domain.into();
        if domain.is_empty()
            || domain.contains([':', '\n', '*', '?'])
            || properties.is_empty()
            || !properties.keys().all(|k| valid_key(k))
        {
            return Err(invalid());
        }
        Ok(Self { domain, properties })
    }

    pub fn domain(&self) -> &str {
        &self.domain
    }

    pub fn properties(&self) -> &Labels {
        &self.properties
    }

    pub fn matches(&self, pattern: &str) -> Result<bool> {
        Ok(NamePattern::parse(pattern)?.matches(self))
    }
}

impl fmt::Display for ObjectName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:", self.domain)?;
        for (index, (key, value)) in self.properties.iter().enumerate() {
            if index > 0 {
                write!(f, ",")?;
            }
            write!(f, "{key}=")?;
            if !value.contains([',', '=', ':', '*', '?', '"', '\n', '\\']) {
                write!(f, "{value}")?;
                continue;
            }
            write!(f, "\"")?;
            for ch in value.chars() {
                match ch {
                    '\n' => write!(f, "\\n")?,
                    '"' | '\\' | '*' | '?' => write!(f, "\\{ch}")?,
                    _ => write!(f, "{ch}")?,
                }
            }
            write!(f, "\"")?;
        }
        Ok(())
    }
}

impl Serialize for ObjectName {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl FromStr for ObjectName {
    type Err = RhError;

    fn from_str(raw: &str) -> Result<Self> {
        let pattern = NamePattern::parse(raw)?;
        if pattern.extra {
            return Err(invalid());
        }
        let properties = pattern
            .properties
            .into_iter()
            .map(|(key, glob)| Ok((key, glob.literal()?)))
            .collect::<Result<_>>()?;
        Self::new(pattern.domain.literal()?, properties)
    }
}

enum Token {
    Literal(char),
    Any,
    One,
}

impl From<char> for Token {
    fn from(ch: char) -> Self {
        match ch {
            '*' => Self::Any,
            '?' => Self::One,
            c => Self::Literal(c),
        }
    }
}

struct Glob(Vec<Token>);

impl Glob {
    fn literal(self) -> Result<String> {
        self.0
            .into_iter()
            .map(|t| match t {
                Token::Literal(c) => Ok(c),
                _ => Err(invalid()),
            })
            .collect()
    }

    fn take_value(raw: &str) -> Result<(Self, &str)> {
        let mut tokens = Vec::new();
        if let Some(rest) = raw.strip_prefix('"') {
            let mut chars = rest.chars();
            while let Some(c) = chars.next() {
                match c {
                    '"' => return Ok((Self(tokens), chars.as_str())),
                    '\n' => return Err(invalid()),
                    '\\' => tokens.push(Token::Literal(match chars.next() {
                        Some('n') => '\n',
                        Some(c @ ('"' | '\\' | '*' | '?')) => c,
                        _ => return Err(invalid()),
                    })),
                    _ => tokens.push(c.into()),
                }
            }
            return Err(invalid());
        }
        let (value, rest) = raw.split_at(raw.find(',').unwrap_or(raw.len()));
        if value.contains([':', '\n', '"', '=']) {
            return Err(invalid());
        }
        tokens.extend(value.chars().map(Token::from));
        Ok((Self(tokens), rest))
    }

    // Backtrack only to the last star. No recursion or exponential branching.
    fn matches(&self, text: &str) -> bool {
        let mut chars = text.chars();
        let mut index = 0;
        let mut retry = None;
        while let Some(ch) = chars.clone().next() {
            match self.0.get(index) {
                Some(Token::Any) => retry = Some((index + 1, chars.clone())),
                Some(Token::One) => {
                    chars.next();
                }
                Some(Token::Literal(c)) if *c == ch => {
                    chars.next();
                }
                _ => {
                    let Some((after_star, cursor)) = &mut retry else {
                        return false;
                    };
                    cursor.next();
                    chars = cursor.clone();
                    index = *after_star;
                    continue;
                }
            }
            index += 1;
        }
        self.0[index..].iter().all(|t| matches!(t, Token::Any))
    }
}

pub(crate) struct NamePattern {
    domain: Glob,
    properties: BTreeMap<String, Glob>,
    extra: bool,
}

impl NamePattern {
    pub fn parse(pattern: &str) -> Result<Self> {
        let (domain, mut rest) = pattern.split_once(':').ok_or_else(invalid)?;
        if domain.is_empty() || domain.contains('\n') {
            return Err(invalid());
        }
        let domain = Glob(domain.chars().map(Token::from).collect());
        let mut properties = BTreeMap::new();
        loop {
            if rest == "*" {
                return Ok(Self {
                    domain,
                    properties,
                    extra: true,
                });
            }
            let (key, raw) = rest.split_once('=').ok_or_else(invalid)?;
            let (value, tail) = Glob::take_value(raw)?;
            if !valid_key(key) || properties.insert(key.to_owned(), value).is_some() {
                return Err(invalid());
            }
            if tail.is_empty() {
                return Ok(Self {
                    domain,
                    properties,
                    extra: false,
                });
            }
            rest = tail.strip_prefix(',').ok_or_else(invalid)?;
        }
    }

    pub fn matches(&self, name: &ObjectName) -> bool {
        (self.extra || self.properties.len() == name.properties.len())
            && self.domain.matches(&name.domain)
            && self.properties.iter().all(|(key, pattern)| {
                name.properties
                    .get(key)
                    .is_some_and(|value| pattern.matches(value))
            })
    }
}

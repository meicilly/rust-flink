//! FROM clauses and query hints for streaming joins.

use super::*;
use crate::LookupHint;

impl JoinSelect {
    pub(super) fn is_simple(&self) -> bool {
        self.joins.is_empty() && self.from_alias.is_none() && self.hints.is_empty()
    }
}

impl Parser {
    pub(super) fn table_alias(&mut self) -> Result<Option<String>> {
        if self.eat(T::Keyword(K::As)) || matches!(self.peek(), T::Identifier(_)) {
            Ok(Some(self.identifier()?))
        } else {
            Ok(None)
        }
    }

    pub(super) fn joins(&mut self, hints: &mut Vec<LookupHint>) -> Result<Vec<Join>> {
        let mut joins = Vec::new();
        while let T::Keyword(K::Join | K::Inner | K::Left | K::Right | K::Full) = self.peek() {
            let join_type = match self.peek() {
                T::Keyword(K::Left) => JoinType::Left,
                T::Keyword(K::Right) => JoinType::Right,
                T::Keyword(K::Full) => JoinType::Full,
                _ => JoinType::Inner,
            };
            if self.peek() != &T::Keyword(K::Join) {
                self.pos += 1;
                if join_type != JoinType::Inner {
                    self.eat(T::Keyword(K::Outer));
                }
            }
            self.expect(T::Keyword(K::Join))?;
            hints.extend(self.lookup_hints()?);
            let right = self.object_name()?;
            let mut alias = self.table_alias()?;
            let as_of = if self.eat(T::Keyword(K::For)) {
                self.expect(T::Keyword(K::SystemTime))?;
                self.expect(T::Keyword(K::As))?;
                self.expect(T::Keyword(K::Of))?;
                let time = self.object_name()?;
                if alias.is_none() {
                    alias = self.table_alias()?;
                }
                Some(time)
            } else {
                None
            };
            self.expect(T::Keyword(K::On))?;
            joins.push(Join {
                join_type,
                right,
                alias,
                as_of,
                condition: self.expression()?,
            });
        }
        Ok(joins)
    }

    pub(super) fn lookup_hints(&mut self) -> Result<Vec<LookupHint>> {
        let mut hints = Vec::new();
        while let T::Hint(body) = self.peek() {
            let mut hint = Parser::new(body)?;
            loop {
                let name = hint.identifier()?;
                if !name.eq_ignore_ascii_case("LOOKUP") {
                    return Err(self.error(&format!("unsupported SQL hint {name}")));
                }
                hint.expect(T::LParen)?;
                let mut options = BTreeMap::new();
                loop {
                    let key = hint.string()?.to_ascii_lowercase();
                    hint.expect(T::Eq)?;
                    if options.insert(key.clone(), hint.string()?).is_some() {
                        return Err(self.error(&format!("duplicate LOOKUP option '{key}'")));
                    }
                    if !hint.eat(T::Comma) {
                        break;
                    }
                }
                hint.expect(T::RParen)?;
                hints.push(LookupHint::from_options(options).map_err(|e| self.error(&e.message))?);
                if !hint.eat(T::Comma) {
                    break;
                }
            }
            hint.expect(T::Eof)?;
            self.pos += 1;
        }
        Ok(hints)
    }
}

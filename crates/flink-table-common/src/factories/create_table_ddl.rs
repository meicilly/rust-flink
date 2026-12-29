//! Parser for the physical-column subset of CREATE TABLE used by the local API.
//! Consume quoted literals before interpreting separators, including inside WITH.
use super::invalid;
use crate::{CatalogTable, Column, LogicalType, Schema};
use rh_common_error::{Result, RhError};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTableDdl {
    pub table_path: String,
    pub is_temporary: bool,
    pub if_not_exists: bool,
    pub schema: Schema,
    pub options: BTreeMap<String, String>,
}

impl CreateTableDdl {
    pub fn into_catalog_table(self) -> CatalogTable {
        CatalogTable::new(self.schema, self.options)
    }

    pub(super) fn parse(sql: &str) -> Result<Self> {
        let mut parser = Parser {
            len: sql.len(),
            rest: sql.trim_start(),
        };
        parser.expect_keyword("CREATE")?;
        let is_temporary = parser.keyword("TEMPORARY");
        parser.expect_keyword("TABLE")?;
        let if_not_exists = parser.keyword("IF");
        if if_not_exists {
            parser.expect_keyword("NOT")?;
            parser.expect_keyword("EXISTS")?;
        }
        let table_path = parser.table_path()?;
        let schema = parser.schema()?;
        parser.expect_keyword("WITH")?;
        let options = parser.options()?;
        parser.take(';');
        if !parser.rest.is_empty() {
            return Err(parser.error("unexpected input after CREATE TABLE"));
        }
        Ok(Self {
            table_path,
            is_temporary,
            if_not_exists,
            schema,
            options,
        })
    }
}

struct Parser<'a> {
    len: usize,
    rest: &'a str,
}

impl<'a> Parser<'a> {
    fn error(&self, message: &str) -> RhError {
        invalid(format!(
            "CREATE TABLE at byte {}: {message}",
            self.len - self.rest.len()
        ))
    }

    fn take(&mut self, ch: char) -> bool {
        if let Some(rest) = self.rest.strip_prefix(ch) {
            self.rest = rest.trim_start();
            true
        } else {
            false
        }
    }

    fn expect(&mut self, ch: char) -> Result<()> {
        if !self.take(ch) {
            return Err(self.error(&format!("expected '{ch}'")));
        }
        Ok(())
    }

    fn word(&self) -> &'a str {
        let end = self
            .rest
            .find(|c: char| !c.is_alphanumeric() && c != '_' && c != '$')
            .unwrap_or(self.rest.len());
        &self.rest[..end]
    }

    fn keyword(&mut self, keyword: &str) -> bool {
        if !self.word().eq_ignore_ascii_case(keyword) {
            return false;
        }
        self.rest = self.rest[keyword.len()..].trim_start();
        true
    }

    fn expect_keyword(&mut self, keyword: &str) -> Result<()> {
        if !self.keyword(keyword) {
            return Err(self.error(&format!("expected {keyword}")));
        }
        Ok(())
    }

    fn quoted(&mut self, quote: char) -> Result<String> {
        let mut rest = self
            .rest
            .strip_prefix(quote)
            .ok_or_else(|| self.error("expected single-quoted WITH option key or value"))?;
        let mut value = String::new();
        loop {
            let (part, tail) = rest
                .split_once(quote)
                .ok_or_else(|| self.error("unterminated quoted literal or identifier"))?;
            value.push_str(part);
            if let Some(after_escape) = tail.strip_prefix(quote) {
                value.push(quote);
                rest = after_escape;
            } else {
                self.rest = tail.trim_start();
                return Ok(value);
            }
        }
    }

    fn identifier(&mut self) -> Result<String> {
        match self.rest.chars().next() {
            Some(quote @ ('`' | '"')) => {
                let name = self.quoted(quote)?;
                if name.trim().is_empty() {
                    return Err(self.error("empty identifier"));
                }
                Ok(name)
            }
            Some(c) if c.is_alphabetic() || c == '_' => {
                let word = self.word();
                self.rest = self.rest[word.len()..].trim_start();
                Ok(word.into())
            }
            _ => Err(self.error("expected identifier")),
        }
    }

    fn table_path(&mut self) -> Result<String> {
        let mut parts = Vec::new();
        loop {
            let part = self.identifier()?;
            // The Table API resolves one to three dot-separated components.
            if parts.len() == 3 || part.contains('.') || part.trim() != part {
                return Err(self.error("invalid table path"));
            }
            parts.push(part);
            if !self.take('.') {
                return Ok(parts.join("."));
            }
        }
    }

    fn schema(&mut self) -> Result<Schema> {
        self.expect('(')?;
        let mut columns = Vec::new();
        let mut names = BTreeSet::new();
        let mut key = Vec::new();
        loop {
            if self.keyword("PRIMARY") {
                self.expect_keyword("KEY")?;
                self.expect('(')?;
                loop {
                    let name = self.identifier()?;
                    if !names.contains(&name) || key.contains(&name) {
                        return Err(self
                            .error(&format!("unknown or duplicate primary key column '{name}'")));
                    }
                    key.push(name);
                    if !self.take(',') {
                        break;
                    }
                }
                self.expect(')')?;
                self.expect_keyword("NOT")?;
                self.expect_keyword("ENFORCED")?;
                break;
            }
            let name = self.identifier()?;
            if !names.insert(name.clone()) {
                return Err(self.error(&format!("duplicate column '{name}'")));
            }
            let mut column = Column::new(name, self.data_type()?);
            if self.keyword("NOT") {
                self.expect_keyword("NULL")?;
                column.nullable = false;
            }
            columns.push(column);
            if !self.take(',') {
                break;
            }
        }
        self.expect(')')?;
        for column in &mut columns {
            if key.contains(&column.name) {
                column.nullable = false;
            }
        }
        Ok(Schema::new(columns).with_primary_key(key))
    }

    fn number(&mut self) -> Result<u32> {
        let word = self.word();
        let value = word
            .parse()
            .map_err(|_| self.error("expected non-negative integer"))?;
        self.rest = self.rest[word.len()..].trim_start();
        Ok(value)
    }

    fn data_type(&mut self) -> Result<LogicalType> {
        use LogicalType as L;
        let name = self.word().to_ascii_uppercase();
        self.rest = self.rest[name.len()..].trim_start();
        let ty = match name.as_str() {
            "BOOLEAN" | "BOOL" => L::Boolean,
            "TINYINT" => L::TinyInt,
            "SMALLINT" => L::SmallInt,
            "INT" | "INTEGER" => L::Int,
            "BIGINT" => L::BigInt,
            "FLOAT" | "REAL" => L::Float,
            "DOUBLE" => {
                self.keyword("PRECISION");
                L::Double
            }
            "STRING" => L::VarChar,
            "BYTES" => L::VarBinary,
            "VARCHAR" | "CHAR" | "VARBINARY" | "BINARY" => {
                if self.take('(') {
                    if !(1..=i32::MAX as u32).contains(&self.number()?) {
                        return Err(self.error("invalid type length"));
                    }
                    self.expect(')')?;
                }
                if name.ends_with("CHAR") {
                    L::VarChar
                } else {
                    L::VarBinary
                }
            }
            "TIMESTAMP" => {
                let mut precision = 6;
                if self.take('(') {
                    precision = self.number()?;
                    self.expect(')')?;
                }
                if precision > 9 {
                    return Err(self.error("TIMESTAMP precision must be between 0 and 9"));
                }
                L::Timestamp {
                    precision: precision as u8,
                }
            }
            "DECIMAL" | "DEC" | "NUMERIC" => {
                let (mut precision, mut scale) = (10, 0);
                if self.take('(') {
                    precision = self.number()?;
                    if self.take(',') {
                        scale = self.number()?;
                    }
                    self.expect(')')?;
                }
                if !(1..=38).contains(&precision) || scale > precision {
                    return Err(self.error("invalid DECIMAL precision or scale"));
                }
                L::Decimal {
                    precision: precision as u8,
                    scale: scale as u8,
                }
            }
            _ => return Err(self.error(&format!("unsupported SQL type '{name}'"))),
        };
        Ok(ty)
    }

    fn options(&mut self) -> Result<BTreeMap<String, String>> {
        self.expect('(')?;
        let mut options = BTreeMap::new();
        loop {
            let key = self.quoted('\'')?;
            if key.trim().is_empty() {
                return Err(self.error("empty WITH option key"));
            }
            self.expect('=')?;
            let value = self.quoted('\'')?;
            if options.insert(key.clone(), value).is_some() {
                return Err(self.error(&format!("duplicate WITH option '{key}'")));
            }
            if !self.take(',') {
                break;
            }
        }
        self.expect(')')?;
        Ok(options)
    }
}

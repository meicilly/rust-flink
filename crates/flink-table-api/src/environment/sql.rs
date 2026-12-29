//! Single-statement SQL for the local, bounded Table API.
use super::{factories::wait_for_catalog, qualified, TableEnvironment};
use crate::{
    col, invalid, lit, Column, Expression, FieldValue as Value, LogicalType as Type, Result,
    RhError, RowData, Schema, Table, TableResult,
};
use std::collections::BTreeMap;

impl TableEnvironment {
    /// Read a snapshot and select the named columns in the requested order.
    /// Names are checked before opening a source. The source supplies full
    /// rows, so projection runs locally and preserves each row's kind.
    pub fn from_table_projected(&self, path: &str, columns: &[&str]) -> Result<Table> {
        if columns.is_empty() {
            return Err(invalid("projection must contain at least one column"));
        }
        let projection = columns.iter().copied().map(col).collect::<Vec<_>>();
        wait_for_catalog(self.read_table(path, &projection))?.select(projection)
    }

    /// Blocking counterpart of [Self::execute_sql_async] for local catalogs.
    pub fn execute_sql(&self, sql: &str) -> Result<TableResult> {
        wait_for_catalog(self.execute_sql_async(sql))
    }

    /// Execute a single catalog statement, table DDL, INSERT INTO or SELECT.
    /// DDL returns a single "OK" and inserts return the sink's affected-row count.
    ///
    /// SELECT and INSERT INTO ... SELECT filter before applying column aliases.
    /// WHERE supports comparisons, IS [NOT] NULL, AND and OR. To bound recursive
    /// parsing and evaluation, predicates allow up to 256 terms including groups.
    pub async fn execute_sql_async(&self, sql: &str) -> Result<TableResult> {
        let mut parser = Parser {
            len: sql.len(),
            rest: sql.trim_start(),
            predicate_terms: 0,
        };
        if parser.take("CREATE") {
            if parser.take("CATALOG") {
                let if_not_exists = parser.take("IF");
                if if_not_exists {
                    parser.expect("NOT")?;
                    parser.expect("EXISTS")?;
                }
                let name = parser.identifier()?;
                let options = parser.catalog_options()?;
                parser.finish()?;
                self.create_catalog_with_options(&name, &options, if_not_exists)?;
            } else {
                self.execute_create_table_sql_async(sql).await?;
            }
            return Ok(ddl_result());
        }
        if parser.take("DROP") {
            let catalog = parser.take("CATALOG");
            let temporary = !catalog && parser.take("TEMPORARY");
            if !catalog {
                parser.expect("TABLE")?;
            }
            let if_exists = parser.take("IF");
            if if_exists {
                parser.expect("EXISTS")?;
            }
            let path = if catalog {
                parser.identifier()?
            } else {
                parser.path()?
            };
            parser.finish()?;
            if catalog {
                self.drop_catalog(&path, if_exists)?;
            } else {
                self.drop_table_with_options(&path, temporary, if_exists)
                    .await?;
            }
            return Ok(ddl_result());
        }
        if parser.take("USE") {
            parser.expect("CATALOG")?;
            let name = parser.identifier()?;
            parser.finish()?;
            self.use_catalog(&name)?;
            return Ok(ddl_result());
        }
        if parser.take("SHOW") {
            parser.expect("CATALOGS")?;
            parser.finish()?;
            let rows = self
                .list_catalogs()
                .into_iter()
                .map(|name| RowData::insert(vec![Value::VarChar(name)]))
                .collect();
            return Ok(TableResult::new(
                Schema::new(vec![Column::new("catalog name", Type::VarChar).not_null()]),
                rows,
            ));
        }
        if parser.take("INSERT") {
            parser.expect("INTO")?;
            let target = self.resolve_path(&parser.path()?)?;
            let table = if parser.take("VALUES") {
                let schema = self.table_context(&target).await?.catalog_table.schema;
                let rows = parser.values(&schema)?;
                parser.finish()?;
                self.from_values(schema, rows)?
            } else {
                self.select_sql(parser).await?
            };
            return self.execute_insert(&qualified(&target), table).await;
        }
        Ok(self.select_sql(parser).await?.execute())
    }

    async fn select_sql(&self, mut parser: Parser<'_>) -> Result<Table> {
        parser.expect("SELECT")?;
        let projection = if parser.take("*") {
            Vec::new()
        } else {
            parser.list(|p| {
                let column = col(p.identifier()?);
                Ok(if p.take("AS") {
                    column.alias(p.identifier()?)
                } else {
                    column
                })
            })?
        };
        parser.expect("FROM")?;
        let source = parser.path()?;
        let predicate = parser
            .take("WHERE")
            .then(|| parser.predicate())
            .transpose()?;
        parser.finish()?;

        // Filter on the input schema, including columns absent from the output.
        let mut table = self.read_table(&source, &projection).await?;
        if let Some(predicate) = predicate {
            table = table.filter(predicate)?;
        }
        if !projection.is_empty() {
            table = table.select(projection)?;
        }
        Ok(table)
    }
}

fn ddl_result() -> TableResult {
    TableResult::new(
        Schema::new(vec![Column::new("result", Type::VarChar).not_null()]),
        vec![RowData::insert(vec![Value::VarChar("OK".into())])],
    )
}

struct Parser<'a> {
    len: usize,
    rest: &'a str,
    predicate_terms: usize,
}

fn word_char(c: char) -> bool {
    c.is_alphanumeric() || matches!(c, '_' | '$')
}

impl Parser<'_> {
    fn error(&self, message: &str) -> RhError {
        invalid(format!(
            "SQL at byte {}: {message}",
            self.len - self.rest.len()
        ))
    }

    // Match a complete keyword or a punctuation token, leaving quoted text intact.
    fn take(&mut self, token: &str) -> bool {
        let Some((head, rest)) = self.rest.split_at_checked(token.len()) else {
            return false;
        };
        if !head.eq_ignore_ascii_case(token)
            || (token.ends_with(word_char) && rest.starts_with(word_char))
        {
            return false;
        }
        self.rest = rest.trim_start();
        true
    }

    fn expect(&mut self, token: &str) -> Result<()> {
        if self.take(token) {
            Ok(())
        } else {
            Err(self.error(&format!("expected '{token}'")))
        }
    }

    fn finish(mut self) -> Result<()> {
        self.take(";");
        if !self.rest.is_empty() {
            return Err(self.error("unexpected input after statement"));
        }
        Ok(())
    }

    fn list<T>(&mut self, mut item: impl FnMut(&mut Self) -> Result<T>) -> Result<Vec<T>> {
        let mut items = vec![item(self)?];
        while self.take(",") {
            items.push(item(self)?);
        }
        Ok(items)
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
            if let Some(next) = tail.strip_prefix(quote) {
                value.push(quote);
                rest = next;
            } else {
                self.rest = tail.trim_start();
                return Ok(value);
            }
        }
    }

    fn catalog_options(&mut self) -> Result<BTreeMap<String, String>> {
        self.expect("WITH")?;
        self.expect("(")?;
        let mut options = BTreeMap::new();
        loop {
            let key = self.quoted('\'')?;
            if key.trim().is_empty() {
                return Err(self.error("empty WITH option key"));
            }
            self.expect("=")?;
            let value = self.quoted('\'')?;
            if options.insert(key.clone(), value).is_some() {
                return Err(self.error(&format!("duplicate WITH option '{key}'")));
            }
            if !self.take(",") {
                break;
            }
        }
        self.expect(")")?;
        Ok(options)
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
                let rest = self.rest.trim_start_matches(word_char);
                let name = &self.rest[..self.rest.len() - rest.len()];
                self.rest = rest.trim_start();
                Ok(name.into())
            }
            _ => Err(self.error("expected identifier")),
        }
    }

    fn path(&mut self) -> Result<String> {
        let mut parts = Vec::new();
        loop {
            let part = self.identifier()?;
            if parts.len() == 3 || part.contains('.') || part.trim() != part {
                return Err(self.error("invalid table path"));
            }
            parts.push(part);
            if !self.take(".") {
                return Ok(parts.join("."));
            }
        }
    }

    fn values(&mut self, schema: &Schema) -> Result<Vec<RowData>> {
        self.list(|p| {
            p.expect("(")?;
            let mut columns = schema.columns.iter();
            let fields = p.list(|p| {
                let ty = columns.next().map(|column| &column.data_type);
                p.literal(ty)?.ok_or_else(|| p.error("expected a literal"))
            })?;
            p.expect(")")?;
            Ok(RowData::insert(fields))
        })
    }

    fn literal(&mut self, ty: Option<&Type>) -> Result<Option<Value>> {
        let value = if self.take("NULL") {
            Value::Null
        } else if self.take("TRUE") {
            Value::Boolean(true)
        } else if self.take("FALSE") {
            Value::Boolean(false)
        } else if self.rest.starts_with('\'') {
            Value::VarChar(self.quoted('\'')?)
        } else if self
            .rest
            .starts_with(|c: char| c.is_ascii_digit() || matches!(c, '+' | '-' | '.'))
        {
            self.number(ty)?
        } else {
            return Ok(None);
        };
        Ok(Some(value))
    }

    fn number(&mut self, ty: Option<&Type>) -> Result<Value> {
        let rest = self.rest.trim_start_matches(|c: char| {
            c.is_ascii_digit() || matches!(c, '+' | '-' | '.' | 'e' | 'E')
        });
        let text = &self.rest[..self.rest.len() - rest.len()];
        // VALUES uses the destination width. Keep integer comparisons exact.
        let ty = match ty {
            Some(ty) => ty,
            None if text.contains(['.', 'e', 'E']) => &Type::Double,
            None => &Type::BigInt,
        };
        let value = match ty {
            Type::TinyInt => text.parse().ok().map(Value::TinyInt),
            Type::SmallInt => text.parse().ok().map(Value::SmallInt),
            Type::Int => text.parse().ok().map(Value::Int),
            Type::BigInt => text.parse().ok().map(Value::BigInt),
            Type::Float => text
                .parse::<f32>()
                .ok()
                .filter(|v| v.is_finite())
                .map(Value::Float),
            Type::Double => text
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite())
                .map(Value::Double),
            _ => None,
        }
        .ok_or_else(|| self.error(&format!("invalid {ty:?} literal '{text}'")))?;
        self.rest = rest.trim_start();
        Ok(value)
    }

    fn operand(&mut self) -> Result<Expression> {
        match self.literal(None)? {
            Some(value) => Ok(lit(value)),
            None => self.identifier().map(col),
        }
    }

    fn predicate(&mut self) -> Result<Expression> {
        let mut expr = self.conjunction()?;
        while self.take("OR") {
            expr = expr.or(self.conjunction()?);
        }
        Ok(expr)
    }

    fn conjunction(&mut self) -> Result<Expression> {
        let mut expr = self.comparison()?;
        while self.take("AND") {
            expr = expr.and(self.comparison()?);
        }
        Ok(expr)
    }

    fn comparison(&mut self) -> Result<Expression> {
        // Both nested groups and long AND/OR chains feed recursive expression binding.
        self.predicate_terms += 1;
        if self.predicate_terms > 256 {
            return Err(self.error("WHERE predicate too complex"));
        }
        if self.take("(") {
            let expr = self.predicate()?;
            self.expect(")")?;
            return Ok(expr);
        }
        let left = self.operand()?;
        Ok(if self.take("IS") {
            let negated = self.take("NOT");
            self.expect("NULL")?;
            if negated {
                left.is_not_null()
            } else {
                left.is_null()
            }
        } else if self.take("=") {
            left.eq(self.operand()?)
        } else if self.take("<>") || self.take("!=") {
            left.neq(self.operand()?)
        } else if self.take("<=") {
            left.lte(self.operand()?)
        } else if self.take(">=") {
            left.gte(self.operand()?)
        } else if self.take("<") {
            left.lt(self.operand()?)
        } else if self.take(">") {
            left.gt(self.operand()?)
        } else {
            left
        })
    }
}

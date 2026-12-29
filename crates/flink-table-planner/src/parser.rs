//! Recursive-descent parser for a single Flink SQL statement.

use crate::{
    ast::*,
    invalid,
    lexer::{Keyword as K, Lexer, Token, TokenKind as T},
};
use flink_table_common::{Column, FieldValue, LogicalType, Schema};
use rh_common_error::{Result, RhError};
use std::collections::BTreeMap;

mod join;

pub fn parse_sql(sql: &str) -> Result<Statement> {
    Parser::new(sql)?.parse()
}

pub struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    pub fn new(sql: &str) -> Result<Self> {
        Ok(Self {
            tokens: Lexer::new(sql).tokenize()?,
            pos: 0,
        })
    }

    fn peek(&self) -> &T {
        &self.tokens[self.pos].kind
    }

    fn error(&self, message: &str) -> RhError {
        let Token { line, column, kind } = &self.tokens[self.pos];
        invalid(format!(
            "line {line}, column {column}: {message}, found {kind}"
        ))
    }

    fn eat(&mut self, kind: T) -> bool {
        if self.peek() == &kind {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, kind: T) -> Result<()> {
        if self.peek() != &kind {
            return Err(self.error(&format!("expected {kind}")));
        }
        self.pos += 1;
        Ok(())
    }

    fn identifier(&mut self) -> Result<String> {
        match self.peek().clone() {
            T::Identifier(name) if !name.is_empty() => {
                self.pos += 1;
                Ok(name)
            }
            _ => Err(self.error("expected identifier")),
        }
    }

    fn object_name(&mut self) -> Result<ObjectName> {
        let mut name = self.identifier()?;
        let mut qualifiers = Vec::new();
        while self.peek() == &T::Dot && self.tokens[self.pos + 1].kind != T::Star {
            self.pos += 1;
            qualifiers.push(name);
            name = self.identifier()?;
        }
        Ok(ObjectName { qualifiers, name })
    }

    fn string(&mut self) -> Result<String> {
        if let T::String(val) = self.peek().clone() {
            self.pos += 1;
            Ok(val)
        } else {
            Err(self.error("expected string literal"))
        }
    }

    fn list<TItem>(&mut self, item: fn(&mut Self) -> Result<TItem>) -> Result<Vec<TItem>> {
        let mut items = vec![item(self)?];
        while self.eat(T::Comma) {
            items.push(item(self)?);
        }
        Ok(items)
    }

    pub fn parse(mut self) -> Result<Statement> {
        let statement = match self.peek() {
            T::Keyword(K::Create) => self.create_table()?,
            T::Keyword(K::Select) => {
                let query = self.select()?;
                if query.is_simple() {
                    Statement::Select(query.select)
                } else {
                    Statement::JoinSelect(Box::new(query))
                }
            }
            T::Keyword(K::Insert) => self.insert()?,
            _ => return Err(self.error("expected CREATE, SELECT or INSERT")),
        };
        self.eat(T::Semicolon);
        self.expect(T::Eof)?;
        Ok(statement)
    }

    fn create_table(&mut self) -> Result<Statement> {
        self.expect(T::Keyword(K::Create))?;
        self.expect(T::Keyword(K::Table))?;
        let name = self.object_name()?;
        self.expect(T::LParen)?;
        let mut options = BTreeMap::new();
        let schema = self.table_schema(&mut options)?;
        self.expect(T::RParen)?;
        if self.eat(T::Keyword(K::With)) {
            self.expect(T::LParen)?;
            loop {
                let key = self.string()?;
                self.expect(T::Eq)?;
                let value = self.string()?;
                if options.insert(key.clone(), value).is_some() {
                    return Err(self.error(&format!("duplicate option {key:?}")));
                }
                if !self.eat(T::Comma) {
                    break;
                }
            }
            self.expect(T::RParen)?;
        }
        Ok(Statement::CreateTable {
            name,
            schema,
            options,
        })
    }

    fn table_schema(&mut self, options: &mut BTreeMap<String, String>) -> Result<Schema> {
        let mut schema = Schema::new(Vec::new());
        loop {
            if self.eat(T::Keyword(K::Primary)) {
                if !schema.primary_key.is_empty() {
                    return Err(self.error("duplicate PRIMARY KEY"));
                }
                self.expect(T::Keyword(K::Key))?;
                self.expect(T::LParen)?;
                schema.primary_key = self.list(Self::identifier)?;
                self.expect(T::RParen)?;
                self.expect(T::Keyword(K::Not))?;
                self.expect(T::Keyword(K::Enforced))?;
            } else if self.eat(T::Keyword(K::Watermark)) {
                self.expect(T::Keyword(K::For))?;
                let col = self.identifier()?;
                if schema.watermark_column.replace(col.clone()).is_some() {
                    return Err(self.error("duplicate WATERMARK"));
                }
                self.expect(T::Keyword(K::As))?;
                if self.identifier()? != col {
                    return Err(self.error("WATERMARK must reference its own time column"));
                }
                // The shared Schema records the rowtime column, not the generator.
                if self.eat(T::Minus) && self.interval_ms()? < 0 {
                    return Err(self.error("negative WATERMARK delay"));
                }
            } else {
                let col = self.identifier()?;
                if schema.index_of(&col).is_some() {
                    return Err(self.error(&format!("duplicate column {col}")));
                }
                let column = if self.eat(T::Keyword(K::As)) {
                    if !self.identifier()?.eq_ignore_ascii_case("PROCTIME") {
                        return Err(self.error("expected PROCTIME()"));
                    }
                    self.expect(T::LParen)?;
                    self.expect(T::RParen)?;
                    if options
                        .insert("proctime-column".into(), col.clone())
                        .is_some()
                    {
                        return Err(self.error("duplicate PROCTIME column"));
                    }
                    Column::new(col, LogicalType::Timestamp { precision: 3 }).not_null()
                } else {
                    let mut column = Column::new(col, self.data_type()?);
                    if self.eat(T::Keyword(K::Not)) {
                        self.expect(T::Keyword(K::Null))?;
                        column.nullable = false;
                    }
                    column
                };
                schema.columns.push(column);
            }
            if !self.eat(T::Comma) {
                break;
            }
        }
        for (i, key) in schema.primary_key.iter().enumerate() {
            let Some(index) = schema.index_of(key) else {
                return Err(self.error(&format!("unknown PRIMARY KEY column {key}")));
            };
            if schema.primary_key[..i].contains(key) {
                return Err(self.error(&format!("duplicate PRIMARY KEY column {key}")));
            }
            schema.columns[index].nullable = false;
        }
        if let Some(col) = &schema.watermark_column {
            let timestamp = schema.index_of(col).is_some_and(|i| {
                matches!(schema.columns[i].data_type, LogicalType::Timestamp { .. })
            });
            if !timestamp || options.get("proctime-column") == Some(col) {
                return Err(self.error("WATERMARK requires an event-time TIMESTAMP column"));
            }
        }
        Ok(schema)
    }

    fn data_type(&mut self) -> Result<LogicalType> {
        use LogicalType as L;
        let ty = match self.peek() {
            T::Keyword(K::Int | K::Integer) => L::Int,
            T::Keyword(K::BigInt) => L::BigInt,
            T::Keyword(K::Double) => L::Double,
            T::Keyword(K::Float) => L::Float,
            T::Keyword(K::Boolean) => L::Boolean,
            T::Keyword(K::String | K::VarChar) => L::VarChar,
            T::Keyword(K::Timestamp) => L::Timestamp { precision: 6 },
            _ => return Err(self.error("expected SQL type")),
        };
        let accepts_size = matches!(self.peek(), T::Keyword(K::VarChar | K::Timestamp));
        self.pos += 1;
        if accepts_size && self.eat(T::LParen) {
            let ty = match (&ty, self.peek()) {
                (L::Timestamp { .. }, T::Integer(p @ 0..=9)) => L::Timestamp {
                    precision: *p as u8,
                },
                (L::VarChar, T::Integer(1..=2147483647)) => L::VarChar,
                _ => return Err(self.error("invalid type length or precision")),
            };
            self.pos += 1;
            self.expect(T::RParen)?;
            return Ok(ty);
        }
        Ok(ty)
    }

    fn insert(&mut self) -> Result<Statement> {
        self.expect(T::Keyword(K::Insert))?;
        self.expect(T::Keyword(K::Into))?;
        let target_table = self.object_name()?;
        let source = if self.eat(T::Keyword(K::Values)) {
            InsertSource::Values(self.list(|p| {
                p.expect(T::LParen)?;
                let row = p.list(Self::expression)?;
                p.expect(T::RParen)?;
                Ok(row)
            })?)
        } else {
            let query = self.select()?;
            if query.is_simple() {
                InsertSource::Select(query.select)
            } else {
                InsertSource::JoinSelect(Box::new(query))
            }
        };
        Ok(Statement::Insert {
            target_table,
            source,
        })
    }

    fn select(&mut self) -> Result<JoinSelect> {
        self.expect(T::Keyword(K::Select))?;
        let mut hints = self.lookup_hints()?;
        let items = self.list(|p| {
            let expr = if p.eat(T::Star) {
                Expr::Wildcard
            } else {
                match p.expression()? {
                    Expr::Column(name) if p.eat(T::Dot) => {
                        p.expect(T::Star)?;
                        Expr::QualifiedWildcard(name)
                    }
                    expr => expr,
                }
            };
            let alias = if p.eat(T::Keyword(K::As)) {
                if matches!(expr, Expr::Wildcard | Expr::QualifiedWildcard(_)) {
                    return Err(p.error("cannot alias *"));
                }
                Some(p.identifier()?)
            } else {
                None
            };
            Ok(SelectItem { expr, alias })
        })?;
        self.expect(T::Keyword(K::From))?;
        let from = self.object_name()?;
        let from_alias = self.table_alias()?;
        let joins = self.joins(&mut hints)?;
        let selection = if self.eat(T::Keyword(K::Where)) {
            Some(self.expression()?)
        } else {
            None
        };
        let group_by = if self.eat(T::Keyword(K::Group)) {
            self.expect(T::Keyword(K::By))?;
            self.list(Self::expression)?
        } else {
            Vec::new()
        };
        Ok(JoinSelect {
            select: Select {
                items,
                from,
                selection,
                group_by,
            },
            from_alias,
            joins,
            hints,
        })
    }

    fn expression(&mut self) -> Result<Expr> {
        self.expr(0, 0)
    }

    fn infix(&self) -> Option<(BinaryOp, u8)> {
        use BinaryOp as B;
        Some(match self.peek() {
            T::Keyword(K::Or) => (B::Or, 1),
            T::Keyword(K::And) => (B::And, 2),
            // NOT binds at 3, below comparisons and above AND.
            T::Eq => (B::Eq, 4),
            T::NotEq => (B::NotEq, 4),
            T::Lt => (B::Lt, 4),
            T::LtEq => (B::LtEq, 4),
            T::Gt => (B::Gt, 4),
            T::GtEq => (B::GtEq, 4),
            T::Plus => (B::Add, 5),
            T::Minus => (B::Subtract, 5),
            T::Star => (B::Multiply, 6),
            T::Slash => (B::Divide, 6),
            _ => return None,
        })
    }

    fn expr(&mut self, min_precedence: u8, mut depth: usize) -> Result<Expr> {
        if depth >= 128 {
            return Err(self.error("expression nested too deeply"));
        }
        let mut left = self.primary(depth + 1)?;
        let mut compared = false;
        loop {
            if min_precedence <= 4 && self.eat(T::Keyword(K::Between)) {
                // BETWEEN's AND belongs to the comparison, not the surrounding
                // conjunction. Expand only a field reference, never duplicate a tree.
                if compared || !matches!(left, Expr::Column(_)) {
                    return Err(self.error("BETWEEN requires a column"));
                }
                let lower = self.expr(5, depth + 1)?;
                self.expect(T::Keyword(K::And))?;
                let upper = self.expr(5, depth + 1)?;
                let lo = left.clone().binary(BinaryOp::GtEq, lower);
                left = lo.binary(BinaryOp::And, left.binary(BinaryOp::LtEq, upper));
                compared = true;
                depth += 2;
                continue;
            }
            let Some((op, precedence)) = self.infix() else {
                break;
            };
            if precedence < min_precedence {
                break;
            }
            if compared && precedence == 4 {
                return Err(self.error("chained comparison"));
            }
            compared = precedence == 4;
            self.pos += 1;
            // Bound left-associative chains as well as recursive descent.
            // The resulting tree is recursively walked by the planner.
            depth += 1;
            let right = self.expr(precedence + 1, depth)?;
            left = left.binary(op, right);
        }
        Ok(left)
    }

    fn primary(&mut self, depth: usize) -> Result<Expr> {
        use AggregateFunction as A;
        use FieldValue as V;
        let expr = match self.peek().clone() {
            T::Identifier(_) => return Ok(Expr::Column(self.object_name()?)),
            T::Integer(n) => Expr::Literal(i32::try_from(n).map(V::Int).unwrap_or(V::BigInt(n))),
            T::Float(n) => Expr::Literal(V::Double(n)),
            T::String(s) => Expr::Literal(V::VarChar(s)),
            T::Keyword(K::True) => Expr::Literal(V::Boolean(true)),
            T::Keyword(K::False) => Expr::Literal(V::Boolean(false)),
            T::Keyword(K::Null) => Expr::Literal(V::Null),
            T::Minus | T::Plus | T::Keyword(K::Not) => {
                let (op, precedence) = match self.peek() {
                    T::Minus => (UnaryOp::Minus, 7),
                    T::Plus => (UnaryOp::Plus, 7),
                    _ => (UnaryOp::Not, 3),
                };
                self.pos += 1;
                return Ok(Expr::Unary {
                    op,
                    expr: Box::new(self.expr(precedence, depth)?),
                });
            }
            T::LParen => {
                self.pos += 1;
                let expr = self.expr(0, depth)?;
                self.expect(T::RParen)?;
                return Ok(expr);
            }
            T::Keyword(K::Tumble) => return self.tumble(),
            T::Keyword(K::Interval) => return Ok(Expr::Interval(self.interval_ms()?)),
            T::Keyword(k) => {
                let function = match k {
                    K::Sum => A::Sum,
                    K::Count => A::Count,
                    K::Min => A::Min,
                    K::Max => A::Max,
                    K::Avg => A::Avg,
                    _ => return Err(self.error("expected expression")),
                };
                self.pos += 1;
                self.expect(T::LParen)?;
                let argument = if function == A::Count && self.eat(T::Star) {
                    Expr::Wildcard
                } else {
                    self.expr(0, depth)?
                };
                self.expect(T::RParen)?;
                return Ok(Expr::Aggregate {
                    function,
                    argument: Box::new(argument),
                });
            }
            _ => return Err(self.error("expected expression")),
        };
        self.pos += 1;
        Ok(expr)
    }

    fn tumble(&mut self) -> Result<Expr> {
        self.expect(T::Keyword(K::Tumble))?;
        self.expect(T::LParen)?;
        let time_col = self.object_name()?;
        self.expect(T::Comma)?;
        self.expect(T::Keyword(K::Interval))?;
        let amount = match self.peek() {
            T::String(s) => s.parse::<u64>().ok().filter(|n| *n > 0),
            _ => None,
        }
        .ok_or_else(|| self.error("expected positive integer interval in quotes"))?;
        self.pos += 1;
        let window_size_ms = amount
            .checked_mul(self.interval_unit()?)
            .ok_or_else(|| self.error("interval overflows milliseconds"))?;
        self.expect(T::RParen)?;
        Ok(Expr::Tumble {
            time_col,
            window_size_ms,
        })
    }

    fn interval_ms(&mut self) -> Result<i64> {
        self.expect(T::Keyword(K::Interval))?;
        let amount = self
            .string()?
            .parse::<i64>()
            .map_err(|_| self.error("expected signed integer interval in quotes"))?;
        amount
            .checked_mul(self.interval_unit()? as i64)
            .ok_or_else(|| self.error("interval overflows milliseconds"))
    }

    fn interval_unit(&mut self) -> Result<u64> {
        let unit = match self.peek() {
            T::Keyword(K::Millisecond | K::Milliseconds) => 1,
            T::Keyword(K::Second | K::Seconds) => 1_000,
            T::Keyword(K::Minute | K::Minutes) => 60_000,
            T::Keyword(K::Hour | K::Hours) => 3_600_000,
            T::Keyword(K::Day | K::Days) => 86_400_000,
            _ => return Err(self.error("expected interval unit")),
        };
        self.pos += 1;
        Ok(unit)
    }
}

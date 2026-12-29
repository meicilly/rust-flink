//! SQL syntax shared by the parser, planner and optimizer.

use crate::LookupHint;
use flink_table_common::{FieldValue, Schema};
use std::{collections::BTreeMap, fmt};

/// Keeps a quoted identifier containing a dot distinct from a qualified name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectName {
    pub qualifiers: Vec<String>,
    pub name: String,
}

impl ObjectName {
    pub fn simple(name: impl Into<String>) -> Self {
        Self {
            qualifiers: Vec::new(),
            name: name.into(),
        }
    }
}

impl fmt::Display for ObjectName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for part in &self.qualifiers {
            write!(f, "{part}.")?;
        }
        f.write_str(&self.name)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    CreateTable {
        name: ObjectName,
        schema: Schema,
        options: BTreeMap<String, String>,
    },
    Select(Select),
    JoinSelect(Box<JoinSelect>),
    Insert {
        target_table: ObjectName,
        source: InsertSource,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum InsertSource {
    Select(Select),
    JoinSelect(Box<JoinSelect>),
    Values(Vec<Vec<Expr>>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Select {
    pub items: Vec<SelectItem>,
    pub from: ObjectName,
    pub selection: Option<Expr>,
    pub group_by: Vec<Expr>,
}

/// The first table and the SELECT/WHERE/GROUP BY clauses use the original
/// single-table syntax. JOINs extend that FROM clause from left to right.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinSelect {
    pub select: Select,
    pub from_alias: Option<String>,
    pub joins: Vec<Join>,
    pub hints: Vec<LookupHint>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Join {
    pub join_type: JoinType,
    pub right: ObjectName,
    pub alias: Option<String>,
    pub as_of: Option<ObjectName>,
    pub condition: Expr,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    Full,
}

impl fmt::Display for JoinType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Inner => "INNER",
            Self::Left => "LEFT",
            Self::Right => "RIGHT",
            Self::Full => "FULL",
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SelectItem {
    pub expr: Expr,
    pub alias: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateFunction {
    Sum,
    Count,
    Min,
    Max,
    Avg,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOp {
    Or,
    And,
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    Add,
    Subtract,
    Multiply,
    Divide,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    Plus,
    Minus,
    Not,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Column(ObjectName),
    Literal(FieldValue),
    Wildcard,
    QualifiedWildcard(ObjectName),
    /// Signed, fixed-length SQL interval in milliseconds.
    Interval(i64),
    Binary {
        left: Box<Expr>,
        op: BinaryOp,
        right: Box<Expr>,
    },
    Unary {
        op: UnaryOp,
        expr: Box<Expr>,
    },
    Aggregate {
        function: AggregateFunction,
        argument: Box<Expr>,
    },
    Tumble {
        time_col: ObjectName,
        window_size_ms: u64,
    },
}

impl Expr {
    pub fn column(name: impl Into<String>) -> Self {
        Self::Column(ObjectName::simple(name))
    }

    pub fn binary(self, op: BinaryOp, other: Self) -> Self {
        Self::Binary {
            left: Box::new(self),
            op,
            right: Box::new(other),
        }
    }

    /// Separate a fixed SQL interval from its timestamp expression. Negating
    /// i64::MIN and subtracting two offsets both need a wider intermediate.
    pub(crate) fn time_shift(&self) -> Option<(&Self, i128)> {
        let Self::Binary { left, op, right } = self else {
            return None;
        };
        match (&**left, op, &**right) {
            (base, BinaryOp::Add, Self::Interval(ms))
            | (Self::Interval(ms), BinaryOp::Add, base) => Some((base, i128::from(*ms))),
            (base, BinaryOp::Subtract, Self::Interval(ms)) => Some((base, -i128::from(*ms))),
            _ => None,
        }
    }

    pub(crate) fn visit(&self, f: &mut impl FnMut(&Self)) {
        f(self);
        match self {
            Self::Binary { left, right, .. } => {
                left.visit(f);
                right.visit(f);
            }
            Self::Unary { expr, .. } | Self::Aggregate { argument: expr, .. } => expr.visit(f),
            _ => {}
        }
    }

    // Resolve a reference once, even when its replacement has the name of another alias.
    pub(crate) fn map_columns<E>(
        &mut self,
        f: &mut impl FnMut(&mut ObjectName) -> Result<(), E>,
    ) -> Result<(), E> {
        match self {
            Self::Column(col) | Self::Tumble { time_col: col, .. } => f(col),
            Self::Binary { left, right, .. } => {
                left.map_columns(f)?;
                right.map_columns(f)
            }
            Self::Unary { expr, .. } | Self::Aggregate { argument: expr, .. } => {
                expr.map_columns(f)
            }
            Self::Literal(_) | Self::Wildcard | Self::QualifiedWildcard(_) | Self::Interval(_) => {
                Ok(())
            }
        }
    }
}

impl fmt::Display for BinaryOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Or => "OR",
            Self::And => "AND",
            Self::Eq => "=",
            Self::NotEq => "<>",
            Self::Lt => "<",
            Self::LtEq => "<=",
            Self::Gt => ">",
            Self::GtEq => ">=",
            Self::Add => "+",
            Self::Subtract => "-",
            Self::Multiply => "*",
            Self::Divide => "/",
        })
    }
}

impl fmt::Display for Expr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Column(col) => write!(f, "{col}"),
            Self::Literal(value) => match value {
                FieldValue::Null => f.write_str("NULL"),
                FieldValue::Boolean(true) => f.write_str("TRUE"),
                FieldValue::Boolean(false) => f.write_str("FALSE"),
                FieldValue::VarChar(s) => write!(f, "'{}'", s.replace('\'', "''")),
                FieldValue::Int(n) => write!(f, "{n}"),
                FieldValue::BigInt(n) => write!(f, "{n}"),
                FieldValue::Double(x) => write!(f, "{x}"),
                other => write!(f, "{other:?}"),
            },
            Self::Wildcard => f.write_str("*"),
            Self::QualifiedWildcard(name) => write!(f, "{name}.*"),
            Self::Interval(ms) => write!(f, "INTERVAL '{ms}' MILLISECOND"),
            Self::Binary { left, op, right } => write!(f, "({left} {op} {right})"),
            Self::Unary { op, expr } => {
                let op = match op {
                    UnaryOp::Plus => "+",
                    UnaryOp::Minus => "-",
                    UnaryOp::Not => "NOT ",
                };
                write!(f, "{op}{expr}")
            }
            Self::Aggregate { function, argument } => {
                let name = match function {
                    AggregateFunction::Sum => "SUM",
                    AggregateFunction::Count => "COUNT",
                    AggregateFunction::Min => "MIN",
                    AggregateFunction::Max => "MAX",
                    AggregateFunction::Avg => "AVG",
                };
                write!(f, "{name}({argument})")
            }
            Self::Tumble {
                time_col,
                window_size_ms,
            } => write!(f, "TUMBLE({time_col}, {window_size_ms} ms)"),
        }
    }
}

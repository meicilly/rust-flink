//! SQL expressions evaluated against the input row. A filter keeps only TRUE.

use crate::column;
use flink_core::{OperatorID, StreamRecord};
use flink_streaming_runtime::{OneInputStreamOperator, Output, StreamElement};
use flink_table_common::{FieldValue as V, LogicalType as T, RowData};
use rh_common_error::{ErrorCode, Result, RhError};
use std::cmp::Ordering;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    And,
    Or,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Column(usize),
    Literal(V),
    Binary {
        left: Box<Expr>,
        op: BinaryOp,
        right: Box<Expr>,
    },
    Not(Box<Expr>),
    IsNull(Box<Expr>),
    IsNotNull(Box<Expr>),
    Cast(Box<Expr>, T),
}

fn invalid(message: &str) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

impl Expr {
    pub fn binary(self, op: BinaryOp, right: Expr) -> Self {
        Self::Binary {
            left: Box::new(self),
            op,
            right: Box::new(right),
        }
    }

    pub fn cast(self, target: T) -> Self {
        Self::Cast(Box::new(self), target)
    }

    pub fn eval(&self, row: &RowData) -> Result<V> {
        use BinaryOp::*;
        match self {
            Self::Column(i) => Ok(column(row, *i)?.clone()),
            Self::Literal(v) => Ok(v.clone()),
            Self::IsNull(e) => Ok(V::Boolean(e.eval(row)?.is_null())),
            Self::IsNotNull(e) => Ok(V::Boolean(!e.eval(row)?.is_null())),
            Self::Not(e) => Ok(boolean(truth(e.eval(row)?)?.map(|v| !v))),
            Self::Cast(e, target) => cast(e.eval(row)?, target),
            Self::Binary { left, op, right } => {
                let a = left.eval(row)?;
                if matches!(op, And | Or) {
                    // FALSE dominates AND and TRUE dominates OR, even with UNKNOWN.
                    let decisive = *op == Or;
                    let a = truth(a)?;
                    if a == Some(decisive) {
                        return Ok(V::Boolean(decisive));
                    }
                    let b = truth(right.eval(row)?)?;
                    return Ok(if b == Some(decisive) {
                        V::Boolean(decisive)
                    } else {
                        boolean(a.and(b))
                    });
                }
                let b = right.eval(row)?;
                if a.is_null() || b.is_null() {
                    return Ok(V::Null);
                }
                match op {
                    Add | Sub | Mul | Div | Mod => arithmetic(&a, *op, &b),
                    _ => {
                        let order = compare(&a, &b)?;
                        Ok(V::Boolean(match op {
                            Eq => order == Some(Ordering::Equal),
                            Ne => order != Some(Ordering::Equal),
                            Lt => order == Some(Ordering::Less),
                            Le => order.is_some_and(Ordering::is_le),
                            Gt => order == Some(Ordering::Greater),
                            Ge => order.is_some_and(Ordering::is_ge),
                            _ => unreachable!(),
                        }))
                    }
                }
            }
        }
    }
}

fn truth(value: V) -> Result<Option<bool>> {
    match value {
        V::Boolean(b) => Ok(Some(b)),
        V::Null => Ok(None),
        _ => Err(invalid("predicate expects BOOLEAN")),
    }
}

fn boolean(value: Option<bool>) -> V {
    value.map_or(V::Null, V::Boolean)
}

fn compare(a: &V, b: &V) -> Result<Option<Ordering>> {
    Ok(match (a, b) {
        (V::Boolean(x), V::Boolean(y)) => x.partial_cmp(y),
        (V::VarChar(x), V::VarChar(y)) => x.partial_cmp(y),
        (V::VarBinary(x), V::VarBinary(y)) => x.partial_cmp(y),
        (V::Timestamp(x), V::Timestamp(y)) => x.partial_cmp(y),
        (V::Timestamp(_), _) | (_, V::Timestamp(_)) => {
            return Err(invalid("incompatible timestamp comparison"))
        }
        _ => match (a.as_i64(), b.as_i64()) {
            (Some(x), Some(y)) => x.partial_cmp(&y),
            _ => number(a)?.partial_cmp(&number(b)?),
        },
    })
}

fn number(value: &V) -> Result<f64> {
    value
        .as_f64()
        .ok_or_else(|| invalid("expected numeric value"))
}

fn arithmetic(a: &V, op: BinaryOp, b: &V) -> Result<V> {
    use BinaryOp::*;
    let zero = || invalid("division by zero");
    if matches!(a, V::Timestamp(_)) || matches!(b, V::Timestamp(_)) {
        return Err(invalid("timestamp arithmetic requires an interval"));
    }
    if let (Some(x), Some(y)) = (a.as_i64(), b.as_i64()) {
        let n = match op {
            Div | Mod if y == 0 => return Err(zero()),
            Add => x.checked_add(y),
            Sub => x.checked_sub(y),
            Mul => x.checked_mul(y),
            Div => x.checked_div(y),
            Mod => x.checked_rem(y),
            _ => unreachable!(),
        }
        .ok_or_else(|| invalid("integer overflow"))?;
        let target = match (a, b) {
            (V::BigInt(_), _) | (_, V::BigInt(_)) => T::BigInt,
            (V::Int(_), _) | (_, V::Int(_)) => T::Int,
            (V::SmallInt(_), _) | (_, V::SmallInt(_)) => T::SmallInt,
            _ => T::TinyInt,
        };
        return cast(V::BigInt(n), &target);
    }
    let (x, y) = (number(a)?, number(b)?);
    let value = match op {
        Div | Mod if y == 0.0 => return Err(zero()),
        Add => x + y,
        Sub => x - y,
        Mul => x * y,
        Div => x / y,
        Mod => x % y,
        _ => unreachable!(),
    };
    Ok(if matches!(a, V::Double(_)) || matches!(b, V::Double(_)) {
        V::Double(value)
    } else {
        V::Float(value as f32)
    })
}

fn cast(value: V, target: &T) -> Result<V> {
    let bad_cast = || invalid("invalid cast or numeric overflow");
    if value.is_null() {
        return Ok(V::Null);
    }
    Ok(match target {
        T::TinyInt | T::SmallInt | T::Int | T::BigInt | T::Timestamp { .. } => {
            let n = match &value {
                V::VarChar(s) => s.trim().parse().map_err(|_| bad_cast())?,
                V::Float(_) | V::Double(_) => {
                    let f = number(&value)?.trunc();
                    if !((i64::MIN as f64)..-(i64::MIN as f64)).contains(&f) {
                        return Err(bad_cast());
                    }
                    f as i64
                }
                _ => value.as_i64().ok_or_else(bad_cast)?,
            };
            match target {
                T::TinyInt => V::TinyInt(i8::try_from(n).map_err(|_| bad_cast())?),
                T::SmallInt => V::SmallInt(i16::try_from(n).map_err(|_| bad_cast())?),
                T::Int => V::Int(i32::try_from(n).map_err(|_| bad_cast())?),
                T::BigInt => V::BigInt(n),
                _ => V::Timestamp(n),
            }
        }
        T::Float | T::Double => {
            let n = match &value {
                V::VarChar(s) => s.trim().parse().map_err(|_| bad_cast())?,
                _ => number(&value)?,
            };
            if *target == T::Float {
                V::Float(n as f32)
            } else {
                V::Double(n)
            }
        }
        T::Boolean => match value {
            V::Boolean(_) => value,
            V::VarChar(s) => V::Boolean(
                s.trim()
                    .to_ascii_lowercase()
                    .parse()
                    .map_err(|_| bad_cast())?,
            ),
            _ => return Err(bad_cast()),
        },
        T::VarBinary => match value {
            V::VarBinary(_) => value,
            V::VarChar(s) => V::VarBinary(s.into_bytes()),
            _ => return Err(bad_cast()),
        },
        T::VarChar => V::VarChar(match value {
            V::VarChar(s) => s,
            V::VarBinary(b) => String::from_utf8(b).map_err(|_| bad_cast())?,
            V::Boolean(b) => b.to_string().to_ascii_uppercase(),
            V::Float(n) => n.to_string(),
            V::Double(n) => n.to_string(),
            _ => value.as_i64().ok_or_else(bad_cast)?.to_string(),
        }),
        T::Decimal { .. } => return Err(invalid("FieldValue cannot represent DECIMAL")),
    })
}

pub struct CalcOperator {
    pub(crate) id: OperatorID,
    predicate: Option<Expr>,
    projection: Vec<Expr>,
}

impl CalcOperator {
    /// An empty projection passes all input columns through.
    pub fn new(predicate: Option<Expr>, projection: Vec<Expr>) -> Self {
        Self {
            id: OperatorID::new(),
            predicate,
            projection,
        }
    }

    pub fn process(&self, row: &RowData) -> Result<Option<RowData>> {
        if let Some(predicate) = &self.predicate {
            if truth(predicate.eval(row)?)? != Some(true) {
                return Ok(None);
            }
        }
        if self.projection.is_empty() {
            return Ok(Some(row.clone()));
        }
        let fields = self
            .projection
            .iter()
            .map(|expr| expr.eval(row))
            .collect::<Result<_>>()?;
        Ok(Some(RowData::with_kind(row.kind, fields)))
    }
}

impl OneInputStreamOperator<RowData> for CalcOperator {
    fn process_element(
        &mut self,
        record: StreamRecord<RowData>,
        output: &mut dyn Output<RowData>,
    ) -> Result<()> {
        if let Some(projected) = self.process(&record.value)? {
            output.emit(StreamElement::Record(record.replace(projected)))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

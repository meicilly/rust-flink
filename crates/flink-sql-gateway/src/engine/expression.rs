//! Bind resolved field names against the *current* schema, which may have been
//! pruned by the planner or contain generated names for grouped expressions.
use super::invalid;
use flink_table_common::{FieldValue, Schema};
use flink_table_planner::{BinaryOp as SqlOp, Expr as SqlExpr, UnaryOp};
use flink_table_runtime::{BinaryOp, Expr};
use rh_common_error::Result;

pub(super) fn lower(expr: &SqlExpr, input: &Schema) -> Result<Expr> {
    Ok(match expr {
        SqlExpr::Column(name) => Expr::Column(
            input
                .index_of(&name.name)
                .ok_or_else(|| invalid(format!("Missing input column {name}")))?,
        ),
        SqlExpr::Literal(value) => Expr::Literal(value.clone()),
        SqlExpr::Unary { op, expr } => {
            let value = lower(expr, input)?;
            match op {
                UnaryOp::Plus => value,
                UnaryOp::Minus => Expr::Literal(FieldValue::Int(0)).binary(BinaryOp::Sub, value),
                UnaryOp::Not => Expr::Not(Box::new(value)),
            }
        }
        SqlExpr::Binary { left, op, right } => {
            let op = match op {
                SqlOp::Or => BinaryOp::Or,
                SqlOp::And => BinaryOp::And,
                SqlOp::Eq => BinaryOp::Eq,
                SqlOp::NotEq => BinaryOp::Ne,
                SqlOp::Lt => BinaryOp::Lt,
                SqlOp::LtEq => BinaryOp::Le,
                SqlOp::Gt => BinaryOp::Gt,
                SqlOp::GtEq => BinaryOp::Ge,
                SqlOp::Add => BinaryOp::Add,
                SqlOp::Subtract => BinaryOp::Sub,
                SqlOp::Multiply => BinaryOp::Mul,
                SqlOp::Divide => BinaryOp::Div,
            };
            lower(left, input)?.binary(op, lower(right, input)?)
        }
        _ => return Err(invalid(format!("Expected a scalar expression, got {expr}"))),
    })
}

pub(super) fn project(expressions: &[SqlExpr], input: &Schema) -> Result<Vec<Expr>> {
    expressions.iter().map(|expr| lower(expr, input)).collect()
}

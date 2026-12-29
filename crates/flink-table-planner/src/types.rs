//! Type and nullability inference for the supported SQL expressions.

use crate::{invalid, AggregateFunction as A, BinaryOp as B, Expr, UnaryOp};
use flink_table_common::{Column, FieldValue as V, LogicalType as L, Schema};
use rh_common_error::Result;

pub(crate) struct ExprType {
    // NULL can adopt a type from a sibling expression or an INSERT target.
    pub ty: Option<L>,
    pub nullable: bool,
}

impl ExprType {
    pub fn column(self, name: String) -> Column {
        Column {
            name,
            data_type: self.ty.unwrap_or(L::VarChar),
            nullable: self.nullable,
        }
    }

    pub fn check_target(&self, target: &Column) -> Result<()> {
        let compatible = match &self.ty {
            None => target.nullable,
            Some(ty) => ty == &target.data_type || (numeric(ty) && numeric(&target.data_type)),
        };
        if compatible {
            Ok(())
        } else {
            Err(invalid(format!(
                "incompatible value for target column {}",
                target.name
            )))
        }
    }
}

fn numeric(ty: &L) -> bool {
    matches!(
        ty,
        L::TinyInt | L::SmallInt | L::Int | L::BigInt | L::Float | L::Double | L::Decimal { .. }
    )
}

fn arithmetic(a: &L, b: &L) -> Result<L> {
    if !numeric(a) || !numeric(b) {
        return Err(invalid("arithmetic requires numeric operands"));
    }
    for ty in [L::Double, L::Float] {
        if *a == ty || *b == ty {
            return Ok(ty);
        }
    }
    if matches!(a, L::Decimal { .. }) {
        return Ok(a.clone());
    }
    if matches!(b, L::Decimal { .. }) {
        return Ok(b.clone());
    }
    Ok(if *a == L::BigInt || *b == L::BigInt {
        L::BigInt
    } else {
        L::Int
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Context {
    Scalar,
    Projection,
    SnapshotCondition,
}

pub(crate) fn infer(expr: &Expr, schema: &Schema, context: Context) -> Result<ExprType> {
    // AS OF determines the join strategy. Additional timestamp ranges remain
    // residual filters, even if they look like an interval join's bounds.
    if context == Context::SnapshotCondition {
        if let Some((base, _)) = expr.time_shift() {
            let time = infer(base, schema, context)?;
            if !matches!(time.ty, Some(L::Timestamp { .. })) {
                return Err(invalid("INTERVAL arithmetic requires a TIMESTAMP"));
            }
            return Ok(time);
        }
    }
    let allow_aggregate = context == Context::Projection;
    let (ty, nullable) = match expr {
        Expr::Column(col) | Expr::Tumble { time_col: col, .. } => {
            let index = schema
                .index_of(&col.name)
                .ok_or_else(|| invalid(format!("unknown column {col}")))?;
            let column = &schema.columns[index];
            if matches!(expr, Expr::Tumble { .. })
                && (!allow_aggregate || !matches!(column.data_type, L::Timestamp { .. }))
            {
                return Err(invalid("TUMBLE requires a TIMESTAMP grouping column"));
            }
            (column.data_type.clone(), column.nullable)
        }
        Expr::Literal(value) => {
            let ty = match value {
                V::Null => {
                    return Ok(ExprType {
                        ty: None,
                        nullable: true,
                    })
                }
                V::Boolean(_) => L::Boolean,
                V::TinyInt(_) => L::TinyInt,
                V::SmallInt(_) => L::SmallInt,
                V::Int(_) => L::Int,
                V::BigInt(_) => L::BigInt,
                V::Float(_) => L::Float,
                V::Double(_) => L::Double,
                V::VarChar(_) => L::VarChar,
                V::VarBinary(_) => L::VarBinary,
                V::Timestamp(_) => L::Timestamp { precision: 3 },
            };
            (ty, false)
        }
        Expr::Unary { op, expr } => {
            let arg = infer(expr, schema, context)?;
            if *op == UnaryOp::Not {
                if arg.ty.is_some_and(|ty| ty != L::Boolean) {
                    return Err(invalid("NOT requires a boolean operand"));
                }
                (L::Boolean, arg.nullable)
            } else {
                let ty = arg.ty.unwrap_or(L::Int);
                if !numeric(&ty) {
                    return Err(invalid("unary sign requires a numeric operand"));
                }
                (ty, arg.nullable)
            }
        }
        Expr::Binary { left, op, right } => {
            let l = infer(left, schema, context)?;
            let r = infer(right, schema, context)?;
            let ty = match op {
                B::And | B::Or => {
                    if [l.ty, r.ty].into_iter().flatten().any(|t| t != L::Boolean) {
                        return Err(invalid("AND and OR require boolean operands"));
                    }
                    L::Boolean
                }
                B::Eq | B::NotEq | B::Lt | B::LtEq | B::Gt | B::GtEq => {
                    if let (Some(a), Some(b)) = (&l.ty, &r.ty) {
                        if a != b && !(numeric(a) && numeric(b)) {
                            return Err(invalid(format!("cannot compare {a:?} with {b:?}")));
                        }
                    }
                    L::Boolean
                }
                _ => {
                    let a = l.ty.as_ref().or(r.ty.as_ref()).unwrap_or(&L::Int);
                    arithmetic(a, r.ty.as_ref().unwrap_or(a))?
                }
            };
            (ty, l.nullable || r.nullable)
        }
        Expr::Aggregate { function, argument } if allow_aggregate => {
            if *function == A::Count && **argument == Expr::Wildcard {
                (L::BigInt, false)
            } else {
                let arg = infer(argument, schema, Context::Scalar)?;
                let ty = arg.ty.unwrap_or(L::Int);
                match function {
                    A::Count => (L::BigInt, false),
                    A::Sum | A::Avg if !numeric(&ty) => {
                        return Err(invalid("SUM and AVG require numeric arguments"))
                    }
                    A::Sum | A::Avg => {
                        let ty = match ty {
                            L::Decimal { scale, .. } => L::Decimal {
                                precision: 38,
                                scale: if *function == A::Avg {
                                    scale.max(6)
                                } else {
                                    scale
                                },
                            },
                            _ => ty,
                        };
                        (ty, true)
                    }
                    A::Min | A::Max => (ty, true),
                }
            }
        }
        Expr::Aggregate { .. } => return Err(invalid("aggregate not allowed in this context")),
        Expr::Wildcard | Expr::QualifiedWildcard(_) => return Err(invalid("unexpected wildcard")),
        Expr::Interval(_) => return Err(invalid("INTERVAL requires a time bound in JOIN ON")),
    };
    Ok(ExprType {
        ty: Some(ty),
        nullable,
    })
}

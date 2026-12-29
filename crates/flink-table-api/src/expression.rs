use crate::{invalid, Column, FieldValue as Value, LogicalType as Type, Result, RowData, Schema};
use std::cmp::Ordering;

pub trait IntoLiteral {
    fn into_literal(self) -> Value;
}

macro_rules! literals {
    ($($ty:ty => $variant:ident),*) => {$(
        impl IntoLiteral for $ty {
            fn into_literal(self) -> Value { Value::$variant(self) }
        }
    )*};
}
literals!(bool => Boolean, i8 => TinyInt, i16 => SmallInt, i32 => Int, i64 => BigInt,
          f32 => Float, f64 => Double, String => VarChar, Vec<u8> => VarBinary);

impl IntoLiteral for &str {
    fn into_literal(self) -> Value {
        Value::VarChar(self.into())
    }
}

impl IntoLiteral for Value {
    fn into_literal(self) -> Value {
        self
    }
}

pub fn col(name: impl Into<String>) -> Expression {
    Expression::new(Node::Column(name.into()))
}

pub fn lit(value: impl IntoLiteral) -> Expression {
    Expression::new(Node::Literal(value.into_literal()))
}

pub fn null_lit() -> Expression {
    lit(Value::Null)
}

#[derive(Debug, Clone)]
pub struct Expression {
    node: Node,
    alias: Option<String>,
}

#[derive(Debug, Clone)]
enum Node {
    Column(String),
    Literal(Value),
    Unary(Unary, Box<Expression>),
    Binary(Binary, Box<Expression>, Box<Expression>),
    Aggregate(Aggregate, Box<Expression>),
}

#[derive(Debug, Clone, Copy)]
enum Unary {
    Not,
    IsNull,
    IsNotNull,
}

#[derive(Debug, Clone, Copy)]
enum Binary {
    Eq,
    Neq,
    Gt,
    Gte,
    Lt,
    Lte,
    And,
    Or,
    Add,
    Sub,
    Mul,
    Div,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Aggregate {
    Sum,
    Count,
    Min,
    Max,
    Avg,
}

impl<T: IntoLiteral> From<T> for Expression {
    fn from(value: T) -> Self {
        lit(value)
    }
}

macro_rules! binary_methods {
    ($($name:ident => $op:ident),*) => {$(
        pub fn $name(self, other: impl Into<Expression>) -> Self {
            Self::new(Node::Binary(Binary::$op, Box::new(self), Box::new(other.into())))
        }
    )*};
}

macro_rules! aggregate_methods {
    ($($name:ident => $op:ident),*) => {$(
        pub fn $name(self) -> Self {
            Self::new(Node::Aggregate(Aggregate::$op, Box::new(self)))
        }
    )*};
}

#[expect(
    clippy::should_implement_trait,
    reason = "Flink DSL methods are also available without importing the operator traits implemented below"
)]
impl Expression {
    fn new(node: Node) -> Self {
        Self { node, alias: None }
    }

    binary_methods!(eq => Eq, neq => Neq, gt => Gt, gte => Gte, lt => Lt, lte => Lte,
                    and => And, or => Or, add => Add, sub => Sub, mul => Mul, div => Div);
    aggregate_methods!(sum => Sum, count => Count, min => Min, max => Max, avg => Avg);

    pub fn not(self) -> Self {
        !self
    }
    pub fn is_null(self) -> Self {
        Self::new(Node::Unary(Unary::IsNull, Box::new(self)))
    }
    pub fn is_not_null(self) -> Self {
        Self::new(Node::Unary(Unary::IsNotNull, Box::new(self)))
    }

    pub fn alias(mut self, name: impl Into<String>) -> Self {
        self.alias = Some(name.into());
        self
    }

    /// Evaluate one scalar against a schema, checking types even for NULL operands.
    pub fn eval(&self, row: &RowData, schema: &Schema) -> Result<Value> {
        crate::table::validate_row(schema, row)?;
        self.bind(schema)?.eval(row)
    }

    pub fn infer_type(&self, schema: &Schema) -> Result<Type> {
        Ok(if self.is_aggregate() {
            self.bind_aggregate(schema, 0)?.column.data_type
        } else {
            self.bind(schema)?.output_type()
        })
    }

    pub(crate) fn is_aggregate(&self) -> bool {
        matches!(self.node, Node::Aggregate(..))
    }

    fn name(&self, index: usize) -> String {
        self.alias.clone().unwrap_or_else(|| match &self.node {
            Node::Column(name) => name.clone(),
            _ => format!("EXPR${index}"),
        })
    }

    pub(crate) fn bind_column(&self, schema: &Schema, index: usize) -> Result<(Column, Scalar)> {
        let scalar = self.bind(schema)?;
        let column = Column {
            name: self.name(index),
            data_type: scalar.output_type(),
            nullable: scalar.nullable,
        };
        Ok((column, scalar))
    }

    pub(crate) fn bind_aggregate(&self, schema: &Schema, index: usize) -> Result<BoundAggregate> {
        let Node::Aggregate(op, arg) = &self.node else {
            return Err(invalid("aggregate expects SUM, COUNT, MIN, MAX or AVG"));
        };
        let input = arg.bind(schema)?;
        let data_type = match op {
            Aggregate::Count => Type::BigInt,
            Aggregate::Sum | Aggregate::Avg if input.ty.is_none() => Type::Int,
            Aggregate::Sum | Aggregate::Avg if !is_numeric(&input.output_type()) => {
                return Err(invalid(format!("{op:?} requires a numeric argument")));
            }
            _ => input.output_type(),
        };
        let column = Column {
            name: self.name(index),
            data_type,
            nullable: *op != Aggregate::Count,
        };
        Ok(BoundAggregate {
            op: *op,
            input,
            column,
        })
    }

    // Bind names and check operator signatures once, including on empty tables.
    pub(crate) fn bind(&self, schema: &Schema) -> Result<Scalar> {
        let (kind, ty, nullable) = match &self.node {
            Node::Column(name) => {
                let i = schema
                    .index_of(name)
                    .ok_or_else(|| invalid(format!("unknown column '{name}'")))?;
                let column = &schema.columns[i];
                (
                    ScalarKind::Input(i),
                    Some(column.data_type.clone()),
                    column.nullable,
                )
            }
            Node::Literal(value) => (
                ScalarKind::Constant(value.clone()),
                value_type(value),
                value.is_null(),
            ),
            Node::Unary(op, input) => {
                let input = input.bind(schema)?;
                if matches!(op, Unary::Not) {
                    input.check_boolean()?;
                }
                let nullable = matches!(op, Unary::Not) && input.nullable;
                (
                    ScalarKind::Unary(*op, Box::new(input)),
                    Some(Type::Boolean),
                    nullable,
                )
            }
            Node::Binary(op, left, right) => {
                let left = left.bind(schema)?;
                let right = right.bind(schema)?;
                let ty = op.result_type(&left, &right)?;
                let nullable = left.nullable || right.nullable;
                (
                    ScalarKind::Binary(*op, Box::new(left), Box::new(right)),
                    Some(ty),
                    nullable,
                )
            }
            Node::Aggregate(..) => return Err(invalid("aggregate used in a scalar expression")),
        };
        Ok(Scalar { kind, ty, nullable })
    }
}

impl std::ops::Not for Expression {
    type Output = Self;
    fn not(self) -> Self {
        Self::new(Node::Unary(Unary::Not, Box::new(self)))
    }
}

macro_rules! arithmetic_ops {
    ($($op:ident => $method:ident),*) => {$(
        impl<R: Into<Expression>> std::ops::$op<R> for Expression {
            type Output = Self;
            fn $method(self, rhs: R) -> Self { self.$method(rhs) }
        }
    )*};
}
arithmetic_ops!(Add => add, Sub => sub, Mul => mul, Div => div);

pub(crate) struct BoundAggregate {
    pub op: Aggregate,
    pub input: Scalar,
    pub column: Column,
}

pub(crate) struct Scalar {
    kind: ScalarKind,
    // None is an untyped NULL, which can be coerced to the other operand.
    ty: Option<Type>,
    pub nullable: bool,
}

enum ScalarKind {
    Input(usize),
    Constant(Value),
    Unary(Unary, Box<Scalar>),
    Binary(Binary, Box<Scalar>, Box<Scalar>),
}

impl Scalar {
    fn output_type(&self) -> Type {
        // The common schema has no NULL root. A standalone NULL is nullable VARCHAR.
        self.ty.clone().unwrap_or(Type::VarChar)
    }

    pub(crate) fn check_boolean(&self) -> Result<()> {
        if self.ty.as_ref().is_some_and(|ty| *ty != Type::Boolean) {
            return Err(invalid("expected a boolean expression"));
        }
        Ok(())
    }

    pub(crate) fn input_index(&self) -> Option<usize> {
        match self.kind {
            ScalarKind::Input(i) => Some(i),
            _ => None,
        }
    }

    pub(crate) fn eval(&self, row: &RowData) -> Result<Value> {
        use Value::{Boolean, Null};
        match &self.kind {
            ScalarKind::Input(i) => Ok(row.fields[*i].clone()),
            ScalarKind::Constant(value) => Ok(value.clone()),
            ScalarKind::Unary(op, input) => {
                let v = input.eval(row)?;
                Ok(match (op, v) {
                    (Unary::IsNull, v) => Boolean(v.is_null()),
                    (Unary::IsNotNull, v) => Boolean(!v.is_null()),
                    (Unary::Not, Boolean(b)) => Boolean(!b),
                    (Unary::Not, _) => Null,
                })
            }
            ScalarKind::Binary(op, left, right) => {
                let l = left.eval(row)?;
                // FALSE AND unknown and TRUE OR unknown are known.
                match (op, &l) {
                    (Binary::And, Boolean(false)) | (Binary::Or, Boolean(true)) => return Ok(l),
                    _ => {}
                }
                let r = right.eval(row)?;
                match (op, &r) {
                    (Binary::And, Boolean(false)) | (Binary::Or, Boolean(true)) => Ok(r),
                    _ if l.is_null() || r.is_null() => Ok(Null),
                    (Binary::And | Binary::Or, _) => Ok(r),
                    (Binary::Add | Binary::Sub | Binary::Mul | Binary::Div, _) => {
                        op.arithmetic(&l, &r, &self.output_type())
                    }
                    _ => {
                        let order = compare(&l, &r)?;
                        Ok(Boolean(match op {
                            Binary::Eq => order.is_eq(),
                            Binary::Neq => order.is_ne(),
                            Binary::Gt => order.is_gt(),
                            Binary::Gte => order.is_ge(),
                            Binary::Lt => order.is_lt(),
                            Binary::Lte => order.is_le(),
                            _ => unreachable!(),
                        }))
                    }
                }
            }
        }
    }
}

pub(crate) fn value_type(value: &Value) -> Option<Type> {
    Some(match value {
        Value::Null => return None,
        Value::Boolean(_) => Type::Boolean,
        Value::TinyInt(_) => Type::TinyInt,
        Value::SmallInt(_) => Type::SmallInt,
        Value::Int(_) => Type::Int,
        Value::BigInt(_) => Type::BigInt,
        Value::Float(_) => Type::Float,
        Value::Double(_) => Type::Double,
        Value::VarChar(_) => Type::VarChar,
        Value::VarBinary(_) => Type::VarBinary,
        Value::Timestamp(_) => Type::Timestamp { precision: 3 },
    })
}

fn is_numeric(ty: &Type) -> bool {
    matches!(
        ty,
        Type::TinyInt | Type::SmallInt | Type::Int | Type::BigInt | Type::Float | Type::Double
    )
}

impl Binary {
    fn result_type(self, left: &Scalar, right: &Scalar) -> Result<Type> {
        use Type::*;
        let (a, b) = (&left.ty, &right.ty);
        match self {
            Self::And | Self::Or => {
                left.check_boolean()?;
                right.check_boolean()?;
                Ok(Boolean)
            }
            Self::Add | Self::Sub | Self::Mul | Self::Div => {
                if a.iter().chain(b).any(|ty| !is_numeric(ty)) {
                    return Err(invalid(format!("{self:?} requires numeric operands")));
                }
                Ok(match (a, b) {
                    (Some(Double), _) | (_, Some(Double)) => Double,
                    (Some(Float), _) | (_, Some(Float)) => Float,
                    (Some(BigInt), _) | (_, Some(BigInt)) => BigInt,
                    _ => Int,
                })
            }
            _ => {
                if let (Some(x), Some(y)) = (a, b) {
                    if x != y
                        && !(is_numeric(x) && is_numeric(y))
                        && !matches!((x, y), (Timestamp { .. }, Timestamp { .. }))
                    {
                        return Err(invalid(format!("cannot compare {x:?} with {y:?}")));
                    }
                }
                Ok(Boolean)
            }
        }
    }

    fn arithmetic(self, left: &Value, right: &Value, ty: &Type) -> Result<Value> {
        if matches!(ty, Type::Float | Type::Double) {
            let (a, b) = (left.as_f64().unwrap(), right.as_f64().unwrap());
            let result = match self {
                Self::Add => a + b,
                Self::Sub => a - b,
                Self::Mul => a * b,
                Self::Div if b == 0.0 => return Err(invalid("division by zero")),
                Self::Div => a / b,
                _ => unreachable!(),
            };
            return Ok(if *ty == Type::Float {
                Value::Float(result as f32)
            } else {
                Value::Double(result)
            });
        }
        let (a, b) = (
            i128::from(left.as_i64().unwrap()),
            i128::from(right.as_i64().unwrap()),
        );
        let result = match self {
            Self::Add => a + b,
            Self::Sub => a - b,
            Self::Mul => a * b,
            Self::Div if b == 0 => return Err(invalid("division by zero")),
            Self::Div => a / b,
            _ => unreachable!(),
        };
        integer(result, ty)
    }
}

pub(crate) fn integer(value: i128, ty: &Type) -> Result<Value> {
    match ty {
        Type::TinyInt => i8::try_from(value).map(Value::TinyInt),
        Type::SmallInt => i16::try_from(value).map(Value::SmallInt),
        Type::Int => i32::try_from(value).map(Value::Int),
        Type::BigInt => i64::try_from(value).map(Value::BigInt),
        _ => unreachable!(),
    }
    .map_err(|_| invalid(format!("{ty:?} overflow")))
}

pub(crate) fn compare(left: &Value, right: &Value) -> Result<Ordering> {
    match (left, right) {
        (Value::Boolean(a), Value::Boolean(b)) => Ok(a.cmp(b)),
        (Value::VarChar(a), Value::VarChar(b)) => Ok(a.cmp(b)),
        (Value::VarBinary(a), Value::VarBinary(b)) => Ok(a.cmp(b)),
        _ => {
            if let (Some(a), Some(b)) = (left.as_i64(), right.as_i64()) {
                return Ok(a.cmp(&b));
            }
            left.as_f64()
                .zip(right.as_f64())
                .and_then(|(a, b)| a.partial_cmp(&b))
                .ok_or_else(|| invalid("incomparable values"))
        }
    }
}

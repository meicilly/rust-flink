use super::{
    BinaryOp::*,
    CalcOperator,
    Expr::{self, *},
    T, V,
};
use flink_table_common::{RowData, RowKind};
use rh_common_error::Result;

#[test]
fn filter_projection_and_all_four_row_kinds() -> Result<()> {
    let predicate = Column(0).binary(Ge, Column(1)).binary(
        And,
        Not(Box::new(IsNull(Box::new(Column(2))))).binary(Or, Column(3)),
    );
    let calc = CalcOperator::new(
        Some(predicate),
        vec![
            Column(2),
            Column(0).binary(Mul, Literal(V::Int(2))).cast(T::BigInt),
            IsNotNull(Box::new(Column(2))),
            Literal(V::VarChar("constant".into())),
        ],
    );
    let mut row = RowData::insert(vec![
        V::Int(7),
        V::SmallInt(7),
        V::VarChar("x".into()),
        V::Boolean(false),
    ]);
    for kind in [
        RowKind::Insert,
        RowKind::UpdateBefore,
        RowKind::UpdateAfter,
        RowKind::Delete,
    ] {
        row.kind = kind;
        assert_eq!(
            calc.process(&row)?,
            Some(RowData::with_kind(
                kind,
                vec![
                    V::VarChar("x".into()),
                    V::BigInt(14),
                    V::Boolean(true),
                    V::VarChar("constant".into())
                ]
            ))
        );
    }
    row.fields[2] = V::Null;
    assert_eq!(calc.process(&row)?, None);
    row.fields[3] = V::Boolean(true);
    assert_eq!(calc.process(&row)?.unwrap().fields[0], V::Null);
    row.fields[0] = V::Int(6);
    assert_eq!(calc.process(&row)?, None);
    row.fields[0] = V::Null;
    assert_eq!(calc.process(&row)?, None);
    Ok(())
}

#[test]
fn sql_three_valued_logic_and_short_circuit() -> Result<()> {
    use V::{Boolean as B, Null};
    let row = RowData::insert(vec![]);
    for (a, b, and, or) in [
        (Null, Null, Null, Null),
        (Null, B(true), Null, B(true)),
        (Null, B(false), B(false), Null),
        (B(true), B(false), B(false), B(true)),
    ] {
        for (left, right) in [(&a, &b), (&b, &a)] {
            let expr = |op| Literal(left.clone()).binary(op, Literal(right.clone()));
            assert_eq!(expr(And).eval(&row)?, and);
            assert_eq!(expr(Or).eval(&row)?, or);
        }
    }
    assert_eq!(Not(Box::new(Literal(Null))).eval(&row)?, Null);
    assert_eq!(
        Literal(B(false)).binary(And, Column(10)).eval(&row)?,
        B(false)
    );
    assert_eq!(Literal(B(true)).binary(Or, Column(10)).eval(&row)?, B(true));
    assert_eq!(Literal(Null).binary(Eq, Literal(Null)).eval(&row)?, Null);
    assert_eq!(
        Literal(Null).binary(Add, Literal(V::Int(1))).eval(&row)?,
        Null
    );
    Ok(())
}

#[test]
fn exact_integer_comparisons_and_numeric_promotion() -> Result<()> {
    let row = RowData::insert(vec![V::BigInt(i64::MAX), V::BigInt(i64::MAX - 1)]);
    for (op, expected) in [
        (Eq, false),
        (Ne, true),
        (Gt, true),
        (Ge, true),
        (Lt, false),
        (Le, false),
    ] {
        assert_eq!(
            Column(0).binary(op, Column(1)).eval(&row)?,
            V::Boolean(expected)
        );
    }
    assert_eq!(Column(0).binary(Sub, Column(1)).eval(&row)?, V::BigInt(1));
    let eval = |op, rhs| Literal(V::Int(7)).binary(op, Literal(rhs)).eval(&row);
    assert_eq!(eval(Add, V::SmallInt(1))?, V::Int(8));
    assert_eq!(eval(Div, V::Int(2))?, V::Int(3));
    assert_eq!(eval(Mod, V::BigInt(2))?, V::BigInt(1));
    assert_eq!(eval(Div, V::Double(2.0))?, V::Double(3.5));
    assert_eq!(eval(Mul, V::Float(0.5))?, V::Float(3.5));
    Ok(())
}

#[test]
fn checked_casts_and_errors_do_not_panic() -> Result<()> {
    let row = RowData::insert(vec![]);
    let cast = |v, ty| Literal(v).cast(ty).eval(&row);
    assert_eq!(cast(V::Null, T::TinyInt)?, V::Null);
    assert_eq!(
        cast(V::VarChar(" -18 ".into()), T::SmallInt)?,
        V::SmallInt(-18)
    );
    assert_eq!(cast(V::Double(-1.8), T::Int)?, V::Int(-1));
    assert_eq!(
        cast(V::Boolean(true), T::VarChar)?,
        V::VarChar("TRUE".into())
    );
    assert_eq!(
        cast(V::VarChar("a".into()), T::VarBinary)?,
        V::VarBinary(vec![97])
    );
    assert!(cast(V::Int(128), T::TinyInt).is_err());
    assert!(cast(V::Double(f64::NAN), T::BigInt).is_err());
    assert!(cast(V::VarBinary(vec![255]), T::VarChar).is_err());
    for expr in [
        Column(0),
        Literal(V::BigInt(i64::MIN)).binary(Div, Literal(V::Int(-1))),
        Literal(V::Int(i32::MAX)).binary(Add, Literal(V::Int(1))),
        Literal(V::Int(1)).binary(Div, Literal(V::Int(0))),
        Literal(V::Timestamp(1)).binary(Lt, Literal(V::Int(2))),
    ] {
        assert!(expr.eval(&row).is_err());
    }
    assert!(CalcOperator::new(Some(Expr::Literal(V::Int(1))), vec![])
        .process(&row)
        .is_err());
    assert_eq!(
        CalcOperator::new(Some(Literal(V::Boolean(false))), vec![Column(0)]).process(&row)?,
        None
    );
    Ok(())
}

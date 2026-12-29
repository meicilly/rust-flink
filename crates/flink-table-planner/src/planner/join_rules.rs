//! Validate and specialize joins before the infallible optimization/lowering API.
//! An explicit snapshot always wins. Otherwise consume bounded time comparisons
//! first, then extract cross-input equalities from the remaining conjuncts.

use super::join::Input;
use crate::{
    invalid,
    optimizer::{conjunction, split_conjunction},
    types::{infer, Context},
    BinaryOp, Expr, JoinChangelog, JoinKey, JoinSpec, JoinStrategy, JoinType, LogicalJoin,
    LookupConfig, LookupJoinSpec, RelNode, TemporalJoinSpec, TimeAttribute,
};
use flink_table_common::{LogicalType, RowKind, Schema};
use rh_common_error::Result;
use std::collections::HashMap;

mod interval_join;

struct Inputs<'a> {
    left: &'a Schema,
    right: &'a Schema,
    times: &'a HashMap<String, TimeAttribute>,
}

impl Inputs<'_> {
    fn equi_key(&self, expr: &Expr) -> Option<JoinKey> {
        let Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } = expr
        else {
            return None;
        };
        let (Expr::Column(a), Expr::Column(b)) = (&**left, &**right) else {
            return None;
        };
        let (left, right) = if self.left.index_of(&a.name).is_some() {
            (a, b)
        } else {
            (b, a)
        };
        self.left.index_of(&left.name)?;
        self.right.index_of(&right.name)?;
        Some(JoinKey {
            left: left.name.clone(),
            right: right.name.clone(),
        })
    }

    fn snapshot(
        &self,
        join_type: JoinType,
        left_time: String,
        keys: &[JoinKey],
        hint: Option<LookupConfig>,
    ) -> Result<JoinStrategy> {
        if !matches!(join_type, JoinType::Inner | JoinType::Left) {
            return Err(invalid(
                "FOR SYSTEM_TIME AS OF only supports INNER and LEFT joins",
            ));
        }
        match self.times.get(&left_time) {
            Some(TimeAttribute::ProcessingTime) => {
                if keys.is_empty() {
                    return Err(invalid("Lookup join requires at least one equi-join lookup key"));
                }
                Ok(JoinStrategy::Lookup(LookupJoinSpec { left_time, config: hint.unwrap_or_default() }))
            }
            Some(TimeAttribute::EventTime) => {
                if hint.is_some() {
                    return Err(invalid("LOOKUP requires a ProcessingTime (PROCTIME) attribute"));
                }
                let pk = &self.right.primary_key;
                if pk.is_empty() {
                    return Err(invalid("Temporal join requires a versioned right table with a PRIMARY KEY"));
                }
                let right_time = self.right.watermark_column.clone()
                    .ok_or_else(|| invalid("Temporal join requires a right EventTime column with a WATERMARK"))?;
                for key in pk {
                    if !keys.iter().any(|pair| pair.right == *key) {
                        return Err(invalid(format!("Temporal join requires an equi-join condition on right PRIMARY KEY column {key}")));
                    }
                }
                Ok(JoinStrategy::Temporal(TemporalJoinSpec {
                    left_time, right_time, right_primary_key: pk.clone(),
                }))
            }
            None => Err(invalid(format!("FOR SYSTEM_TIME AS OF {left_time} requires a left EventTime column with a WATERMARK or a PROCTIME attribute for lookup"))),
        }
    }

    fn output_schema(&self, join_type: JoinType) -> Schema {
        let mut columns = Vec::new();
        for (schema, nullable) in [
            (
                self.left,
                matches!(join_type, JoinType::Right | JoinType::Full),
            ),
            (
                self.right,
                matches!(join_type, JoinType::Left | JoinType::Full),
            ),
        ] {
            for mut col in schema.columns.iter().cloned() {
                col.nullable |= nullable;
                columns.push(col);
            }
        }
        Schema::new(columns)
    }
}

pub(super) fn plan_join(
    left: Input,
    right: Input,
    join_type: JoinType,
    condition: Expr,
    as_of: Option<String>,
    hint: Option<LookupConfig>,
    times: &HashMap<String, TimeAttribute>,
) -> Result<Input> {
    let inputs = Inputs {
        left: &left.node.output_schema(),
        right: &right.node.output_schema(),
        times,
    };
    let output_schema = inputs.output_schema(join_type);
    let mut conjuncts = Vec::new();
    split_conjunction(condition, &mut conjuncts);
    let mut equi_keys = Vec::new();
    let mut residual = Vec::new();
    let mut window = interval_join::Window::default();
    let context = if as_of.is_some() {
        Context::SnapshotCondition
    } else {
        Context::Scalar
    };
    for predicate in conjuncts {
        if as_of.is_none() && window.extract(&predicate, &inputs)? {
            continue;
        }
        let ty = infer(&predicate, &output_schema, context)?;
        if ty.ty.is_some_and(|ty| ty != LogicalType::Boolean) {
            return Err(invalid("JOIN ON requires a boolean expression"));
        }
        if let Some(key) = inputs.equi_key(&predicate) {
            if !equi_keys.contains(&key) {
                equi_keys.push(key);
            }
        } else {
            residual.push(predicate);
        }
    }
    let strategy = if let Some(time) = as_of {
        inputs.snapshot(join_type, time, &equi_keys, hint)?
    } else if hint.is_some() {
        return Err(invalid(
            "LOOKUP requires FOR SYSTEM_TIME AS OF a PROCTIME attribute",
        ));
    } else if let Some(bounds) = window.finish()? {
        if !left.mode.contains_only(&RowKind::Insert) || !right.mode.contains_only(&RowKind::Insert)
        {
            return Err(invalid("Interval join requires two insert-only inputs"));
        }
        JoinStrategy::Interval(bounds)
    } else {
        JoinStrategy::Regular
    };
    // Temporal and lookup joins forward the driving stream's changes.
    // Interval joins have already required two insert-only inputs.
    let changelog = match strategy {
        JoinStrategy::Regular => JoinChangelog::regular(join_type, left.mode, right.mode),
        _ => JoinChangelog {
            output: left.mode.clone(),
            left: left.mode,
            right: right.mode,
        },
    };
    let mode = changelog.output.clone();
    let spec = JoinSpec {
        join_type,
        equi_keys,
        non_equi_condition: conjunction(residual),
        changelog,
        output_schema,
    };
    let node = RelNode::LogicalJoin(Box::new(LogicalJoin {
        left: left.node,
        right: right.node,
        strategy,
        spec,
    }));
    Ok(Input { node, mode })
}

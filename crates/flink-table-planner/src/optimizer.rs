//! Ordered rewrites over resolved relational plans.

use crate::{BinaryOp, Expr, JoinStrategy, JoinType, RelNode, RelNode::*};
use flink_table_common::Schema;
use std::collections::HashSet;

pub trait OptimizeRule: Send + Sync {
    fn apply(&self, plan: RelNode) -> RelNode;
}

pub struct Optimizer {
    rules: Vec<Box<dyn OptimizeRule>>,
}

impl Default for Optimizer {
    fn default() -> Self {
        Self::with_rules(vec![
            Box::new(PushFilterIntoTableScanRule),
            Box::new(PruneColumnsRule),
        ])
    }
}

impl Optimizer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_rules(rules: Vec<Box<dyn OptimizeRule>>) -> Self {
        Self { rules }
    }

    pub fn optimize(&self, plan: RelNode) -> RelNode {
        self.rules.iter().fold(plan, |plan, rule| rule.apply(plan))
    }
}

pub struct PushFilterIntoTableScanRule;

impl OptimizeRule for PushFilterIntoTableScanRule {
    fn apply(&self, plan: RelNode) -> RelNode {
        push_filters(plan, Vec::new())
    }
}

pub(crate) fn split_conjunction(expr: Expr, out: &mut Vec<Expr>) {
    match expr {
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => {
            split_conjunction(*left, out);
            split_conjunction(*right, out);
        }
        other => out.push(other),
    }
}

pub(crate) fn conjunction(filters: Vec<Expr>) -> Option<Expr> {
    filters
        .into_iter()
        .reduce(|left, right| left.binary(BinaryOp::And, right))
}

/// Only pass through unambiguous field forwards. An OR stays intact even
/// when one side references a computed field.
fn remap(predicate: &Expr, expressions: &[Expr], output: &Schema) -> Option<Expr> {
    let mut mapped = predicate.clone();
    mapped
        .map_columns(&mut |col| {
            let mut matches = output
                .columns
                .iter()
                .enumerate()
                .filter(|(_, c)| c.name == col.name);
            let (index, _) = matches.next().ok_or(())?;
            if matches.next().is_some() {
                return Err(());
            }
            let Some(Expr::Column(source)) = expressions.get(index) else {
                return Err(());
            };
            *col = source.clone();
            Ok(())
        })
        .ok()?;
    Some(mapped)
}

fn push_filters(plan: RelNode, mut pending: Vec<Expr>) -> RelNode {
    let node = match plan {
        LogicalJoin(mut join) => {
            // A WHERE predicate on a null-extended side must stay above the
            // join. Filtering a version history before AS OF is also unsafe.
            let left = join.left.output_schema();
            let right = join.right.output_schema();
            let push_left = matches!(join.spec.join_type, JoinType::Inner | JoinType::Left);
            let push_right = matches!(join.spec.join_type, JoinType::Inner | JoinType::Right)
                && matches!(
                    join.strategy,
                    JoinStrategy::Regular | JoinStrategy::Interval(_)
                );
            let mut left_filters = Vec::new();
            let mut right_filters = Vec::new();
            for predicate in std::mem::take(&mut pending) {
                let mut names = HashSet::new();
                require(&predicate, &mut names);
                let belongs_to = |input: &Schema| {
                    !names.is_empty() && names.iter().all(|name| input.index_of(name).is_some())
                };
                if push_left && belongs_to(&left) {
                    left_filters.push(predicate);
                } else if push_right && belongs_to(&right) {
                    right_filters.push(predicate);
                } else {
                    pending.push(predicate);
                }
            }
            join.left = push_filters(join.left, left_filters);
            join.right = push_filters(join.right, right_filters);
            LogicalJoin(join)
        }
        LogicalFilter { input, predicate } => {
            split_conjunction(predicate, &mut pending);
            return push_filters(*input, pending);
        }
        LogicalTableScan {
            table,
            schema,
            projected_columns,
            mut pushed_filters,
        } => {
            pushed_filters.append(&mut pending);
            return LogicalTableScan {
                table,
                schema,
                projected_columns,
                pushed_filters: conjunction(pushed_filters).into_iter().collect(),
            };
        }
        LogicalProject {
            input,
            expressions,
            output_schema,
        } => {
            let mut forwarded = Vec::new();
            pending.retain(|predicate| {
                if let Some(mapped) = remap(predicate, &expressions, &output_schema) {
                    forwarded.push(mapped);
                    false
                } else {
                    true
                }
            });
            LogicalProject {
                input: Box::new(push_filters(*input, forwarded)),
                expressions,
                output_schema,
            }
        }
        // A filter on an aggregate's output must not change the rows it consumes.
        LogicalAggregate {
            input,
            group_keys,
            aggregates,
            output_schema,
        } => LogicalAggregate {
            input: Box::new(push_filters(*input, Vec::new())),
            group_keys,
            aggregates,
            output_schema,
        },
        LogicalWindowAggregate {
            input,
            time_col,
            window_size_ms,
            group_keys,
            aggregates,
            output_schema,
        } => LogicalWindowAggregate {
            input: Box::new(push_filters(*input, Vec::new())),
            time_col,
            window_size_ms,
            group_keys,
            aggregates,
            output_schema,
        },
        LogicalSink {
            input,
            target_table,
        } => LogicalSink {
            input: Box::new(push_filters(*input, Vec::new())),
            target_table,
        },
        leaf => leaf,
    };
    if let Some(predicate) = conjunction(pending) {
        LogicalFilter {
            input: Box::new(node),
            predicate,
        }
    } else {
        node
    }
}

pub struct PruneColumnsRule;

impl OptimizeRule for PruneColumnsRule {
    fn apply(&self, mut plan: RelNode) -> RelNode {
        let required = plan
            .output_schema()
            .columns
            .into_iter()
            .map(|col| col.name)
            .collect();
        prune(&mut plan, required);
        plan
    }
}

fn require(expr: &Expr, names: &mut HashSet<String>) {
    expr.visit(&mut |e| {
        if let Expr::Column(col) | Expr::Tumble { time_col: col, .. } = e {
            names.insert(col.name.clone());
        }
    });
}

fn prune(node: &mut RelNode, mut required: HashSet<String>) {
    match node {
        LogicalJoin(join) => {
            for key in &join.spec.equi_keys {
                required.extend([key.left.clone(), key.right.clone()]);
            }
            if let Some(condition) = &join.spec.non_equi_condition {
                require(condition, &mut required);
            }
            match &join.strategy {
                JoinStrategy::Interval(bounds) => {
                    required.extend([bounds.left_time.clone(), bounds.right_time.clone()]);
                }
                JoinStrategy::Temporal(temporal) => {
                    required.extend([temporal.left_time.clone(), temporal.right_time.clone()]);
                    required.extend(temporal.right_primary_key.iter().cloned());
                }
                JoinStrategy::Lookup(lookup) => {
                    required.insert(lookup.left_time.clone());
                }
                JoinStrategy::Regular => {}
            }
            // Children have disjoint names. Each retains the fields it needs
            // internally, which can include keys of an earlier join.
            prune(&mut join.left, required.clone());
            prune(&mut join.right, required);
            let left = join.left.output_schema();
            let right = join.right.output_schema();
            join.spec
                .output_schema
                .columns
                .retain(|c| left.index_of(&c.name).is_some() || right.index_of(&c.name).is_some());
        }
        LogicalSink { input, .. } => prune(input, required),
        LogicalFilter { input, predicate } => {
            require(predicate, &mut required);
            prune(input, required);
        }
        LogicalProject {
            input,
            expressions,
            output_schema,
        } => {
            // Trim intermediate projections in lockstep with their schema. A
            // retained expression must never reference a pruned source field.
            let mut inputs = HashSet::new();
            let mut columns = output_schema.columns.iter();
            expressions.retain(|expr| {
                let keep = columns
                    .next()
                    .is_some_and(|col| required.contains(&col.name));
                if keep {
                    require(expr, &mut inputs);
                }
                keep
            });
            output_schema
                .columns
                .retain(|col| required.contains(&col.name));
            if !output_schema
                .primary_key
                .iter()
                .all(|key| required.contains(key))
            {
                output_schema.primary_key.clear();
            }
            if output_schema
                .watermark_column
                .as_ref()
                .is_some_and(|col| !required.contains(col))
            {
                output_schema.watermark_column = None;
            }
            prune(input, inputs);
        }
        LogicalAggregate {
            input,
            group_keys,
            aggregates,
            output_schema,
        } => prune_group(
            input,
            group_keys,
            aggregates,
            output_schema,
            None,
            &required,
        ),
        LogicalWindowAggregate {
            input,
            group_keys,
            aggregates,
            output_schema,
            time_col,
            ..
        } => prune_group(
            input,
            group_keys,
            aggregates,
            output_schema,
            Some(time_col),
            &required,
        ),
        LogicalTableScan {
            schema,
            projected_columns,
            pushed_filters,
            ..
        } => {
            for expr in pushed_filters {
                require(expr, &mut required);
            }
            projected_columns.retain(|&idx| required.contains(&schema.columns[idx].name));
        }
        LogicalValues { .. } | LogicalCreateTable { .. } => {}
    }
}

fn prune_group(
    input: &mut RelNode,
    keys: &[Expr],
    aggregates: &mut Vec<Expr>,
    output: &mut Schema,
    time_col: Option<&String>,
    required: &HashSet<String>,
) {
    // Keys and window time determine the grouping even if not selected.
    let mut inputs: HashSet<_> = time_col.into_iter().cloned().collect();
    for key in keys {
        require(key, &mut inputs);
    }
    let mut fields = output.columns.iter().skip(keys.len());
    aggregates.retain(|expr| {
        let keep = fields
            .next()
            .is_some_and(|col| required.contains(&col.name));
        if keep {
            require(expr, &mut inputs);
        }
        keep
    });
    let mut index = 0;
    output.columns.retain(|col| {
        index += 1;
        index <= keys.len() || required.contains(&col.name)
    });
    prune(input, inputs);
}

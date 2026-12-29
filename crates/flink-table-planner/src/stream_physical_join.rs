//! Streaming join operators and the resolved metadata shared with logical planning.
//! Field names refer to the corresponding input's output schema. They stay valid
//! when projection pushdown changes the physical layout of either input.

use crate::{invalid, ExecNode, Expr, JoinType, LookupConfig, RelNode};
use flink_table_common::{ChangelogMode, RowKind, Schema};
use rh_common_error::Result;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinKey {
    pub left: String,
    pub right: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinChangelog {
    pub left: ChangelogMode,
    pub right: ChangelogMode,
    pub output: ChangelogMode,
}

impl JoinChangelog {
    /// Matching a previously unmatched outer row can retract its null-padded
    /// result. Updates on either side can also change a row's matching set.
    pub fn regular(join_type: JoinType, left: ChangelogMode, right: ChangelogMode) -> Self {
        let output = if join_type == JoinType::Inner
            && left.contains_only(&RowKind::Insert)
            && right.contains_only(&RowKind::Insert)
        {
            ChangelogMode::insert_only()
        } else {
            ChangelogMode::all()
        };
        Self {
            left,
            right,
            output,
        }
    }

    pub fn produces_retractions(&self) -> bool {
        self.output.contains(&RowKind::UpdateBefore) || self.output.contains(&RowKind::Delete)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct JoinSpec {
    pub join_type: JoinType,
    pub equi_keys: Vec<JoinKey>,
    pub non_equi_condition: Option<Expr>,
    pub changelog: JoinChangelog,
    pub output_schema: Schema,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeAttribute {
    EventTime,
    ProcessingTime,
}

/// Inclusive limits on left_time - right_time, in milliseconds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntervalBounds {
    pub time_attribute: TimeAttribute,
    pub left_time: String,
    pub right_time: String,
    pub lower_bound_ms: i64,
    pub upper_bound_ms: i64,
}

impl IntervalBounds {
    /// Inclusive (lower, upper) for operators that probe the right stream
    /// over `left_time + lower <= right_time <= left_time + upper`.
    pub fn right_relative_bounds_ms(&self) -> Result<(i64, i64)> {
        let negate = |n: i64| {
            n.checked_neg()
                .ok_or_else(|| invalid("reversing interval join bounds overflows milliseconds"))
        };
        Ok((negate(self.upper_bound_ms)?, negate(self.lower_bound_ms)?))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemporalJoinSpec {
    pub left_time: String,
    pub right_time: String,
    pub right_primary_key: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LookupJoinSpec {
    pub left_time: String,
    pub config: LookupConfig,
}

/// Chosen at resolution time so that lowering a validated RelNode stays infallible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JoinStrategy {
    Regular,
    Interval(IntervalBounds),
    Temporal(TemporalJoinSpec),
    Lookup(LookupJoinSpec),
}

#[derive(Debug, Clone, PartialEq)]
pub struct LogicalJoin {
    pub left: RelNode,
    pub right: RelNode,
    pub spec: JoinSpec,
    pub strategy: JoinStrategy,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StreamPhysicalJoin {
    pub left: ExecNode,
    pub right: ExecNode,
    pub spec: JoinSpec,
}

impl StreamPhysicalJoin {
    /// Resolve key positions against the final input layouts after pruning.
    pub fn key_indices(&self) -> Result<(Vec<usize>, Vec<usize>)> {
        let left = self.left.output_schema();
        let right = self.right.output_schema();
        let index = |schema: &Schema, name: &str| {
            schema
                .index_of(name)
                .ok_or_else(|| invalid(format!("missing join key {name} in physical input")))
        };
        self.spec
            .equi_keys
            .iter()
            .map(|key| Ok((index(&left, &key.left)?, index(&right, &key.right)?)))
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct StreamPhysicalIntervalJoin {
    pub join: StreamPhysicalJoin,
    pub bounds: IntervalBounds,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StreamPhysicalTemporalJoin {
    pub join: StreamPhysicalJoin,
    pub temporal: TemporalJoinSpec,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StreamPhysicalLookupJoin {
    pub join: StreamPhysicalJoin,
    pub lookup: LookupJoinSpec,
}

impl StreamPhysicalLookupJoin {
    /// Each left field supplies the equality constraint on its dimension field.
    pub fn lookup_keys(&self) -> &[JoinKey] {
        &self.join.spec.equi_keys
    }
}

impl LogicalJoin {
    pub(crate) fn into_exec(self) -> ExecNode {
        let join = StreamPhysicalJoin {
            left: self.left.into(),
            right: self.right.into(),
            spec: self.spec,
        };
        match self.strategy {
            JoinStrategy::Regular => ExecNode::StreamPhysicalJoin(Box::new(join)),
            JoinStrategy::Interval(bounds) => {
                ExecNode::StreamPhysicalIntervalJoin(Box::new(StreamPhysicalIntervalJoin {
                    join,
                    bounds,
                }))
            }
            JoinStrategy::Temporal(temporal) => {
                ExecNode::StreamPhysicalTemporalJoin(Box::new(StreamPhysicalTemporalJoin {
                    join,
                    temporal,
                }))
            }
            JoinStrategy::Lookup(lookup) => {
                ExecNode::StreamPhysicalLookupJoin(Box::new(StreamPhysicalLookupJoin {
                    join,
                    lookup,
                }))
            }
        }
    }
}

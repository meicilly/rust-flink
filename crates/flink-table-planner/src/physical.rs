//! Lowering to stream execution operators. DDL remains a catalog operation.

use crate::{
    BinaryOp, Expr, RelNode, StreamPhysicalIntervalJoin, StreamPhysicalJoin,
    StreamPhysicalLookupJoin, StreamPhysicalTemporalJoin,
};
use flink_table_common::{CatalogTable, ObjectIdentifier, Schema};

#[derive(Debug, Clone, PartialEq)]
pub enum ExecNode {
    StreamPhysicalJoin(Box<StreamPhysicalJoin>),
    StreamPhysicalIntervalJoin(Box<StreamPhysicalIntervalJoin>),
    StreamPhysicalTemporalJoin(Box<StreamPhysicalTemporalJoin>),
    StreamPhysicalLookupJoin(Box<StreamPhysicalLookupJoin>),
    StreamExecTableSourceScan {
        table: ObjectIdentifier,
        schema: Schema,
        projected_columns: Vec<usize>,
        pushed_filters: Vec<Expr>,
    },
    StreamExecCalc {
        input: Box<ExecNode>,
        predicate: Option<Expr>,
        expressions: Vec<Expr>,
        output_schema: Schema,
    },
    StreamExecGroupAggregate {
        input: Box<ExecNode>,
        group_keys: Vec<Expr>,
        aggregates: Vec<Expr>,
        output_schema: Schema,
    },
    StreamExecWindowAggregate {
        input: Box<ExecNode>,
        time_col: String,
        window_size_ms: u64,
        group_keys: Vec<Expr>,
        aggregates: Vec<Expr>,
        output_schema: Schema,
    },
    StreamExecSink {
        target_table: ObjectIdentifier,
        input: Box<ExecNode>,
    },
    StreamExecValues {
        rows: Vec<Vec<Expr>>,
        output_schema: Schema,
    },
    CreateTable {
        table: ObjectIdentifier,
        definition: CatalogTable,
    },
}

impl RelNode {
    pub fn to_exec(&self) -> ExecNode {
        self.clone().into()
    }
}

impl From<RelNode> for ExecNode {
    fn from(plan: RelNode) -> Self {
        use RelNode::*;
        match plan {
            LogicalJoin(join) => join.into_exec(),
            LogicalTableScan {
                table,
                schema,
                projected_columns,
                pushed_filters,
            } => Self::StreamExecTableSourceScan {
                table,
                schema,
                projected_columns,
                pushed_filters,
            },
            LogicalProject {
                input,
                expressions,
                output_schema,
            } => Self::calc(*input, expressions, output_schema),
            filter @ LogicalFilter { .. } => {
                let schema = filter.output_schema();
                let expressions = schema
                    .columns
                    .iter()
                    .map(|c| Expr::column(&c.name))
                    .collect();
                Self::calc(filter, expressions, schema)
            }
            LogicalAggregate {
                input,
                group_keys,
                aggregates,
                output_schema,
            } => Self::StreamExecGroupAggregate {
                input: Box::new((*input).into()),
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
            } => Self::StreamExecWindowAggregate {
                input: Box::new((*input).into()),
                time_col,
                window_size_ms,
                group_keys,
                aggregates,
                output_schema,
            },
            LogicalSink {
                target_table,
                input,
            } => Self::StreamExecSink {
                target_table,
                input: Box::new((*input).into()),
            },
            LogicalValues {
                rows,
                output_schema,
            } => Self::StreamExecValues {
                rows,
                output_schema,
            },
            LogicalCreateTable { table, definition } => Self::CreateTable { table, definition },
        }
    }
}

impl ExecNode {
    /// Field order seen by the parent operator, including scan projection.
    pub fn output_schema(&self) -> Schema {
        match self {
            Self::StreamExecTableSourceScan {
                schema,
                projected_columns,
                ..
            } => crate::logical::scan_output(schema, projected_columns),
            Self::StreamExecCalc { output_schema, .. }
            | Self::StreamExecGroupAggregate { output_schema, .. }
            | Self::StreamExecWindowAggregate { output_schema, .. }
            | Self::StreamExecValues { output_schema, .. } => output_schema.clone(),
            Self::StreamPhysicalJoin(n) => n.spec.output_schema.clone(),
            Self::StreamPhysicalIntervalJoin(n) => n.join.spec.output_schema.clone(),
            Self::StreamPhysicalTemporalJoin(n) => n.join.spec.output_schema.clone(),
            Self::StreamPhysicalLookupJoin(n) => n.join.spec.output_schema.clone(),
            Self::StreamExecSink { input, .. } => input.output_schema(),
            Self::CreateTable { definition, .. } => definition.schema.clone(),
        }
    }

    // Calc evaluates its predicate on the input row before projecting.
    fn calc(mut node: RelNode, expressions: Vec<Expr>, output_schema: Schema) -> Self {
        let mut predicate = None;
        while let RelNode::LogicalFilter {
            input,
            predicate: next,
        } = node
        {
            predicate = Some(match predicate {
                Some(prev) => next.binary(BinaryOp::And, prev),
                None => next,
            });
            node = *input;
        }
        Self::StreamExecCalc {
            input: Box::new(node.into()),
            predicate,
            expressions,
            output_schema,
        }
    }
}

use crate::{Expr, LogicalJoin};
use flink_table_common::{CatalogTable, ObjectIdentifier, Schema};

pub(crate) fn scan_output(schema: &Schema, projected_columns: &[usize]) -> Schema {
    Schema::new(
        projected_columns
            .iter()
            .map(|&i| schema.columns[i].clone())
            .collect(),
    )
}

/// Resolved expressions refer to columns by name. A scan always retains the
/// catalog schema, even after projection onto a subset of its field indices.
#[derive(Debug, Clone, PartialEq)]
pub enum RelNode {
    LogicalJoin(Box<LogicalJoin>),
    LogicalTableScan {
        table: ObjectIdentifier,
        schema: Schema,
        projected_columns: Vec<usize>,
        pushed_filters: Vec<Expr>,
    },
    LogicalFilter {
        input: Box<RelNode>,
        predicate: Expr,
    },
    LogicalProject {
        input: Box<RelNode>,
        expressions: Vec<Expr>,
        output_schema: Schema,
    },
    /// The output row contains the group keys followed by aggregate results.
    LogicalAggregate {
        input: Box<RelNode>,
        group_keys: Vec<Expr>,
        aggregates: Vec<Expr>,
        output_schema: Schema,
    },
    /// A selected window timestamp follows the regular aggregate fields.
    LogicalWindowAggregate {
        input: Box<RelNode>,
        time_col: String,
        window_size_ms: u64,
        group_keys: Vec<Expr>,
        aggregates: Vec<Expr>,
        output_schema: Schema,
    },
    LogicalSink {
        target_table: ObjectIdentifier,
        input: Box<RelNode>,
    },
    LogicalValues {
        rows: Vec<Vec<Expr>>,
        output_schema: Schema,
    },
    /// Planning DDL never mutates the catalog.
    LogicalCreateTable {
        table: ObjectIdentifier,
        definition: CatalogTable,
    },
}

impl RelNode {
    pub fn table_scan(table: ObjectIdentifier, schema: Schema) -> Self {
        Self::LogicalTableScan {
            table,
            projected_columns: (0..schema.columns.len()).collect(),
            schema,
            pushed_filters: Vec::new(),
        }
    }

    pub fn output_schema(&self) -> Schema {
        match self {
            Self::LogicalJoin(join) => join.spec.output_schema.clone(),
            Self::LogicalTableScan {
                schema,
                projected_columns,
                ..
            } => scan_output(schema, projected_columns),
            Self::LogicalProject { output_schema, .. }
            | Self::LogicalAggregate { output_schema, .. }
            | Self::LogicalWindowAggregate { output_schema, .. }
            | Self::LogicalValues { output_schema, .. } => output_schema.clone(),
            Self::LogicalFilter { input, .. } | Self::LogicalSink { input, .. } => {
                input.output_schema()
            }
            Self::LogicalCreateTable { definition, .. } => definition.schema.clone(),
        }
    }
}

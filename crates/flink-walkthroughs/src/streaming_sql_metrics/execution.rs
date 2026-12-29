//! Bind only the operators and expressions used by METRICS_SQL. SQL columns
//! are named, but runtime indices are relative to each operator's input.

use super::WATERMARK_DELAY_MS;
use crate::invalid_data;
use flink_core::Watermark;
use flink_table_api::{Result, TableEnvironment, TableResult};
use flink_table_common::{FieldValue, Schema};
use flink_table_planner::{AggregateFunction, BinaryOp, ExecNode, Expr};
use flink_table_runtime::{
    AggregateCall, BinaryOp as CalcOp, CalcOperator, Expr as CalcExpr,
    TumbleWindowAggregateOperator,
};

fn index(schema: &Schema, name: &str) -> Result<usize> {
    schema
        .index_of(name)
        .ok_or_else(|| invalid_data(format!("missing column {name}")))
}

fn column(schema: &Schema, expression: &Expr) -> Result<usize> {
    let Expr::Column(name) = expression else {
        return Err(invalid_data(format!("expected a column, got {expression}")));
    };
    index(schema, &name.name)
}

fn aggregate(schema: &Schema, expression: &Expr) -> Result<AggregateCall> {
    let Expr::Aggregate { function, argument } = expression else {
        return Err(invalid_data("expected a metric aggregate"));
    };
    match function {
        AggregateFunction::Count if **argument == Expr::Wildcard => Ok(AggregateCall::CountStar),
        AggregateFunction::Sum => Ok(AggregateCall::Sum(column(schema, argument)?)),
        AggregateFunction::Min => Ok(AggregateCall::Min(column(schema, argument)?)),
        AggregateFunction::Max => Ok(AggregateCall::Max(column(schema, argument)?)),
        _ => Err(invalid_data(format!(
            "unsupported metric aggregate {expression}"
        ))),
    }
}

pub(super) async fn execute(env: &TableEnvironment, plan: &ExecNode) -> Result<(TableResult, u64)> {
    let ExecNode::StreamExecSink {
        target_table,
        input,
    } = plan
    else {
        return Err(invalid_data("expected a metric summary sink"));
    };
    let ExecNode::StreamExecCalc {
        input,
        predicate: None,
        expressions,
        output_schema,
    } = &**input
    else {
        return Err(invalid_data("expected the SELECT projection"));
    };
    let ExecNode::StreamExecWindowAggregate {
        input,
        group_keys,
        aggregates,
        time_col,
        window_size_ms,
        output_schema: grouped,
    } = &**input
    else {
        return Err(invalid_data("expected a TUMBLE aggregate"));
    };
    let ExecNode::StreamExecTableSourceScan {
        table,
        schema,
        projected_columns,
        pushed_filters,
    } = &**input
    else {
        return Err(invalid_data("expected a request metrics scan"));
    };

    // Apply the pushed predicate on the full input, then prune scan columns.
    let [Expr::Binary {
        left,
        op: BinaryOp::Lt,
        right,
    }] = pushed_filters.as_slice()
    else {
        return Err(invalid_data("expected a pushed HTTP status filter"));
    };
    let Expr::Literal(limit) = &**right else {
        return Err(invalid_data("expected a literal status limit"));
    };
    let filter = CalcExpr::Column(column(schema, left)?)
        .binary(CalcOp::Lt, CalcExpr::Literal(limit.clone()));
    let scan = CalcOperator::new(
        Some(filter),
        projected_columns
            .iter()
            .copied()
            .map(CalcExpr::Column)
            .collect(),
    );

    let projected = input.output_schema();
    let keys = group_keys
        .iter()
        .map(|e| column(&projected, e))
        .collect::<Result<_>>()?;
    let calls = aggregates
        .iter()
        .map(|e| aggregate(&projected, e))
        .collect::<Result<_>>()?;
    let size = i64::try_from(*window_size_ms).map_err(|_| invalid_data("window size overflow"))?;
    let mut windows =
        TumbleWindowAggregateOperator::new(keys, calls, index(&projected, time_col)?, size, 0)?;

    // Runtime fields are keys, aggregates, start and end. The planner's
    // projection moves start next to service and omits the unselected end.
    let projection = expressions
        .iter()
        .map(|e| column(grouped, e).map(CalcExpr::Column))
        .collect::<Result<_>>()?;
    let select = CalcOperator::new(None, projection);
    let rowtime = schema
        .watermark_column
        .as_deref()
        .ok_or_else(|| invalid_data("metrics source needs a watermark"))?;
    let clock = index(schema, rowtime)?;
    let mut completed = Vec::new();
    for row in env.from_table(&table.object).await?.execute().rows() {
        if let Some(projected) = scan.process(row)? {
            windows.process(&projected)?;
        }
        // Watermarks belong to the source. Even a filtered response advances time.
        let Some(FieldValue::Timestamp(timestamp)) = row.get(clock) else {
            return Err(invalid_data("expected a metric event timestamp"));
        };
        completed.extend(windows.advance_watermark(timestamp.saturating_sub(WATERMARK_DELAY_MS))?);
    }
    completed.extend(windows.advance_watermark(Watermark::MAX_WATERMARK.0)?);
    let rows = completed
        .iter()
        .filter_map(|row| select.process(row).transpose())
        .collect::<Result<_>>()?;
    env.from_values(output_schema.clone(), rows)?
        .execute_insert(&target_table.object)
        .await?;
    let result = env.from_table(&target_table.object).await?.execute();
    Ok((result, windows.num_late_records_dropped()))
}

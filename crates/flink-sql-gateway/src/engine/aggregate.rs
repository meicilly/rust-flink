use super::{
    calculate,
    expression::{lower, project},
    invalid, Batch,
};
use flink_core::Watermark;
use flink_table_common::{FieldValue, RowData, Schema};
use flink_table_planner::{AggregateFunction, Expr as SqlExpr};
use flink_table_runtime::{
    encode_key, AggregateCall, BinaryOp, CalcOperator, ChangelogSinkMaterializer, Expr,
    GroupAggregateOperator, TumbleWindowAggregateOperator,
};
use rh_common_error::Result;
use tokio::task::consume_budget;

/// Project computed keys and arguments before invoking the index-based
/// operators. Project again afterwards to match the planner's row layout.
pub(super) async fn execute(
    batch: Batch,
    keys: &[SqlExpr],
    aggregates: &[SqlExpr],
    schema: &Schema,
    window: Option<(&str, u64)>,
    changelog: bool,
) -> Result<Batch> {
    let mut inputs = project(keys, &batch.schema)?;
    let key_indices: Vec<_> = (0..keys.len()).collect();
    let mut output: Vec<_> = key_indices.iter().copied().map(Expr::Column).collect();
    let mut calls = Vec::new();
    for expr in aggregates {
        let SqlExpr::Aggregate { function, argument } = expr else {
            return Err(invalid("Expected aggregate call"));
        };
        let result = Expr::Column(keys.len() + calls.len());
        let column = &schema.columns[output.len()];
        if **argument == SqlExpr::Wildcard {
            calls.push(AggregateCall::CountStar);
            output.push(result);
            continue;
        }
        let arg = lower(argument, &batch.schema)?;
        let index = inputs
            .iter()
            .position(|input| *input == arg)
            .unwrap_or_else(|| {
                inputs.push(arg);
                inputs.len() - 1
            });
        use AggregateFunction::*;
        let call = match function {
            Sum | Avg => AggregateCall::Sum(index),
            Count => AggregateCall::Count(index),
            Min => AggregateCall::Min(index),
            Max => AggregateCall::Max(index),
        };
        calls.push(call);
        // Runtime SUM widens to BIGINT/DOUBLE. The SQL planner retains the
        // argument type, including for expressions over aggregate results.
        let result = match function {
            Sum => result.cast(column.data_type.clone()),
            Avg => {
                let count = Expr::Column(keys.len() + calls.len());
                calls.push(AggregateCall::Count(index));
                result
                    .binary(BinaryOp::Div, count)
                    .cast(column.data_type.clone())
            }
            _ => result,
        };
        output.push(result);
    }

    let raw = if let Some((time, size)) = window {
        let time_index = inputs.len();
        inputs.push(lower(&SqlExpr::column(time), &batch.schema)?);
        let calc = CalcOperator::new(None, inputs);
        if output.len() < schema.columns.len() {
            // Runtime appends [window_start, window_end); SQL exposes the
            // start only when the SELECT list contains the TUMBLE expression.
            output.push(Expr::Column(key_indices.len() + calls.len()));
        }
        let size =
            i64::try_from(size).map_err(|_| invalid("TUMBLE interval exceeds i64 milliseconds"))?;
        let mut op = TumbleWindowAggregateOperator::new(key_indices, calls, time_index, size, 0)?;
        for row in batch.rows {
            consume_budget().await;
            if let Some(input) = calc.process(&row)? {
                op.process(&input)?;
            }
        }
        // The source is bounded and not necessarily ordered by event time.
        op.advance_watermark(Watermark::MAX_WATERMARK.0)?
    } else {
        grouped(
            batch.rows,
            CalcOperator::new(None, inputs),
            key_indices,
            calls,
            changelog,
        )
        .await?
    };
    calculate(&raw, None, output, schema.clone()).await
}

async fn grouped(
    rows: Vec<RowData>,
    calc: CalcOperator,
    keys: Vec<usize>,
    calls: Vec<AggregateCall>,
    changelog: bool,
) -> Result<Vec<RowData>> {
    let mut op = GroupAggregateOperator::new(keys.clone(), calls.clone(), true)?;
    // A sink PK cannot contain NULL or have zero components. Encode the SQL
    // grouping tuple as a single non-null, collision-free key, including for
    // the global group. The final projection removes this private column.
    let mut sink = if changelog {
        None
    } else {
        Some(ChangelogSinkMaterializer::new(vec![
            keys.len() + calls.len(),
        ])?)
    };
    let mut changes = Vec::new();
    for row in rows {
        consume_budget().await;
        let Some(input) = calc.process(&row)? else {
            continue;
        };
        for mut change in op.process(&input)? {
            if let Some(sink) = &mut sink {
                let key = encode_key(&change, &keys)?;
                change.fields.push(FieldValue::VarBinary(key));
                sink.process(&change)?;
            } else {
                changes.push(change);
            }
        }
    }
    // SQL's ungrouped aggregate produces one row even on an empty relation.
    if keys.is_empty() && op.num_groups()? == 0 {
        let fields = calls
            .iter()
            .map(|call| match call {
                AggregateCall::CountStar | AggregateCall::Count(_) => FieldValue::BigInt(0),
                _ => FieldValue::Null,
            })
            .collect();
        changes.push(RowData::insert(fields));
        Ok(changes)
    } else if let Some(sink) = sink {
        sink.current_view()
    } else {
        Ok(changes)
    }
}

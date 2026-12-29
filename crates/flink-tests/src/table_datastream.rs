//! Joint `DataStream` + `TableEnvironment` / `Planner` / `Optimizer` / `flink-table-runtime`
//! execution helpers and binary row verification utilities.

use flink_core::{OperatorID, StreamRecord, Watermark};
use flink_state::{BarrierOptions, CheckpointBarrier};
use flink_streaming_runtime::{StreamElement, StreamOperatorTestHarness};
use flink_table_api::{
    FieldValue::{BigInt, Null, Timestamp, VarChar},
    RowData, RowKind, Schema, TableEnvironment,
};
use flink_table_planner::{
    AggregateFunction as PlanAggFn, BinaryOp as PlanBinOp, ExecNode, Expr as PlanExpr, Optimizer,
    Planner,
};
use flink_table_runtime::{
    encode_key, AggregateCall, BinaryOp as CalcBinOp, BinaryRowData, CalcOperator,
    ChangelogSinkMaterializer, Expr as CalcExpr, GroupAggregateOperator,
    TumbleWindowAggregateOperator,
};
use rh_common_error::{ErrorCode, Result, RhError};

/// Domain event shared between `DataStream` pipelines and `Table/SQL` execution tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TradeEvent {
    pub ts_ms: i64,
    pub account: String,
    pub amount: Option<i64>,
    pub kind: RowKind,
}

impl TradeEvent {
    pub fn insert(ts_ms: i64, account: &str, amount: Option<i64>) -> Self {
        Self {
            ts_ms,
            account: account.into(),
            amount,
            kind: RowKind::Insert,
        }
    }

    pub fn with_kind(kind: RowKind, ts_ms: i64, account: &str, amount: Option<i64>) -> Self {
        Self {
            ts_ms,
            account: account.into(),
            amount,
            kind,
        }
    }

    pub fn to_row_data(&self) -> RowData {
        let amt = match self.amount {
            Some(v) => BigInt(v),
            None => Null,
        };
        RowData::with_kind(
            self.kind,
            vec![Timestamp(self.ts_ms), VarChar(self.account.clone()), amt],
        )
    }
}

/// Execution artifacts captured when running a planned & optimized SQL `GROUP BY` pipeline.
#[derive(Debug, Clone, PartialEq)]
pub struct PlannedSqlGroupOutput {
    pub logical_explain: String,
    pub optimized_explain: String,
    pub physical_explain: String,
    pub changelog: Vec<RowData>,
    pub materialized_view: Vec<RowData>,
    pub binary_roundtrip_verified: usize,
}

fn column_index(schema: &Schema, expr: &PlanExpr) -> Result<usize> {
    let PlanExpr::Column(ident) = expr else {
        return Err(RhError::new(
            ErrorCode::Config,
            format!("expected planner column reference, got {expr}"),
        ));
    };
    schema
        .index_of(&ident.name)
        .ok_or_else(|| RhError::new(ErrorCode::Config, format!("unknown column {}", ident.name)))
}

fn translate_calc_expr(schema: &Schema, expr: &PlanExpr) -> Result<CalcExpr> {
    match expr {
        PlanExpr::Column(_) => Ok(CalcExpr::Column(column_index(schema, expr)?)),
        PlanExpr::Literal(val) => Ok(CalcExpr::Literal(val.clone())),
        PlanExpr::Binary { left, op, right } => {
            let l = translate_calc_expr(schema, left)?;
            let r = translate_calc_expr(schema, right)?;
            let calc_op = match op {
                PlanBinOp::Eq => CalcBinOp::Eq,
                PlanBinOp::NotEq => CalcBinOp::Ne,
                PlanBinOp::Lt => CalcBinOp::Lt,
                PlanBinOp::LtEq => CalcBinOp::Le,
                PlanBinOp::Gt => CalcBinOp::Gt,
                PlanBinOp::GtEq => CalcBinOp::Ge,
                PlanBinOp::And => CalcBinOp::And,
                PlanBinOp::Or => CalcBinOp::Or,
                PlanBinOp::Add => CalcBinOp::Add,
                PlanBinOp::Subtract => CalcBinOp::Sub,
                PlanBinOp::Multiply => CalcBinOp::Mul,
                PlanBinOp::Divide => CalcBinOp::Div,
            };
            Ok(l.binary(calc_op, r))
        }
        other => Err(RhError::new(
            ErrorCode::Config,
            format!("unsupported planner scalar expression {other}"),
        )),
    }
}

fn translate_aggregates(
    schema: &Schema,
    group_keys: &[PlanExpr],
    aggregates: &[PlanExpr],
) -> Result<(Vec<usize>, Vec<AggregateCall>)> {
    let keys = group_keys
        .iter()
        .map(|k| column_index(schema, k))
        .collect::<Result<Vec<_>>>()?;
    let mut calls = Vec::with_capacity(aggregates.len());
    for agg in aggregates {
        let call = match agg {
            PlanExpr::Aggregate {
                function: PlanAggFn::Sum,
                argument,
            } => AggregateCall::Sum(column_index(schema, argument)?),
            PlanExpr::Aggregate {
                function: PlanAggFn::Count,
                argument,
            } if **argument == PlanExpr::Wildcard => AggregateCall::CountStar,
            PlanExpr::Aggregate {
                function: PlanAggFn::Count,
                argument,
            } => AggregateCall::Count(column_index(schema, argument)?),
            PlanExpr::Aggregate {
                function: PlanAggFn::Min,
                argument,
            } => AggregateCall::Min(column_index(schema, argument)?),
            PlanExpr::Aggregate {
                function: PlanAggFn::Max,
                argument,
            } => AggregateCall::Max(column_index(schema, argument)?),
            other => {
                return Err(RhError::new(
                    ErrorCode::Config,
                    format!("unsupported aggregate expression {other}"),
                ))
            }
        };
        calls.push(call);
    }
    Ok((keys, calls))
}

// Predicates use the original column positions, whereas downstream operators
// consume the pruned schema. Preserve this order for both kinds of aggregate.
fn translate_scan(scan: ExecNode) -> Result<(String, Schema, CalcOperator)> {
    let ExecNode::StreamExecTableSourceScan {
        table: source_id,
        schema: scan_schema,
        projected_columns,
        pushed_filters,
    } = scan
    else {
        return Err(RhError::new(
            ErrorCode::Config,
            "expected StreamExecTableSourceScan",
        ));
    };

    let scan_predicate = pushed_filters
        .iter()
        .map(|f| translate_calc_expr(&scan_schema, f))
        .try_fold(None, |acc: Option<CalcExpr>, next| -> Result<_> {
            let expr = next?;
            Ok(Some(match acc {
                Some(prev) => prev.binary(CalcBinOp::And, expr),
                None => expr,
            }))
        })?;
    let scan_calc = CalcOperator::new(
        scan_predicate,
        projected_columns
            .iter()
            .copied()
            .map(CalcExpr::Column)
            .collect(),
    );
    let projected_schema = Schema::new(
        projected_columns
            .iter()
            .map(|&idx| scan_schema.columns[idx].clone())
            .collect(),
    );
    Ok((source_id.object, projected_schema, scan_calc))
}

/// Plan, optimize, and execute a streaming `INSERT INTO <sink> SELECT ... GROUP BY ...` statement
/// using `flink-table-planner` + `flink-table-runtime` operators, verifying [`BinaryRowData`]
/// binary wire encoding on every emitted changelog row and writing the materialized upsert result
/// back into `env`.
pub async fn execute_planned_group_aggregate(
    env: &TableEnvironment,
    sql: &str,
    sink_key_column: &str,
) -> Result<PlannedSqlGroupOutput> {
    let catalog = env.catalog(&env.current_catalog())?;
    let planner = Planner::new(catalog.as_ref());
    let logical = planner.plan_sql(sql).await?;
    let logical_explain = logical.explain();
    let optimized = Optimizer::default().optimize(logical);
    let optimized_explain = optimized.explain();
    let exec_plan = optimized.to_exec();
    let physical_explain = exec_plan.explain();

    let ExecNode::StreamExecSink {
        target_table,
        input,
    } = exec_plan
    else {
        return Err(RhError::new(ErrorCode::Config, "expected StreamExecSink"));
    };

    let (post_calc, agg_node, output_schema) = match *input {
        ExecNode::StreamExecCalc {
            input: inner,
            predicate,
            expressions,
            output_schema,
        } => (Some((predicate, expressions)), *inner, output_schema),
        other => {
            let schema = match &other {
                ExecNode::StreamExecGroupAggregate { output_schema, .. } => output_schema.clone(),
                _ => {
                    return Err(RhError::new(
                        ErrorCode::Config,
                        "expected StreamExecGroupAggregate",
                    ))
                }
            };
            (None, other, schema)
        }
    };

    let ExecNode::StreamExecGroupAggregate {
        input: scan_box,
        group_keys,
        aggregates,
        output_schema: agg_schema,
    } = agg_node
    else {
        return Err(RhError::new(
            ErrorCode::Config,
            "expected StreamExecGroupAggregate",
        ));
    };

    let (source, projected_schema, scan_calc) = translate_scan(*scan_box)?;
    let (key_indices, agg_calls) =
        translate_aggregates(&projected_schema, &group_keys, &aggregates)?;
    let mut group_op = GroupAggregateOperator::new(key_indices, agg_calls, true)?;

    let post_project = match post_calc {
        Some((pred, exprs)) => {
            let p = pred
                .as_ref()
                .map(|e| translate_calc_expr(&agg_schema, e))
                .transpose()?;
            let cols = exprs
                .iter()
                .map(|e| translate_calc_expr(&agg_schema, e))
                .collect::<Result<Vec<_>>>()?;
            Some(CalcOperator::new(p, cols))
        }
        None => None,
    };

    let sink_key_idx = output_schema
        .index_of(sink_key_column)
        .ok_or_else(|| RhError::new(ErrorCode::Config, "missing sink key column"))?;
    let mut materializer = ChangelogSinkMaterializer::new(vec![sink_key_idx])?;

    let source_rows = env.from_table(&source).await?.execute();
    let mut changelog = Vec::new();
    let mut binary_roundtrip_verified = 0usize;

    for row in source_rows.rows() {
        let Some(scanned) = scan_calc.process(row)? else {
            continue;
        };
        for agg_out in group_op.process(&scanned)? {
            let projected = match &post_project {
                Some(calc) => {
                    let Some(r) = calc.process(&agg_out)? else {
                        continue;
                    };
                    r
                }
                None => agg_out,
            };

            // Verify BinaryRowData wire encoding & zero-copy ordered key encoding parity.
            let encoded = BinaryRowData::encode(&projected, &output_schema)?;
            let reparsed = BinaryRowData::from_bytes(encoded.into_bytes(), &output_schema)?;
            if reparsed.decode()? != projected {
                return Err(RhError::new(
                    ErrorCode::Serialization,
                    "BinaryRowData round-trip mismatch",
                ));
            }
            if reparsed.encode_key(&[sink_key_idx])? != encode_key(&projected, &[sink_key_idx])? {
                return Err(RhError::new(
                    ErrorCode::Serialization,
                    "BinaryRowData::encode_key mismatch with encode_key",
                ));
            }
            binary_roundtrip_verified += 1;

            materializer.process(&projected)?;
            changelog.push(projected);
        }
    }

    let materialized_view = materializer.current_view()?;
    env.from_values(output_schema, materialized_view.clone())?
        .execute_insert(&target_table.object)
        .await?;

    Ok(PlannedSqlGroupOutput {
        logical_explain,
        optimized_explain,
        physical_explain,
        changelog,
        materialized_view,
        binary_roundtrip_verified,
    })
}

/// Compile and execute a SQL `TUMBLE` window query through [`TumbleWindowAggregateOperator`]
/// with an optional mid-stream checkpoint & operator crash/restore cut at `checkpoint_after`.
/// The runtime uses zero allowed lateness. `window_offset_ms` shifts the window boundaries.
pub async fn execute_planned_tumble_window(
    env: &TableEnvironment,
    sql: &str,
    window_offset_ms: i64,
    watermarks_before_cut: &[i64],
    watermarks_after_cut: &[i64],
    checkpoint_after: Option<usize>,
) -> Result<(Vec<RowData>, u64)> {
    let catalog = env.catalog(&env.current_catalog())?;
    let plan = Planner::new(catalog.as_ref()).plan_exec(sql).await?;
    let ExecNode::StreamExecSink {
        target_table,
        input,
    } = plan
    else {
        return Err(RhError::new(
            ErrorCode::Config,
            "expected StreamExecSink for window query",
        ));
    };
    let ExecNode::StreamExecWindowAggregate {
        input: scan_box,
        time_col,
        window_size_ms,
        group_keys,
        aggregates,
        output_schema,
    } = *input
    else {
        return Err(RhError::new(
            ErrorCode::Config,
            "expected StreamExecWindowAggregate",
        ));
    };
    let (source, scan_schema, scan_calc) = translate_scan(*scan_box)?;
    let time_idx = scan_schema
        .index_of(&time_col)
        .ok_or_else(|| RhError::new(ErrorCode::Config, "missing window time column"))?;
    let (keys, calls) = translate_aggregates(&scan_schema, &group_keys, &aggregates)?;
    let op_id = OperatorID::from_bytes([0x55; 16]);
    let make_harness = || -> Result<StreamOperatorTestHarness<TumbleWindowAggregateOperator>> {
        let op = TumbleWindowAggregateOperator::new(
            keys.clone(),
            calls.clone(),
            time_idx,
            window_size_ms as i64,
            window_offset_ms,
        )?
        .with_operator_id(op_id);
        Ok(StreamOperatorTestHarness::new(op))
    };

    let input_rows = env.from_table(&source).await?.execute();
    let all_rows = input_rows.rows();
    let cut = checkpoint_after.unwrap_or(all_rows.len());
    if cut > all_rows.len() {
        return Err(RhError::new(
            ErrorCode::Config,
            "checkpoint cut exceeds source length",
        ));
    }
    let (prefix, suffix) = all_rows.split_at(cut);

    let mut harness = make_harness()?;
    harness.open(None)?;
    for row in prefix {
        if let Some(scanned) = scan_calc.process(row)? {
            harness.process_element(StreamRecord::new(scanned))?;
        }
    }
    for &wm in watermarks_before_cut {
        harness.process_watermark(Watermark(wm))?;
    }

    let mut collected_elements = std::mem::take(&mut harness.output);
    if checkpoint_after.is_some() {
        let snap = harness
            .snapshot(CheckpointBarrier {
                id: 1,
                timestamp: 1_000,
                options: BarrierOptions::Aligned,
            })?
            .await?;
        drop(harness);
        harness = make_harness()?;
        harness.open(Some(snap))?;
    }

    for row in suffix {
        if let Some(scanned) = scan_calc.process(row)? {
            harness.process_element(StreamRecord::new(scanned))?;
        }
    }
    for &wm in watermarks_after_cut {
        harness.process_watermark(Watermark(wm))?;
    }
    let dropped_late = harness.operator.num_late_records_dropped();
    harness.close()?;
    collected_elements.extend(harness.output);

    let project = CalcOperator::new(
        None,
        (0..output_schema.columns.len())
            .map(CalcExpr::Column)
            .collect(),
    );
    let mut emitted_rows = Vec::new();
    for element in collected_elements {
        if let StreamElement::Record(rec) = element {
            if let Some(projected) = project.process(&rec.value)? {
                emitted_rows.push(projected);
            }
        }
    }

    env.from_values(output_schema, emitted_rows.clone())?
        .execute_insert(&target_table.object)
        .await?;
    Ok((emitted_rows, dropped_late))
}

//! Exercise the public jobs, from bounded input through their real sinks.
use flink_table_api::Result;
use flink_table_common::{
    Column,
    FieldValue::{BigInt, Double, Int, Timestamp, VarChar},
    LogicalType as Type, RowData, Schema,
};
use flink_table_planner::{BinaryOp, ExecNode, Expr};
use flink_walkthroughs::{
    run_fraud_detection, run_spend_report, run_streaming_sql_metrics, Alert, MetricEvent,
    Transaction,
};

#[test]
fn alerts_are_keyed_ordered_and_consumed_once() -> Result<()> {
    let alerts = run_fraud_detection([
        Transaction::new(7, 0, 0.10),
        Transaction::new(8, 1, 900.00), // another account cannot consume 7's flag
        Transaction::new(8, 2, 0.25),
        Transaction::new(7, 3, 50.00),
        Transaction::new(8, 4, 500.01),
        Transaction::new(8, 5, 900.00), // already consumed
        Transaction::new(7, 6, 750.00),
        Transaction::new(7, 7, 800.00),
    ])?;
    assert_eq!(alerts, [Alert { id: 8 }, Alert { id: 7 }]);
    Ok(())
}

#[test]
fn amount_thresholds_are_strict_and_timestamp_ties_keep_arrival_order() -> Result<()> {
    let alerts = run_fraud_detection([
        Transaction::new(1, 0, 1.0),
        Transaction::new(1, 0, 500.01),
        Transaction::new(2, 0, 0.99),
        Transaction::new(2, 0, 500.00),
        Transaction::new(3, 0, 0.99),
        Transaction::new(3, 0, 500.01),
    ])?;
    assert_eq!(alerts, [Alert { id: 3 }]);
    Ok(())
}

#[test]
fn timers_expire_at_the_exact_deadline_even_when_another_key_advances_time() -> Result<()> {
    let alerts = run_fraud_detection([
        Transaction::new(1, 10, 0.01),
        Transaction::new(2, 10, 0.01),
        Transaction::new(3, 10, 0.01),
        Transaction::new(4, 12, 0.01),
        Transaction::new(1, 60_009, 800.00),
        Transaction::new(2, 60_010, 800.00),
        Transaction::new(3, 60_011, 800.00),
        Transaction::new(4, 60_011, 800.00),
    ])?;
    assert_eq!(alerts, [Alert { id: 1 }, Alert { id: 4 }]);
    Ok(())
}

#[test]
fn renewal_and_rearming_survive_the_original_timer_deadlines() -> Result<()> {
    let alerts = run_fraud_detection([
        Transaction::new(3, 0, 0.20),
        Transaction::new(3, 40_000, 0.40),
        Transaction::new(3, 60_000, 501.00),
        Transaction::new(3, 80_000, 0.60),
        Transaction::new(3, 100_000, 502.00),
        Transaction::new(3, 100_001, 0.80),
        Transaction::new(3, 160_001, 503.00),
    ])?;
    assert_eq!(alerts, [Alert { id: 3 }, Alert { id: 3 }]);
    Ok(())
}

#[test]
fn fraud_rejects_clock_regression_and_unrepresentable_deadlines() {
    let backwards = [Transaction::new(1, 42, 0.1), Transaction::new(1, 41, 900.0)];
    assert!(run_fraud_detection(backwards).is_err());
    assert!(run_fraud_detection([Transaction::new(1, i64::MAX, 0.1)]).is_err());
}

#[tokio::test]
async fn invalid_payments_fail_both_jobs() {
    for amount in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.01] {
        let payments = [Transaction::new(1, 0, 0.1), Transaction::new(1, 1, amount)];
        assert!(run_fraud_detection(payments).is_err());
        assert!(run_spend_report(payments).await.is_err());
    }
}

fn spend_schema() -> Schema {
    Schema::new(vec![
        Column::new("account_id", Type::BigInt).not_null(),
        Column::new("log_ts", Type::Timestamp { precision: 3 }).not_null(),
        Column::new("amount", Type::Double).not_null(),
    ])
    .with_primary_key(vec!["account_id".into(), "log_ts".into()])
}

fn spend(account: i64, start: i64, amount: f64) -> RowData {
    RowData::insert(vec![BigInt(account), Timestamp(start), Double(amount)])
}

#[tokio::test]
async fn spend_groups_by_account_and_utc_hour_across_unordered_duplicates() -> Result<()> {
    let transactions = [
        Transaction::new(3, 3_599_999, 0.75),
        Transaction::new(1, 0, 20.00),
        Transaction::new(3, 3_600_000, 12.25),
        Transaction::new(3, 0, 2.50),
        Transaction::new(3, 0, 2.50),
        Transaction::new(1, 3_600_001, 0.00),
        Transaction::new(3, 7_199_999, 4.50),
    ];
    let report = run_spend_report(transactions).await?;
    assert_eq!(report.schema(), &spend_schema());
    assert_eq!(
        report.rows(),
        [
            spend(3, 0, 5.75),
            spend(1, 0, 20.00),
            spend(3, 3_600_000, 16.75),
            spend(1, 3_600_000, 0.00),
        ]
    );
    assert_eq!(run_spend_report(transactions).await?, report);
    Ok(())
}

#[tokio::test]
async fn spend_floors_before_the_epoch_and_skips_empty_hours() -> Result<()> {
    let report = run_spend_report([
        Transaction::new(1, -1, 1.00),
        Transaction::new(1, -3_600_000, 0.25),
        Transaction::new(1, -3_600_001, 0.50),
        Transaction::new(1, 7_200_000, 1.50),
    ])
    .await?;
    assert_eq!(
        report.rows(),
        [
            spend(1, -3_600_000, 1.25),
            spend(1, -7_200_000, 0.50),
            spend(1, 7_200_000, 1.50),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn spend_rejects_overflow_in_window_boundaries_and_sums() {
    for timestamp in [i64::MIN, i64::MAX] {
        assert!(run_spend_report([Transaction::new(1, timestamp, 1.0)])
            .await
            .is_err());
    }
    assert!(run_spend_report([Transaction::new(1, 0, f64::MAX); 2])
        .await
        .is_err());
}

fn metrics_schema() -> Schema {
    Schema::new(vec![
        Column::new("service", Type::VarChar).not_null(),
        Column::new("window_start", Type::Timestamp { precision: 3 }).not_null(),
        Column::new("request_count", Type::BigInt).not_null(),
        Column::new("total_latency_ms", Type::BigInt),
        Column::new("min_latency_ms", Type::BigInt),
        Column::new("max_latency_ms", Type::BigInt),
    ])
    .with_primary_key(vec!["service".into(), "window_start".into()])
}

fn summary(service: &str, start: i64, count: i64, sum: i64, min: i64, max: i64) -> RowData {
    RowData::insert(vec![
        VarChar(service.into()),
        Timestamp(start),
        BigInt(count),
        BigInt(sum),
        BigInt(min),
        BigInt(max),
    ])
}

#[tokio::test]
async fn sql_filters_projects_and_aggregates_each_service_and_minute() -> Result<()> {
    let events = [
        MetricEvent::new("web", 0, 200, 14),
        MetricEvent::new("api", 1, 399, 7),
        MetricEvent::new("api", 2, 400, 999),
        MetricEvent::new("web", 3, 200, 0),
        MetricEvent::new("web", 59_999, 302, 5),
        MetricEvent::new("api", 60_000, 200, 22),
        MetricEvent::new("web", 60_011, 503, 44),
    ];
    let report = run_streaming_sql_metrics(&events).await?;
    assert_eq!(report.late_records_dropped, 0);
    assert_eq!(report.result.schema(), &metrics_schema());
    assert_eq!(
        report.result.rows(),
        [
            summary("api", 0, 1, 7, 7, 7),
            summary("web", 0, 3, 19, 0, 14),
            summary("api", 60_000, 1, 22, 22, 22),
        ]
    );
    assert_eq!(
        run_streaming_sql_metrics(events).await?.result,
        report.result
    );
    Ok(())
}

#[tokio::test]
async fn sql_uses_event_time_and_counts_only_records_for_closed_windows_as_late() -> Result<()> {
    let report = run_streaming_sql_metrics([
        MetricEvent::new("api", 59_990, 200, 9),
        MetricEvent::new("api", 64_998, 200, 7), // watermark 59_998
        MetricEvent::new("api", 59_999, 200, 1), // first minute is still open
        MetricEvent::new("web", 64_999, 404, 3), // filtered, watermark 59_999
        MetricEvent::new("api", 59_999, 200, 6), // closed, cannot change the sink
        MetricEvent::new("api", 60_000, 200, 5),
    ])
    .await?;
    assert_eq!(report.late_records_dropped, 1);
    assert_eq!(
        report.result.rows(),
        [
            summary("api", 0, 2, 10, 1, 9),
            summary("api", 60_000, 2, 12, 5, 7),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn optimized_plan_and_explain_match_the_executed_query() -> Result<()> {
    let report = run_streaming_sql_metrics([MetricEvent::new("api", 1, 200, 10)]).await?;
    let explain = report.explain();
    for fragment in [
        "StreamExecSink(table=[default_catalog.default_database.metric_summary])",
        "StreamExecCalc(select=[$f0 AS service, $f5 AS window_start, $f1 AS request_count",
        "StreamExecWindowAggregate(window=[TUMBLE(event_time, 60000 ms)], groupBy=[service]",
        "aggregates=[COUNT(*), SUM(latency_ms), MIN(latency_ms), MAX(latency_ms)]",
        "StreamExecTableSourceScan(table=[default_catalog.default_database.request_metrics]",
        "pushedFilters=[(status_code < 400)]",
    ] {
        assert!(
            explain.contains(fragment),
            "missing {fragment} in {explain}"
        );
    }
    assert_eq!(
        report.plan.output_schema().columns,
        report.result.schema().columns
    );
    let ExecNode::StreamExecSink {
        target_table,
        input,
    } = report.plan
    else {
        panic!("missing sink");
    };
    assert_eq!(target_table.object, "metric_summary");
    let ExecNode::StreamExecCalc {
        input,
        expressions,
        predicate: None,
        ..
    } = *input
    else {
        panic!("missing SELECT projection");
    };
    assert_eq!(expressions.len(), 6);
    assert_eq!(expressions[1], Expr::column("$f5"));
    let ExecNode::StreamExecWindowAggregate {
        input,
        group_keys,
        time_col,
        window_size_ms,
        aggregates,
        ..
    } = *input
    else {
        panic!("missing window");
    };
    assert_eq!(time_col, "event_time");
    assert_eq!(window_size_ms, 60_000);
    assert_eq!(group_keys, [Expr::column("service")]);
    assert_eq!(aggregates.len(), 4);
    let ExecNode::StreamExecTableSourceScan {
        table,
        schema,
        pushed_filters,
        ..
    } = *input
    else {
        panic!("missing source");
    };
    assert_eq!(table.object, "request_metrics");
    assert_eq!(schema.watermark_column.as_deref(), Some("event_time"));
    assert_eq!(
        pushed_filters,
        [Expr::column("status_code").binary(BinaryOp::Lt, Expr::Literal(Int(400)))]
    );
    Ok(())
}

#[tokio::test]
async fn empty_inputs_and_fully_filtered_streams_keep_their_output_schemas() -> Result<()> {
    assert!(run_fraud_detection([])?.is_empty());
    let spend = run_spend_report([]).await?;
    assert_eq!(spend.schema(), &spend_schema());
    assert!(spend.rows().is_empty());
    for metrics in [
        run_streaming_sql_metrics([]).await?,
        run_streaming_sql_metrics([MetricEvent::new("api", 0, 500, 1)]).await?,
    ] {
        assert_eq!(metrics.result.schema(), &metrics_schema());
        assert!(metrics.result.rows().is_empty());
        assert_eq!(metrics.late_records_dropped, 0);
    }
    Ok(())
}

#[tokio::test]
async fn sql_rejects_invalid_events_and_propagates_runtime_overflow() {
    for invalid in [
        MetricEvent::new(" ", 0, 200, 50),
        MetricEvent::new("api", 0, 99, 100),
        MetricEvent::new("api", 0, 600, 100),
        MetricEvent::new("api", 0, 200, -1),
        MetricEvent::new("api", i64::MAX, 200, 50),
    ] {
        assert!(run_streaming_sql_metrics([invalid]).await.is_err());
    }
    let overflow = [
        MetricEvent::new("api", 0, 200, i64::MAX),
        MetricEvent::new("api", 1, 200, 1),
    ];
    let error = run_streaming_sql_metrics(overflow).await.unwrap_err();
    assert!(error.to_string().contains("BIGINT sum overflow"));
}

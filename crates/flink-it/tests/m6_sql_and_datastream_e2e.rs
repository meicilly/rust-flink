//! Bounded SQL, DataStream V2 and Prometheus acceptance tests.
use flink_core::{OperatorID, StreamRecord, Watermark};
use flink_state::{BarrierOptions, CheckpointBarrier};
use flink_streaming_runtime::{StreamElement, StreamOperatorTestHarness};
use flink_table_api::{col, lit, TableEnvironment};
use flink_table_common::{
    Catalog,
    FieldValue::{self, BigInt, Int, Null, Timestamp, VarChar},
    RowData,
    RowKind::{self, Delete, Insert, UpdateAfter, UpdateBefore},
    Schema,
};
use flink_table_planner::{AggregateFunction, BinaryOp, ExecNode, Expr, Optimizer, Planner};
use flink_table_runtime::{
    AggregateCall, BinaryOp as CalcOp, CalcOperator, ChangelogSinkMaterializer, Expr as CalcExpr,
    GroupAggregateOperator, TumbleWindowAggregateOperator,
};
use rh_common_error::Result;
use std::sync::Arc;

async fn tables(sink_ddl: &str) -> Result<(TableEnvironment, Arc<dyn Catalog>)> {
    let env = TableEnvironment::new();
    let catalog = env.catalog(&env.current_catalog())?;
    let planner = Planner::new(catalog.as_ref());
    for ddl in [
        "CREATE TABLE payments (ts TIMESTAMP(3) NOT NULL, account STRING NOT NULL, amount BIGINT)",
        sink_ddl,
    ] {
        // Planning DDL resolves names. The session owns the actual catalog mutation.
        let ExecNode::CreateTable { table, definition } = planner.plan_exec(ddl).await? else {
            panic!("expected CREATE TABLE for {ddl}");
        };
        assert_eq!(env.resolve_path(&table.object)?, table);
        env.create_table(&table.object, definition).await?;
    }
    Ok((env, catalog))
}

fn payment(kind: RowKind, ts: i64, account: &str, amount: FieldValue) -> RowData {
    RowData::with_kind(kind, vec![Timestamp(ts), VarChar(account.into()), amount])
}

// Planner expressions name columns. Runtime operators address the input of
// each stage by position, which can change after scan pruning or aggregation.
fn field(schema: &Schema, expr: &Expr) -> usize {
    let Expr::Column(name) = expr else {
        panic!("expected a column, got {expr}");
    };
    schema
        .index_of(&name.name)
        .unwrap_or_else(|| panic!("missing {name} in {schema:?}"))
}

fn aggregate_inputs(
    schema: &Schema,
    keys: &[Expr],
    aggregates: &[Expr],
) -> (Vec<usize>, Vec<AggregateCall>) {
    let keys = keys.iter().map(|key| field(schema, key)).collect();
    let calls = aggregates
        .iter()
        .map(|expr| match expr {
            Expr::Aggregate {
                function: AggregateFunction::Sum,
                argument,
            } => AggregateCall::Sum(field(schema, argument)),
            Expr::Aggregate {
                function: AggregateFunction::Count,
                argument,
            } if **argument == Expr::Wildcard => AggregateCall::CountStar,
            _ => panic!("unexpected aggregate {expr}"),
        })
        .collect();
    (keys, calls)
}

#[tokio::test]
async fn sql_group_retractions_materialize_the_table_api_result() -> Result<()> {
    let (env, catalog) =
        tables("CREATE TABLE totals (total BIGINT, account STRING NOT NULL, n BIGINT NOT NULL)")
            .await?;
    // Selecting the sum first also requires a physical Calc above the aggregate.
    let sql = "INSERT INTO totals SELECT SUM(amount) AS total, account, COUNT(*) AS n
               FROM payments WHERE amount > 0 GROUP BY account";
    let planner = Planner::new(catalog.as_ref());
    let logical = planner.plan_sql(sql).await?;
    assert!(logical.explain().contains("LogicalFilter"));
    let optimized = Optimizer::default().optimize(logical);
    let explain = optimized.explain();
    assert!(!explain.contains("LogicalFilter"));
    assert!(
        explain.contains("LogicalAggregate(groupBy=[account], aggregates=[SUM(amount), COUNT(*)]")
    );
    assert!(explain.contains("fields=[account, amount], pushedFilters=[(amount > 0)]"));
    let plan = planner.plan_exec(sql).await?;
    assert_eq!(plan, optimized.to_exec());
    assert!(plan
        .explain()
        .contains("StreamExecGroupAggregate(groupBy=[account]"));
    let ExecNode::StreamExecSink {
        target_table,
        input,
    } = plan
    else {
        panic!("missing totals sink");
    };
    let ExecNode::StreamExecCalc {
        input,
        predicate: None,
        expressions,
        output_schema,
    } = *input
    else {
        panic!("missing SELECT projection");
    };
    let ExecNode::StreamExecGroupAggregate {
        input,
        group_keys,
        aggregates,
        output_schema: grouped,
    } = *input
    else {
        panic!("missing group aggregate");
    };
    let ExecNode::StreamExecTableSourceScan {
        table,
        schema,
        projected_columns,
        pushed_filters,
    } = *input
    else {
        panic!("missing payments scan");
    };
    assert_eq!(table, env.resolve_path("payments")?);
    assert_eq!(target_table, env.resolve_path("totals")?);
    assert_eq!(projected_columns, [1, 2]);
    let [Expr::Binary {
        left,
        op: BinaryOp::Gt,
        right,
    }] = pushed_filters.as_slice()
    else {
        panic!("expected one pushed comparison");
    };
    let Expr::Literal(threshold) = right.as_ref() else {
        panic!("expected a literal filter bound");
    };
    assert_eq!(*threshold, Int(0));
    let predicate = CalcExpr::Column(field(&schema, left))
        .binary(CalcOp::Gt, CalcExpr::Literal(threshold.clone()));
    let projected = Schema::new(
        projected_columns
            .iter()
            .map(|&i| schema.columns[i].clone())
            .collect(),
    );
    let scan = CalcOperator::new(
        Some(predicate),
        projected_columns
            .into_iter()
            .map(CalcExpr::Column)
            .collect(),
    );
    let (keys, calls) = aggregate_inputs(&projected, &group_keys, &aggregates);
    let mut group = GroupAggregateOperator::new(keys, calls, true)?;
    let project = CalcOperator::new(
        None,
        expressions
            .iter()
            .map(|expr| CalcExpr::Column(field(&grouped, expr)))
            .collect(),
    );
    let target = env.from_table(&target_table.object).await?;
    assert_eq!(&output_schema, target.schema());
    let account = target.schema().index_of("account").expect("sink key");
    let mut sink = ChangelogSinkMaterializer::new(vec![account])?;

    let rows = vec![
        payment(Insert, 1, "a", BigInt(4)),
        payment(Insert, 2, "b", BigInt(3)),
        payment(Insert, 3, "a", BigInt(0)),
        payment(Insert, 4, "b", Null),
        payment(Insert, 5, "a", BigInt(6)),
        payment(UpdateBefore, 5, "a", BigInt(6)),
        payment(UpdateAfter, 5, "a", BigInt(9)),
        payment(Delete, 2, "b", BigInt(3)),
        // Only the new version passes WHERE, so the group must start with +I.
        payment(Insert, 6, "c", BigInt(-1)),
        payment(UpdateBefore, 6, "c", BigInt(-1)),
        payment(UpdateAfter, 6, "c", BigInt(7)),
    ];
    env.from_values(schema, rows)?
        .execute_insert(&table.object)
        .await?;
    let source = env.from_table(&table.object).await?;
    let mut changes = Vec::new();
    for row in source.execute().rows() {
        if let Some(input) = scan.process(row)? {
            for result in group.process(&input)? {
                let change = project.process(&result)?.expect("unconditional SELECT");
                // Each -U removes the only live version before the matching +U.
                let published = match change.kind {
                    Insert | UpdateAfter => Insert,
                    UpdateBefore | Delete => Delete,
                };
                assert_eq!(
                    sink.process(&change)?,
                    Some(RowData::with_kind(published, change.fields.clone()))
                );
                changes.push(change);
            }
        }
    }
    let total = |kind, amount, account: &str, n| {
        RowData::with_kind(
            kind,
            vec![BigInt(amount), VarChar(account.into()), BigInt(n)],
        )
    };
    assert_eq!(
        changes,
        [
            total(Insert, 4, "a", 1),
            total(Insert, 3, "b", 1),
            total(UpdateBefore, 4, "a", 1),
            total(UpdateAfter, 10, "a", 2),
            total(UpdateBefore, 10, "a", 2),
            total(UpdateAfter, 4, "a", 1),
            total(UpdateBefore, 4, "a", 1),
            total(UpdateAfter, 13, "a", 2),
            total(Delete, 3, "b", 1),
            total(Insert, 7, "c", 1),
        ]
    );
    assert_eq!(group.num_groups()?, 2);
    let view = sink.current_view()?;
    assert_eq!(view, [total(Insert, 13, "a", 2), total(Insert, 7, "c", 1)]);
    env.from_values(output_schema, view)?
        .execute_insert(&target_table.object)
        .await?;

    // Independently resolve the bounded input changelog with the Table API.
    let expected = source
        .filter(col("amount").gt(lit(0)))?
        .group_by([col("account")])
        .aggregate([
            col("amount").sum().alias("total"),
            lit(1).count().alias("n"),
        ])?
        .select([col("total"), col("account"), col("n")])?
        .execute();
    assert_eq!(env.from_table("totals").await?.execute(), expected);
    Ok(())
}

#[tokio::test]
async fn sql_tumble_checkpoint_replays_only_uncommitted_windows() -> Result<()> {
    let (env, catalog) = tables(
        "CREATE TABLE windows (account STRING NOT NULL, total BIGINT, n BIGINT NOT NULL,
                               window_start TIMESTAMP(3) NOT NULL)",
    )
    .await?;
    let sql = "INSERT INTO windows
               SELECT account, SUM(amount) AS total, COUNT(*) AS n,
                      TUMBLE(ts, INTERVAL '1' SECOND) AS window_start
               FROM payments GROUP BY account, TUMBLE(ts, INTERVAL '1' SECOND)";
    let plan = Planner::new(catalog.as_ref()).plan_exec(sql).await?;
    assert!(plan
        .explain()
        .contains("StreamExecWindowAggregate(window=[TUMBLE(ts, 1000 ms)]"));
    let ExecNode::StreamExecSink {
        target_table,
        input,
    } = plan
    else {
        panic!("missing window sink");
    };
    let ExecNode::StreamExecWindowAggregate {
        input,
        time_col,
        window_size_ms,
        group_keys,
        aggregates,
        output_schema,
    } = *input
    else {
        panic!("missing TUMBLE aggregate");
    };
    let ExecNode::StreamExecTableSourceScan {
        table,
        schema,
        projected_columns,
        pushed_filters,
    } = *input
    else {
        panic!("missing payments scan");
    };
    assert_eq!(target_table, env.resolve_path("windows")?);
    assert_eq!(table, env.resolve_path("payments")?);
    assert_eq!(&output_schema, env.from_table("windows").await?.schema());
    assert_eq!(projected_columns, [0, 1, 2]);
    assert!(pushed_filters.is_empty());
    assert_eq!(time_col, "ts");
    assert_eq!(window_size_ms, 1_000);
    let time = schema.index_of(&time_col).expect("event time column");
    let (keys, calls) = aggregate_inputs(&schema, &group_keys, &aggregates);
    let build = || -> Result<_> {
        let op = TumbleWindowAggregateOperator::new(
            keys.clone(),
            calls.clone(),
            time,
            window_size_ms as i64,
            0,
        )?
        .with_operator_id(OperatorID::from_parts(6, 2));
        Ok(StreamOperatorTestHarness::new(op))
    };

    let before = [
        payment(Insert, 1_300, "b", BigInt(7)),
        payment(Insert, 999, "a", BigInt(2)),
        payment(Insert, 1_000, "a", BigInt(4)),
    ];
    let after = [
        payment(Insert, 1_999, "a", BigInt(6)),
        payment(Insert, 999, "b", BigInt(100)), // late after restore
        payment(Insert, 2_000, "a", BigInt(5)),
        payment(Insert, 1_800, "b", Null), // COUNT(*) includes this row
    ];
    let offset = before.len();
    env.from_values(schema, before.into_iter().chain(after).collect())?
        .execute_insert(&table.object)
        .await?;
    let source = env.from_table(&table.object).await?.execute();
    let (prefix, suffix) = source.rows().split_at(offset);
    let mut baseline = build()?;
    let mut failed = build()?;
    for run in [&mut baseline, &mut failed] {
        run.open(None)?;
        for row in prefix {
            run.process_element(StreamRecord::new(row.clone()))?;
        }
        run.process_watermark(Watermark(998))?;
        run.process_watermark(Watermark(999))?;
    }

    // Keep only pre-barrier output. The old task consumes another row while
    // the snapshot is in flight and fires both pending windows before failing.
    let mut recovered = std::mem::take(&mut failed.output);
    let checkpoint = failed.snapshot(CheckpointBarrier {
        id: 17,
        timestamp: 2_000,
        options: BarrierOptions::Aligned,
    })?;
    failed.process_element(StreamRecord::new(suffix[0].clone()))?;
    let state = checkpoint.await?;
    assert_eq!(state.managed_keyed_state.len(), 1);
    assert!(state.managed_keyed_state[0].state_size() > 0);
    failed.process_watermark(Watermark(1_999))?;
    assert_eq!(failed.operator.num_windows(), 0);
    drop(failed);
    let mut restarted = build()?;
    restarted.open(Some(state))?;
    assert_eq!(restarted.operator.current_watermark(), 999);
    assert_eq!(restarted.operator.num_windows(), 2);
    for run in [&mut baseline, &mut restarted] {
        for row in suffix {
            run.process_element(StreamRecord::new(row.clone()))?;
        }
        assert_eq!(run.operator.num_late_records_dropped(), 1);
        for mark in [1_998, 1_999, 1_999, i64::MAX] {
            run.process_watermark(Watermark(mark))?;
        }
        assert_eq!(run.operator.num_windows(), 0);
        run.close()?;
    }
    recovered.extend(restarted.output);
    assert_eq!(recovered, baseline.output);

    let window = |key: &str, total, n, start, end| {
        let row = RowData::insert(vec![
            VarChar(key.into()),
            BigInt(total),
            BigInt(n),
            Timestamp(start),
            Timestamp(end),
        ]);
        StreamElement::Record(StreamRecord::with_timestamp(row, end - 1))
    };
    assert_eq!(
        recovered,
        [
            StreamElement::Watermark(Watermark(998)),
            window("a", 2, 1, 0, 1_000),
            StreamElement::Watermark(Watermark(999)),
            StreamElement::Watermark(Watermark(1_998)),
            window("a", 10, 2, 1_000, 2_000),
            window("b", 7, 2, 1_000, 2_000),
            StreamElement::Watermark(Watermark(1_999)),
            window("a", 5, 1, 2_000, 3_000),
            StreamElement::Watermark(Watermark::MAX_WATERMARK),
        ]
    );

    // The runtime also emits window_end. The SQL SELECT keeps only the start.
    let project = CalcOperator::new(
        None,
        (0..output_schema.columns.len())
            .map(CalcExpr::Column)
            .collect(),
    );
    let mut results = Vec::new();
    for event in recovered {
        if let StreamElement::Record(record) = event {
            results.push(project.process(&record.value)?.expect("window projection"));
        }
    }
    let result = env.from_values(output_schema, results)?;
    result.execute_insert(&target_table.object).await?;
    assert_eq!(env.from_table("windows").await?.execute(), result.execute());
    Ok(())
}

mod datastream {
    use flink_datastream::{
        Collector, ExecutionEnvironment, ListStateDeclaration, MapStateDeclaration,
        OneInputStreamProcessFunction, PartitionedContext, StateDeclaration, StreamEvent,
        TwoInputNonBroadcastStreamProcessFunction, ValueStateDeclaration, WatermarkCombiner,
        WatermarkDeclaration,
    };
    use rh_common_error::Result;
    use StreamEvent::{ProcessingTime, Record};

    // Account, transaction ID local to that account, signed amount.
    type Transaction = (char, u8, i64);

    struct SalesAndRefunds;

    impl TwoInputNonBroadcastStreamProcessFunction<Transaction, Transaction, Transaction>
        for SalesAndRefunds
    {
        fn process_record_from_first_input(
            &mut self,
            sale: Transaction,
            out: &mut Collector<Transaction>,
            _: &mut PartitionedContext,
        ) -> Result<()> {
            out.collect(sale);
            Ok(())
        }

        fn process_record_from_second_input(
            &mut self,
            (key, id, refund): Transaction,
            out: &mut Collector<Transaction>,
            _: &mut PartitionedContext,
        ) -> Result<()> {
            out.collect((key, id, -refund));
            Ok(())
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Balance {
        Updated(char, i64),
        Preview(i64, char, i64),
        Settled(i64, char, i64, Vec<i64>),
    }

    struct Ledger {
        balance: ValueStateDeclaration<i64>,
        history: ListStateDeclaration<i64>,
        posted: MapStateDeclaration<u8, i64>,
    }

    impl Ledger {
        fn current(&self, ctx: &mut PartitionedContext) -> Result<i64> {
            let state = ctx.state_manager().value_state(&self.balance)?;
            Ok(*state
                .value()
                .expect("timer must recover its account balance"))
        }
    }

    impl OneInputStreamProcessFunction<Transaction, Balance> for Ledger {
        fn uses_states(&self) -> Vec<StateDeclaration> {
            vec![
                self.balance.declaration(),
                self.history.declaration(),
                self.posted.declaration(),
            ]
        }

        fn process_record(
            &mut self,
            (account, id, amount): Transaction,
            out: &mut Collector<Balance>,
            ctx: &mut PartitionedContext,
        ) -> Result<()> {
            assert_eq!(*ctx.current_key::<char>()?, account);
            let state = ctx.state_manager();
            if let Some(previous) = state.map_state(&self.posted)?.put(id, amount) {
                assert_eq!(previous, amount);
                return Ok(());
            }
            state.list_state(&self.history)?.add(amount);
            let mut balance = state.value_state(&self.balance)?;
            let previous = balance.value().copied();
            let next = previous.unwrap_or_default() + amount;
            balance.update(next);
            if previous.is_none() {
                assert!(ctx.processing_time_manager().register_timer(10));
                assert!(ctx.event_time_manager().register_timer(20));
            }
            out.collect(Balance::Updated(account, next));
            Ok(())
        }

        fn on_processing_timer(
            &mut self,
            time: i64,
            out: &mut Collector<Balance>,
            ctx: &mut PartitionedContext,
        ) -> Result<()> {
            let key = *ctx.current_key::<char>()?;
            assert_eq!(ctx.processing_time_manager().current_time(), time);
            assert_eq!(ctx.event_time_manager().current_time(), 19);
            out.collect(Balance::Preview(time, key, self.current(ctx)?));
            Ok(())
        }

        fn on_event_timer(
            &mut self,
            time: i64,
            out: &mut Collector<Balance>,
            ctx: &mut PartitionedContext,
        ) -> Result<()> {
            let key = *ctx.current_key::<char>()?;
            assert_eq!(ctx.event_time_manager().current_time(), 25);
            let history = ctx
                .state_manager()
                .list_state(&self.history)?
                .get()
                .to_vec();
            out.collect(Balance::Settled(time, key, self.current(ctx)?, history));
            Ok(())
        }
    }

    #[test]
    fn aligned_inputs_drive_keyed_balances_and_both_timer_clocks() -> Result<()> {
        use Balance::{Preview, Settled, Updated};
        let env = ExecutionEnvironment::new();
        let batch = WatermarkDeclaration::<i64>::new("batch", WatermarkCombiner::Min)
            .with_alignment(true)
            .watermark(100);
        let event_time = WatermarkDeclaration::event_time();
        let sales = env.from_events([
            Record(('b', 1, 8)),
            StreamEvent::watermark(batch.clone()),
            Record(('a', 2, 11)),
            StreamEvent::watermark(event_time.watermark(30)),
            ProcessingTime(10),
            StreamEvent::watermark(event_time.watermark(40)),
        ]);
        let refunds = env.from_events([
            Record(('a', 1, 3)),
            Record(('a', 1, 3)), // duplicate for a, independent of b's ID 1
            Record(('b', 2, 2)),
            StreamEvent::watermark(batch.clone()),
            Record(('a', 3, 1)),
            StreamEvent::watermark(event_time.watermark(19)),
            Record(('b', 3, 1)),
            StreamEvent::watermark(event_time.watermark(25)),
        ]);
        let keyed = sales
            .connect_and_process(refunds, SalesAndRefunds)
            .key_by(|&(account, _, _)| account);
        let events = keyed
            .process(Ledger {
                balance: ValueStateDeclaration::new("balance"),
                history: ListStateDeclaration::new("history"),
                posted: MapStateDeclaration::new("posted"),
            })
            .collect_events()?;
        assert_eq!(
            events,
            [
                Record(Updated('b', 8)),
                Record(Updated('a', -3)),
                // The sale for a cannot overtake b's refund at the alignment point.
                Record(Updated('b', 6)),
                StreamEvent::watermark(batch),
                Record(Updated('a', 8)),
                Record(Updated('a', 7)),
                StreamEvent::watermark(event_time.watermark(19)),
                Record(Preview(10, 'b', 6)),
                Record(Preview(10, 'a', 7)),
                ProcessingTime(10),
                Record(Updated('b', 5)),
                // The slower input advances past 20. Timers precede the combined mark.
                Record(Settled(20, 'b', 5, vec![8, -2, -1])),
                Record(Settled(20, 'a', 7, vec![-3, 11, -1])),
                StreamEvent::watermark(event_time.watermark(25)),
            ]
        );
        Ok(())
    }
}

mod metrics {
    use flink_datastream::ExecutionEnvironment;
    use flink_metrics::{
        Labels, MetricsRegistry, PrometheusReporter, ReporterConfig, ReporterRegistry,
    };
    use rh_common_error::Result;
    use rh_common_telemetry::{Counter, Histogram, Metric, MetricRegistry};
    use std::sync::{
        atomic::{AtomicI64, Ordering},
        Arc, Mutex,
    };

    // Telemetry defines the histogram trait. Use exact nearest ranks for this small sample.
    #[derive(Default)]
    struct Latencies(Mutex<Vec<i64>>);

    impl Histogram for Latencies {
        fn update(&self, value: i64) {
            let mut samples = self.0.lock().unwrap();
            samples.push(value);
            samples.sort_unstable();
        }

        fn count(&self) -> u64 {
            self.0.lock().unwrap().len() as u64
        }

        fn quantile(&self, q: f64) -> Option<f64> {
            let samples = self.0.lock().unwrap();
            let rank = (q * samples.len() as f64).ceil() as usize;
            samples.get(rank.checked_sub(1)?).map(|&n| n as f64)
        }
    }

    fn exposition(read: i64, written: i64, checkpoint: i64, [p50, p75, max]: [i64; 3]) -> String {
        format!(
            r#"# HELP flink_payments_checkpoint_ms flink.payments.checkpoint_ms
# TYPE flink_payments_checkpoint_ms gauge
flink_payments_checkpoint_ms {checkpoint}
# HELP flink_payments_latency_ms flink.payments.latency_ms
# TYPE flink_payments_latency_ms summary
flink_payments_latency_ms{{quantile="0.5"}} {p50}
flink_payments_latency_ms{{quantile="0.75"}} {p75}
flink_payments_latency_ms{{quantile="0.95"}} {max}
flink_payments_latency_ms{{quantile="0.98"}} {max}
flink_payments_latency_ms{{quantile="0.99"}} {max}
flink_payments_latency_ms{{quantile="0.999"}} {max}
flink_payments_latency_ms_count {written}
# HELP flink_payments_records_total flink.payments.records_total
# TYPE flink_payments_records_total counter
flink_payments_records_total{{job_id="m6",stage="sink"}} {written}
flink_payments_records_total{{job_id="m6",stage="source"}} {read}
"#
        )
    }

    #[test]
    fn prometheus_scrapes_live_datastream_metrics_across_batches() -> Result<()> {
        let metrics = MetricsRegistry::new();
        let scope = ["flink", "payments"];
        let read = Arc::new(AtomicI64::new(0));
        let written = Arc::new(AtomicI64::new(0));
        for (stage, counter) in [("source", &read), ("sink", &written)] {
            let labels = Labels::from([
                ("job-id".into(), "m6".into()),
                ("stage".into(), stage.into()),
            ]);
            metrics.register_with_labels(
                &scope,
                "records_total",
                labels,
                Metric::Counter(counter.clone()),
            )?;
        }
        let latency = Arc::new(Latencies::default());
        metrics.register(&scope, "latency_ms", Metric::Histogram(latency.clone()))?;
        let checkpoint = Arc::new(AtomicI64::new(0));
        let duration = checkpoint.clone();
        metrics.register(
            &scope,
            "checkpoint_ms",
            Metric::Gauge(Arc::new(move || duration.load(Ordering::Relaxed) as f64)),
        )?;

        let reporter = PrometheusReporter::new();
        let mut reporters = ReporterRegistry::new();
        reporters.register(Box::new(reporter.clone()), &ReporterConfig::default())?;
        let scrape = || -> Result<String> {
            reporters
                .report_all(&metrics)
                .remove("prometheus")
                .expect("registered reporter")?;
            Ok(reporter.last_rendered())
        };
        let env = ExecutionEnvironment::new();
        let run_batch = |rows: &[(i64, i64)], duration_ms| -> Result<usize> {
            let (source, sink, histogram) = (read.clone(), written.clone(), latency.clone());
            env.from_collection(rows.iter().copied())
                .map(move |row| {
                    source.inc(1);
                    row
                })
                .filter(|&(amount, _)| amount > 0)
                .to_sink(move |(_, delay_ms)| {
                    sink.inc(1);
                    histogram.update(delay_ms);
                });
            let result = env.execute()?;
            checkpoint.store(duration_ms, Ordering::Relaxed);
            Ok(result.records_written)
        };

        assert_eq!(
            run_batch(&[(4, 8), (0, 100), (3, 2), (6, 4), (7, 6)], 12)?,
            4
        );
        let snapshot = metrics.snapshot();
        let first = scrape()?;
        assert_eq!(first, exposition(5, 4, 12, [4, 6, 8]));
        assert_eq!(run_batch(&[(-1, 400), (3, 14), (8, 10), (5, 12)], 7)?, 3);
        assert_eq!(reporter.last_rendered(), first);
        let second = scrape()?;
        assert_eq!(second, exposition(9, 7, 7, [8, 12, 14]));
        assert_eq!(reporter.render(&snapshot), first);
        assert_eq!(reporter.last_rendered(), second);
        assert_eq!(scrape()?, second);
        Ok(())
    }
}

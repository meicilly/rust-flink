//! Materialize real DataStream output in the session catalog, then run the planned operators.
use flink_datastream::ExecutionEnvironment;
use flink_table_api::{
    col, lit,
    FieldValue::{BigInt, Null, Timestamp, VarChar},
    RowData,
    RowKind::{Delete, Insert, UpdateAfter, UpdateBefore},
    TableEnvironment,
};
use flink_table_planner::{ExecNode, Planner};
use flink_tests::{execute_planned_group_aggregate, execute_planned_tumble_window, TradeEvent};
use rh_common_error::{ErrorCode, Result};

async fn session(input: Vec<TradeEvent>, sink: &str) -> Result<TableEnvironment> {
    let env = TableEnvironment::new();
    let catalog = env.catalog(&env.current_catalog())?;
    let planner = Planner::new(catalog.as_ref());
    for ddl in [
        "CREATE TABLE trades (ts TIMESTAMP(3) NOT NULL, account STRING NOT NULL, amount BIGINT)",
        sink,
    ] {
        let ExecNode::CreateTable { table, definition } = planner.plan_exec(ddl).await? else {
            panic!("expected catalog DDL");
        };
        env.create_table(&table.object, definition).await?;
    }
    let rows = ExecutionEnvironment::new()
        .from_collection(input)
        .filter(|trade| !trade.account.is_empty())
        .map(|mut trade| {
            trade.account.make_ascii_uppercase();
            trade.to_row_data()
        })
        .collect()?;
    let schema = env.from_table("trades").await?.schema().clone();
    env.from_values(schema, rows)?
        .execute_insert("trades")
        .await?;
    Ok(env)
}

const TOTALS: &str =
    "CREATE TABLE totals (total BIGINT, account STRING NOT NULL, n BIGINT NOT NULL)";
const GROUP_SQL: &str = "INSERT INTO totals
    SELECT SUM(amount) AS total, account, COUNT(*) AS n
    FROM trades WHERE amount >= 2 AND amount <= 10 AND amount <> 5 GROUP BY account";

#[tokio::test]
async fn filtered_changelog_matches_table_api_after_retractions_and_projection() -> Result<()> {
    let env = session(
        vec![
            TradeEvent::insert(1, "a", Some(2)),
            TradeEvent::insert(2, "b", Some(10)),
            TradeEvent::insert(3, "a", Some(5)),
            TradeEvent::insert(4, "", Some(9)),
            TradeEvent::insert(5, "c", None),
            TradeEvent::insert(6, "A", Some(4)),
            TradeEvent::with_kind(UpdateBefore, 6, "a", Some(4)),
            TradeEvent::with_kind(UpdateAfter, 6, "a", Some(8)),
            TradeEvent::with_kind(Delete, 2, "b", Some(10)),
            TradeEvent::insert(7, "d", Some(11)),
        ],
        TOTALS,
    )
    .await?;
    let result = execute_planned_group_aggregate(&env, GROUP_SQL, "account").await?;
    assert!(result.logical_explain.contains("LogicalFilter"));
    assert!(!result.optimized_explain.contains("LogicalFilter"));
    assert!(result
        .optimized_explain
        .contains("fields=[account, amount], pushedFilters="));
    assert!(result.physical_explain.contains("StreamExecGroupAggregate"));
    assert!(result.physical_explain.contains("StreamExecCalc"));
    let row = |kind, sum, account: &str, n| {
        RowData::with_kind(kind, vec![BigInt(sum), VarChar(account.into()), BigInt(n)])
    };
    assert_eq!(
        result.changelog,
        [
            row(Insert, 2, "A", 1),
            row(Insert, 10, "B", 1),
            row(UpdateBefore, 2, "A", 1),
            row(UpdateAfter, 6, "A", 2),
            row(UpdateBefore, 6, "A", 2),
            row(UpdateAfter, 2, "A", 1),
            row(UpdateBefore, 2, "A", 1),
            row(UpdateAfter, 10, "A", 2),
            row(Delete, 10, "B", 1),
        ]
    );
    assert_eq!(result.binary_roundtrip_verified, result.changelog.len());
    assert_eq!(result.materialized_view, [row(Insert, 10, "A", 2)]);
    let expected = env
        .from_table("trades")
        .await?
        .filter(
            col("amount")
                .gte(2)
                .and(col("amount").lte(10))
                .and(col("amount").neq(5)),
        )?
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
async fn nulls_and_extrema_agree_with_keyed_datastream_totals() -> Result<()> {
    let trades = vec![
        TradeEvent::insert(0, "a", Some(9)),
        TradeEvent::insert(1, "a", None),
        TradeEvent::insert(2, "b", None),
        TradeEvent::insert(3, "a", Some(3)),
    ];
    let sums = ExecutionEnvironment::new()
        .from_collection(trades.clone())
        .filter(|trade| trade.amount.is_some())
        .key_by(|trade| trade.account.clone())
        .reduce(|mut a, b| {
            a.amount = Some(a.amount.unwrap() + b.amount.unwrap());
            a
        })
        .collect()?;
    let env = session(
        trades,
        "CREATE TABLE stats (account STRING NOT NULL, total BIGINT, low BIGINT, high BIGINT,
                             present BIGINT NOT NULL, n BIGINT NOT NULL)",
    )
    .await?;
    let result = execute_planned_group_aggregate(
        &env,
        "INSERT INTO stats SELECT account, SUM(amount) AS total, MIN(amount) AS low,
         MAX(amount) AS high, COUNT(amount) AS present, COUNT(*) AS n FROM trades GROUP BY account",
        "account",
    )
    .await?;
    assert_eq!(
        result.materialized_view,
        [
            RowData::insert(vec![
                VarChar("A".into()),
                BigInt(12),
                BigInt(3),
                BigInt(9),
                BigInt(2),
                BigInt(3)
            ]),
            RowData::insert(vec![
                VarChar("B".into()),
                Null,
                Null,
                Null,
                BigInt(0),
                BigInt(1)
            ]),
        ]
    );
    assert_eq!(
        result.materialized_view[0].fields[1],
        BigInt(sums.last().unwrap().amount.unwrap())
    );
    assert_eq!(
        env.from_table("stats").await?.execute().rows(),
        result.materialized_view
    );
    Ok(())
}

const WINDOWS: &str =
    "CREATE TABLE windows (account STRING NOT NULL, total BIGINT, n BIGINT NOT NULL,
                       window_start TIMESTAMP(3) NOT NULL)";
const TUMBLE: &str = "INSERT INTO windows
    SELECT account, SUM(amount) AS total, COUNT(*) AS n, TUMBLE(ts, INTERVAL '1' SECOND) AS window_start
    FROM trades WHERE account <> 'SKIP' GROUP BY account, TUMBLE(ts, INTERVAL '1' SECOND)";

#[tokio::test]
async fn sql_tumble_restores_pending_groups_and_filters_before_the_window() -> Result<()> {
    let env = session(
        vec![
            TradeEvent::insert(999, "a", Some(2)),
            TradeEvent::insert(1000, "a", Some(3)),
            TradeEvent::insert(1500, "skip", Some(99)),
            TradeEvent::insert(1400, "b", None),
            TradeEvent::insert(1, "a", Some(100)),
            TradeEvent::insert(1, "skip", Some(99)),
            TradeEvent::insert(1999, "a", Some(4)),
            TradeEvent::insert(2000, "a", Some(7)),
        ],
        WINDOWS,
    )
    .await?;
    let (rows, dropped) = execute_planned_tumble_window(
        &env,
        TUMBLE,
        0,
        &[998, 999],
        &[999, 1999, 1999, i64::MAX],
        Some(4),
    )
    .await?;
    assert_eq!(dropped, 1);
    let window = |account: &str, total, n, start| {
        RowData::insert(vec![
            VarChar(account.into()),
            total,
            BigInt(n),
            Timestamp(start),
        ])
    };
    assert_eq!(
        rows,
        [
            window("A", BigInt(2), 1, 0),
            window("A", BigInt(7), 2, 1000),
            window("B", Null, 1, 1000),
            window("A", BigInt(7), 1, 2000),
        ]
    );
    assert_eq!(env.from_table("windows").await?.execute().rows(), rows);
    Ok(())
}

#[tokio::test]
async fn every_checkpoint_cut_matches_uninterrupted_window_execution() -> Result<()> {
    let trades = vec![
        TradeEvent::insert(99, "x", Some(3)),
        TradeEvent::insert(100, "x", Some(4)),
        TradeEvent::insert(1099, "x", Some(6)),
    ];
    let baseline = session(trades.clone(), WINDOWS).await?;
    let expected =
        execute_planned_tumble_window(&baseline, TUMBLE, 100, &[], &[i64::MAX], None).await?;
    assert_eq!(
        expected.0,
        [
            RowData::insert(vec![
                VarChar("X".into()),
                BigInt(3),
                BigInt(1),
                Timestamp(-900)
            ]),
            RowData::insert(vec![
                VarChar("X".into()),
                BigInt(10),
                BigInt(2),
                Timestamp(100)
            ]),
        ]
    );
    for cut in 0..=trades.len() {
        let env = session(trades.clone(), WINDOWS).await?;
        let actual =
            execute_planned_tumble_window(&env, TUMBLE, 100, &[], &[i64::MAX], Some(cut)).await?;
        assert_eq!(actual, expected, "cut after {cut} rows");
    }
    Ok(())
}

#[tokio::test]
async fn invalid_sink_key_and_out_of_range_checkpoint_do_not_publish_rows() -> Result<()> {
    let env = session(vec![TradeEvent::insert(0, "x", Some(4))], TOTALS).await?;
    let error = execute_planned_group_aggregate(&env, GROUP_SQL, "unknown")
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::Config);
    assert!(env.from_table("totals").await?.execute().rows().is_empty());
    let env = session(vec![], WINDOWS).await?;
    let error = execute_planned_tumble_window(&env, TUMBLE, 0, &[], &[i64::MAX], Some(1))
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::Config);
    assert!(env.from_table("windows").await?.execute().rows().is_empty());
    Ok(())
}

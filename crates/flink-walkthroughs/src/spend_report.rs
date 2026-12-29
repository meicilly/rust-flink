//! Hourly spend by account using a Table API group and a JDBC upsert sink.
//!
//! ```
//! use flink_walkthroughs::{run_spend_report, Transaction};
//! use flink_table_api::FieldValue::{BigInt, Double, Timestamp};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> flink_table_api::Result<()> {
//! let report = run_spend_report([
//!     Transaction::new(7, 3_599_999, 2.50),
//!     Transaction::new(7, 3_600_000, 4.00),
//! ]).await?;
//! assert_eq!(report.row_count(), 2);
//! assert_eq!(report.rows()[1].fields, [BigInt(7), Timestamp(3_600_000), Double(4.0)]);
//! # Ok(())
//! # }
//! ```

use crate::{invalid_data, load_rows, table_environment, Transaction};
use flink_streaming_runtime::EventTimeWindows;
use flink_table_api::{col, Result, TableResult};
use flink_table_common::{FieldValue, RowData};

pub const ONE_HOUR_MS: i64 = 3_600_000;

const TRANSACTIONS_DDL: &str = "
    CREATE TABLE transactions (
        account_id BIGINT NOT NULL,
        transaction_time TIMESTAMP(3) NOT NULL,
        amount DOUBLE NOT NULL
    ) WITH (
        'connector' = 'jdbc', 'url' = 'jdbc:mem:spend', 'table-name' = 'transactions'
    )";

const SPEND_REPORT_DDL: &str = "
    CREATE TABLE spend_report (
        account_id BIGINT NOT NULL,
        log_ts TIMESTAMP(3) NOT NULL,
        amount DOUBLE NOT NULL,
        PRIMARY KEY (account_id, log_ts) NOT ENFORCED
    ) WITH (
        'connector' = 'jdbc', 'url' = 'jdbc:mem:spend', 'table-name' = 'spend_report'
    )";

/// Read back the report in first-seen group order. Each `log_ts` is the start
/// of a UTC hour, including for timestamps before the Unix epoch.
pub async fn run_spend_report(transactions: impl AsRef<[Transaction]>) -> Result<TableResult> {
    let env = table_environment()?;
    env.execute_sql(TRANSACTIONS_DDL)?;
    env.execute_sql(SPEND_REPORT_DDL)?;

    let mut input = Vec::new();
    for transaction in transactions.as_ref() {
        transaction.validate()?;
        input.push(RowData::insert(vec![
            FieldValue::BigInt(transaction.account_id),
            FieldValue::Timestamp(transaction.timestamp),
            FieldValue::Double(transaction.amount),
        ]));
    }
    load_rows(&env, "transactions", input).await?;

    // The local expression DSL has no FLOOR(timestamp TO HOUR). Project the
    // start assigned by the runtime's tumbling window before grouping.
    let source =
        env.execute_sql("SELECT account_id, transaction_time, amount FROM transactions")?;
    let schema = source.schema().clone();
    let mut rows = source.collect();
    let hours = EventTimeWindows::tumbling(ONE_HOUR_MS)?;
    for row in &mut rows {
        let Some(FieldValue::Timestamp(time)) = row.fields.get_mut(1) else {
            return Err(invalid_data("expected a transaction_time timestamp"));
        };
        *time = hours
            .assign_windows(*time)?
            .first()
            .ok_or_else(|| invalid_data("missing hourly window"))?
            .start;
    }

    let totals = env
        .from_values(schema, rows)?
        .group_by([col("account_id"), col("transaction_time").alias("log_ts")])
        .aggregate([col("amount").sum().alias("amount")])?;
    for row in totals.execute().rows() {
        if !matches!(row.get(2), Some(FieldValue::Double(amount)) if amount.is_finite()) {
            return Err(invalid_data("hourly spend overflow"));
        }
    }
    totals.execute_insert("spend_report").await?;
    env.execute_sql("SELECT * FROM spend_report")
}

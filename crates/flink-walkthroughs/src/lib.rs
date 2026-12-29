//! Three bounded walkthroughs with no external services or wall-clock sleeps.
//!
//! Run `cargo run -p flink-walkthroughs` to see the alerts, hourly totals,
//! streaming SQL, physical plan and final window results from `src/main.rs`.
//!
//! * [Fraud detection](fraud_detection) uses a keyed DataStream and timers.
//! * [Spend report](spend_report) groups transactions with the Table API.
//! * [Streaming SQL metrics](streaming_sql_metrics) runs a planned TUMBLE query.
//!
//! Each run owns its environment. All timestamps and durations are in milliseconds.

pub mod fraud_detection;
pub mod spend_report;
pub mod streaming_sql_metrics;

pub use fraud_detection::{
    run_fraud_detection, Alert, AlertSink, FraudDetector, Transaction, TransactionSource,
};
pub use spend_report::run_spend_report;
pub use streaming_sql_metrics::{run_streaming_sql_metrics, MetricEvent, MetricsReport};

use flink_connectors::register_builtin_connector_factories;
use flink_table_api::{Result, RhError, TableEnvironment};
use flink_table_common::RowData;

fn invalid_data(message: impl Into<String>) -> RhError {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message.into()).into()
}

// The built-in JDBC factory keeps a local pool per registry. A fresh environment
// isolates runs, including concurrent runs using the same table names.
fn table_environment() -> Result<TableEnvironment> {
    let env = TableEnvironment::new();
    register_builtin_connector_factories(&mut env.factory_registry())?;
    Ok(env)
}

// Seed a bounded source through its sink so the subsequent scan exercises the
// same connector and schema as a normal INSERT. TIMESTAMP is a typed field.
async fn load_rows(env: &TableEnvironment, name: &str, rows: Vec<RowData>) -> Result<()> {
    let schema = env.from_table(name).await?.schema().clone();
    env.from_values(schema, rows)?.execute_insert(name).await?;
    Ok(())
}

//! Per-service latency metrics over one-minute event-time windows.
//!
//! The local Table API handles connector I/O. The SQL planner resolves the
//! query against that same catalog, and [the runtime](flink_table_runtime)
//! evaluates the resulting scan, window and projection.
//!
//! ```
//! use flink_walkthroughs::{run_streaming_sql_metrics, MetricEvent};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> flink_table_api::Result<()> {
//! let report = run_streaming_sql_metrics([
//!     MetricEvent::new("api", 100, 200, 12),
//!     MetricEvent::new("api", 200, 503, 99),
//!     MetricEvent::new("api", 300, 200, 18),
//! ]).await?;
//! println!("{}", report.explain());
//! report.result.print();
//! assert_eq!(report.result.row_count(), 1);
//! # Ok(())
//! # }
//! ```

mod execution;

use crate::{invalid_data, load_rows, table_environment};
use flink_table_api::{Result, TableResult};
use flink_table_common::{FieldValue, RowData};
use flink_table_planner::{ExecNode, Planner};

// The catalog retains the watermark column but not its delay. Use the same
// constant in the DDL and the local watermark generator.
const WATERMARK_DELAY_MS: i64 = 5_000;

fn source_ddl() -> String {
    format!(
        "
        CREATE TABLE request_metrics (
            service STRING NOT NULL,
            event_time TIMESTAMP(3) NOT NULL,
            status_code INT NOT NULL,
            latency_ms BIGINT NOT NULL,
            WATERMARK FOR event_time AS event_time - INTERVAL '{WATERMARK_DELAY_MS}' MILLISECOND
        ) WITH (
            'connector' = 'jdbc', 'url' = 'jdbc:mem:metrics', 'table-name' = 'request_metrics'
        )"
    )
}

const SUMMARY_DDL: &str = "
    CREATE TABLE metric_summary (
        service STRING NOT NULL,
        window_start TIMESTAMP(3) NOT NULL,
        request_count BIGINT NOT NULL,
        total_latency_ms BIGINT,
        min_latency_ms BIGINT,
        max_latency_ms BIGINT,
        PRIMARY KEY (service, window_start) NOT ENFORCED
    ) WITH (
        'connector' = 'jdbc', 'url' = 'jdbc:mem:metrics', 'table-name' = 'metric_summary'
    )";

/// Only non-error HTTP responses contribute to the latency statistics.
pub const METRICS_SQL: &str = "
    INSERT INTO metric_summary
    SELECT service,
           TUMBLE(event_time, INTERVAL '1' MINUTE) AS window_start,
           COUNT(*) AS request_count,
           SUM(latency_ms) AS total_latency_ms,
           MIN(latency_ms) AS min_latency_ms,
           MAX(latency_ms) AS max_latency_ms
    FROM request_metrics
    WHERE status_code < 400
    GROUP BY service, TUMBLE(event_time, INTERVAL '1' MINUTE)";

/// One HTTP response, in source arrival order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricEvent {
    pub service: String,
    pub timestamp: i64,
    pub status_code: i32,
    pub latency_ms: i64,
}

impl MetricEvent {
    pub fn new(
        service: impl Into<String>,
        timestamp: i64,
        status_code: i32,
        latency_ms: i64,
    ) -> Self {
        Self {
            service: service.into(),
            timestamp,
            status_code,
            latency_ms,
        }
    }

    fn to_row(&self) -> Result<RowData> {
        if self.service.trim().is_empty() {
            return Err(invalid_data("service name cannot be empty"));
        }
        if !(100..=599).contains(&self.status_code) {
            return Err(invalid_data("invalid HTTP status code"));
        }
        if self.latency_ms < 0 {
            return Err(invalid_data("latency must be nonnegative"));
        }
        Ok(RowData::insert(vec![
            FieldValue::VarChar(self.service.clone()),
            FieldValue::Timestamp(self.timestamp),
            FieldValue::Int(self.status_code),
            FieldValue::BigInt(self.latency_ms),
        ]))
    }
}

/// The sink contents, physical plan and number of matching rows that arrived
/// after their windows had closed.
#[derive(Debug)]
pub struct MetricsReport {
    pub result: TableResult,
    pub plan: ExecNode,
    pub late_records_dropped: u64,
}

impl MetricsReport {
    pub fn explain(&self) -> String {
        self.plan.explain()
    }
}

/// Run [METRICS_SQL] with a five-second watermark delay. A final watermark
/// closes all remaining windows, including the last partial minute.
pub async fn run_streaming_sql_metrics(events: impl AsRef<[MetricEvent]>) -> Result<MetricsReport> {
    let env = table_environment()?;
    let catalog = env.catalog(&env.current_catalog())?;
    let planner = Planner::new(catalog.as_ref());

    // The planner understands WATERMARK DDL. Register its resolved table in
    // the session because planning alone never mutates a catalog.
    let ExecNode::CreateTable { table, definition } = planner.plan_exec(&source_ddl()).await?
    else {
        return Err(invalid_data("expected request_metrics DDL"));
    };
    env.create_table(&table.object, definition).await?;
    env.execute_sql(SUMMARY_DDL)?;
    let plan = planner.plan_exec(METRICS_SQL).await?;

    let rows = events
        .as_ref()
        .iter()
        .map(MetricEvent::to_row)
        .collect::<Result<_>>()?;
    load_rows(&env, &table.object, rows).await?;
    let (result, late_records_dropped) = execution::execute(&env, &plan).await?;
    Ok(MetricsReport {
        result,
        plan,
        late_records_dropped,
    })
}

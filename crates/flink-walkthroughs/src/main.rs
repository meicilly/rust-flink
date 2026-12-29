//! Run all three walkthroughs with small, editable inputs.
use flink_table_api::Result;
use flink_walkthroughs::{
    run_fraud_detection, run_spend_report, run_streaming_sql_metrics,
    streaming_sql_metrics::METRICS_SQL, MetricEvent, Transaction,
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let transactions = [
        Transaction::new(3, 0, 0.75),
        Transaction::new(4, 0, 0.50),
        Transaction::new(3, 59_999, 800.00),
        Transaction::new(4, 60_000, 900.00), // account 4 just expired
        Transaction::new(3, 3_600_000, 15.25),
    ];
    println!("1. Fraud detection");
    for alert in run_fraud_detection(transactions)? {
        println!("Alert for account {}", alert.id);
    }

    println!("\n2. Hourly spend by account");
    run_spend_report(transactions).await?.print();

    let responses = [
        MetricEvent::new("api", 0, 200, 17),
        MetricEvent::new("web", 1, 200, 12),
        MetricEvent::new("api", 20_000, 503, 900), // filtered
        MetricEvent::new("api", 60_000, 200, 34),
        MetricEvent::new("api", 59_999, 200, 23), // first minute still open
        MetricEvent::new("web", 65_000, 200, 8),
        MetricEvent::new("api", 59_999, 200, 10), // now late
    ];
    println!("\n3. Streaming SQL metrics\n{METRICS_SQL}\n");
    let metrics = run_streaming_sql_metrics(responses).await?;
    println!("{}\n", metrics.explain());
    metrics.result.print();
    println!("Late records dropped: {}", metrics.late_records_dropped);
    Ok(())
}

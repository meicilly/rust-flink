use flink_datastream::Result;
use flink_examples::{AccountAction, AccountEvent, FraudDetection};

fn main() -> Result<()> {
    let run = FraudDetection::run([
        AccountEvent::failed_login(42, 0),
        AccountEvent::failed_login(17, 500),
        AccountEvent::failed_login(42, 8_000),
        AccountEvent::transfer(17, 9_000, 1_200_000),
        AccountEvent::transfer(42, 10_000, 1_500_000),
    ])?;
    let stages: Vec<_> = run
        .graph
        .job_graph
        .vertices
        .iter()
        .map(|v| v.name.as_str())
        .collect();
    println!("{}", stages.join(" -> "));
    for matched in run.matches {
        let transfer = matched.events["transfer"][0];
        if let AccountAction::Transfer { amount_cents } = transfer.action {
            println!(
                "Account {} had two failed logins followed by a ${}.{:02} transfer within {} ms",
                transfer.account_id,
                amount_cents / 100,
                amount_cents % 100,
                matched.end_timestamp_ms - matched.start_timestamp_ms
            );
        }
    }
    Ok(())
}

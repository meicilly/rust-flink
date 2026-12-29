//! Exercise the typed HTTP client and expose a second job on the same
//! ephemeral listener for the parent process to control with the real CLI.
use flink_clients::RestClusterClient;
use flink_runtime_web::{InMemoryBackend, JobID, JobStatus, WebMonitorServer};
use rh_common_error::Result;
use std::{
    env,
    io::{self, Write},
    time::Duration,
};
use tokio::time::{sleep, timeout};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let cli = env::args().nth(1).expect("CLI job ID");
    let id = JobID::new();
    let job = id.to_string();
    let backend = InMemoryBackend::new(2, 6);
    backend.add_job(id, "rest-counter", 2).await?;
    let checkpoint = backend.complete_checkpoint(id).await?;
    let server = WebMonitorServer::bind("127.0.0.1:0", backend.clone()).await?;
    let address = server.local_addr();
    assert_ne!(address.port(), 0);
    let client = RestClusterClient::new(format!("http://{address}/v1"))?;

    let overview = client.get_overview().await?;
    assert_eq!(
        (
            overview.taskmanagers,
            overview.slots_total,
            overview.slots_available
        ),
        (2, 6, 4)
    );
    assert_eq!(overview.jobs_running, 1);
    let jobs = client.list_jobs().await?;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].job_id, id);
    assert_eq!(jobs[0].name, "rest-counter");
    assert_eq!(jobs[0].status, JobStatus::Running);
    assert_eq!(jobs[0].latest_checkpoint.as_ref(), Some(&checkpoint));
    let details = client.get_job_details(&job).await?;
    assert_eq!(details.jid, id);
    assert_eq!(details.name, jobs[0].name);
    assert_eq!(details.state, JobStatus::Running);
    assert_eq!(details.vertices[0].parallelism, 2);
    let before = client.get_job_checkpoints(&job).await?;
    assert_eq!(before.counts.completed, 1);
    assert_eq!(
        before.latest.completed.as_ref().unwrap().id,
        checkpoint.checkpoint_id
    );
    assert!(before.latest.savepoint.is_none());

    let saved = client
        .trigger_savepoint(&job, Some("mem://rest"), false, false)
        .await?;
    assert_eq!(saved.status, "COMPLETED");
    assert_eq!(saved.checkpoint_id, 2);
    assert_eq!(saved.location, format!("mem://rest/savepoint-{id}-2"));
    let stats = client.get_job_checkpoints(&job).await?;
    assert_eq!(stats.counts.completed, 2);
    assert_eq!(stats.latest.completed, before.latest.completed);
    assert_eq!(stats.history.len(), 2);
    let latest = stats.latest.savepoint.unwrap();
    assert_eq!(latest, stats.history[0]);
    assert!(latest.is_savepoint);
    assert_eq!(latest.id, saved.checkpoint_id);
    assert_eq!(latest.external_path, Some(saved.location));
    client.cancel_job(&job).await?;
    assert_eq!(
        client.get_job_details(&job).await?.state,
        JobStatus::Canceled
    );

    backend
        .add_job(cli.parse().unwrap(), "cli-counter", 1)
        .await?;
    println!("{address}");
    io::stdout().flush()?;
    // Keep serving while the parent runs list, savepoint and cancel. Verify
    // state on the server independently of the CLI's formatted stdout.
    timeout(Duration::from_secs(30), async {
        while client.get_job_details(&cli).await?.state == JobStatus::Running {
            sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, rh_common_error::RhError>(())
    })
    .await
    .expect("timed out waiting for CLI cancellation")?;
    assert_eq!(
        client.get_job_details(&cli).await?.state,
        JobStatus::Canceled
    );
    let stats = client.get_job_checkpoints(&cli).await?;
    assert_eq!(stats.counts.completed, 1);
    let saved = stats.latest.savepoint.unwrap();
    assert_eq!(saved.id, 1);
    assert_eq!(
        saved.external_path,
        Some(format!("mem://cli/savepoint-{cli}-1"))
    );
    let overview = client.get_overview().await?;
    assert_eq!(
        (
            overview.jobs_running,
            overview.jobs_cancelled,
            overview.slots_available
        ),
        (0, 2, 6)
    );
    server.shutdown().await
}

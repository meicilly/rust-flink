use flink_clients::JobStatus;
use flink_cluster::JOB_GRAPH_SCHEMA_VERSION;
use flink_core::JobID;
use flink_end_to_end_tests::{cluster::with_cluster, TestResult};
use rh_common_error::ErrorCode;
use serde_json::{json, Value};
use std::{fs, path::Path};

fn counter(id: JobID, name: &str, delay_ms: u64) -> Value {
    json!({
        "schema_version": JOB_GRAPH_SCHEMA_VERSION, "job_id": id, "job_name": name,
        "parallelism": 1, "target_count": 1000, "step_delay_ms": delay_ms,
        "vertices": [{"id": "input", "name": "counter"}, {"id": "out", "name": "total"}],
        "edges": [{"source": "input", "target": "out"}]
    })
}

#[tokio::test]
async fn concurrent_submissions_cancel_independently_and_reuse_the_freed_slot() -> TestResult {
    with_cluster(|cluster| async move {
        let client = &cluster.client;
        let initial = client.get_overview().await?;
        assert_eq!((initial.taskmanagers, initial.slots_available), (1, 2));
        let (a, b) = (JobID::new(), JobID::new());
        let first = counter(a, "first", 60_000);
        let second = counter(b, "second", 60_000);
        let (left, right) = tokio::try_join!(
            client.submit_job_graph(&first),
            client.submit_job_graph(&second)
        )?;
        assert_eq!((left.job_id, right.job_id), (a, b));
        assert_eq!(
            (left.status, right.status),
            (JobStatus::Running, JobStatus::Running)
        );
        let overview = client.get_overview().await?;
        assert_eq!((overview.jobs_running, overview.slots_available), (2, 0));
        let jobs = client.list_jobs().await?;
        assert_eq!(jobs.len(), 2);
        for (id, name) in [(a, "first"), (b, "second")] {
            let job = jobs.iter().find(|j| j.job_id == id).unwrap();
            assert_eq!(job.name, name);
            assert_eq!(job.status, JobStatus::Running);
        }
        assert_eq!(
            client.submit_job_graph(&first).await.unwrap_err().code(),
            ErrorCode::State
        );
        client.cancel_job(&a.to_string()).await?;
        assert_eq!(
            client.get_job_details(&a.to_string()).await?.state,
            JobStatus::Canceled
        );
        assert_eq!(
            client.cancel_job(&a.to_string()).await.unwrap_err().code(),
            ErrorCode::State
        );
        assert_eq!(client.get_overview().await?.slots_available, 1);

        let replacement = JobID::new();
        client
            .submit_job_graph(&counter(replacement, "replacement", 0))
            .await?;
        cluster.wait_for_finish(replacement).await?;
        let report = cluster.server.job_report(replacement).await?;
        assert_eq!(report.outputs, [(0, 500_500)].into());
        assert_eq!(report.restored_from_checkpoint, None);
        let survivor = client.get_job_details(&b.to_string()).await?;
        assert_eq!(survivor.state, JobStatus::Running);
        assert_eq!(survivor.vertices.len(), 2);
        client.cancel_job(&b.to_string()).await?;
        let end = client.get_overview().await?;
        assert_eq!(
            (
                end.jobs_cancelled,
                end.jobs_finished,
                end.jobs_running,
                end.jobs_failed
            ),
            (2, 1, 0, 0)
        );
        assert_eq!(end.slots_available, initial.slots_total);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn savepoint_survives_cancellation_and_restores_a_different_job_id() -> TestResult {
    with_cluster(|cluster| async move {
        let client = &cluster.client;
        let original = JobID::new();
        let id = original.to_string();
        client
            .submit_job_graph(&counter(original, "original", 60_000))
            .await?;
        let target = cluster.savepoints.to_str().unwrap();
        let saved = client
            .trigger_savepoint(&id, Some(target), false, false)
            .await?;
        assert_eq!(saved.status, "COMPLETED");
        assert_eq!(saved.checkpoint_id, 1);
        let directory = Path::new(&saved.location);
        assert_eq!(directory.parent(), Some(cluster.savepoints.as_path()));
        let metadata = directory.join("_metadata");
        let bytes = fs::read(&metadata)?;
        assert!(!bytes.is_empty());
        let stats = client.get_job_checkpoints(&id).await?;
        let latest = stats.latest.savepoint.unwrap();
        assert!(latest.is_savepoint);
        assert_eq!(latest.id, saved.checkpoint_id);
        assert_eq!(latest.external_path.as_ref(), Some(&saved.location));
        assert_eq!(client.get_job_details(&id).await?.state, JobStatus::Running);
        client.cancel_job(&id).await?;
        assert_eq!(
            cluster.server.job_report(original).await?.status,
            JobStatus::Canceled
        );

        let restored = JobID::new();
        let mut graph = counter(restored, "restored", 0);
        graph["restore_savepoint_path"] = json!(saved.location);
        assert_eq!(client.submit_job_graph(&graph).await?.job_id, restored);
        cluster.wait_for_finish(restored).await?;
        let report = cluster.server.job_report(restored).await?;
        assert_eq!(report.restored_from_checkpoint, Some(saved.checkpoint_id));
        assert_eq!(report.outputs, [(0, 500_500)].into());
        let stats = client.get_job_checkpoints(&restored.to_string()).await?;
        assert_eq!(stats.counts.restored, 1);
        assert!(
            stats.history.is_empty(),
            "inherited state counted as a new snapshot"
        );
        assert_eq!(fs::read(metadata)?, bytes);
        assert_eq!(client.get_overview().await?.slots_available, 2);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn failed_restore_leaves_the_job_id_available_for_a_draining_stop() -> TestResult {
    with_cluster(|cluster| async move {
        let client = &cluster.client;
        let id = JobID::new();
        let mut graph = counter(id, "retry", 60_000);
        graph["restore_savepoint_path"] = json!(cluster.savepoints.join("missing"));
        let error = client.submit_job_graph(&graph).await.unwrap_err();
        assert_eq!(error.code(), ErrorCode::Config);
        assert!(client.list_jobs().await?.is_empty());
        assert_eq!(client.get_overview().await?.slots_available, 2);

        graph["restore_savepoint_path"] = Value::Null;
        client.submit_job_graph(&graph).await?;
        let target = cluster.savepoints.to_str().unwrap();
        let saved = client
            .trigger_savepoint(&id.to_string(), Some(target), true, true)
            .await?;
        assert!(Path::new(&saved.location).join("_metadata").is_file());
        let report = cluster.server.job_report(id).await?;
        assert_eq!(report.status, JobStatus::Finished);
        assert_eq!(
            report.latest_savepoint.unwrap().checkpoint_id,
            saved.checkpoint_id
        );
        // The worker emits 1 before its first delay. Draining publishes that prefix.
        assert_eq!(report.outputs, [(0, 1)].into());
        assert_eq!(client.get_overview().await?.slots_available, 2);
        Ok(())
    })
    .await
}

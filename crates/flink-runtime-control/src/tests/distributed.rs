use super::*;
use flink_core::ResourceID;
use flink_rpc::{FencedTcpRpcGateway, RpcAction, RpcFaultInjector, RpcService, TcpRpcService};
use flink_state::{FsCompletedCheckpointStore, StreamStateHandle};
use rh_common_error::{ErrorCode, Result};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    sync::Notify,
    time::{sleep, timeout},
};

const HOST: &str = "127.0.0.1";
const LIMIT: Duration = Duration::from_secs(10);
const HEARTBEAT: Duration = Duration::from_millis(20);

async fn cluster(
    store: Arc<dyn CompletedCheckpointStore>,
) -> Result<(Arc<TcpRpcService>, ClusterLeaders, DistributedClusterClient)> {
    start_cluster(TcpRpcService::bind(HOST, 0).await?, store).await
}

async fn start_cluster(
    rpc: TcpRpcService,
    store: Arc<dyn CompletedCheckpointStore>,
) -> Result<(Arc<TcpRpcService>, ClusterLeaders, DistributedClusterClient)> {
    let rpc = Arc::new(rpc);
    let rm = DistributedResourceManager::start(
        rpc.clone(),
        ResourceManagerId(LeaderSessionID([1; 16])),
        Duration::from_millis(250),
    )?;
    let master = DistributedJobMaster::start(
        rpc.clone(),
        JobMasterId(LeaderSessionID([2; 16])),
        &rm.address,
        rm.id,
        store,
    )
    .await?;
    let leaders = ClusterLeaders::discover(&rpc, ([127, 0, 0, 1], rpc.port()).into()).await?;
    assert_eq!(leaders.job_master_address, master.address());
    assert_eq!(leaders.resource_manager_address, rm.address);
    let client = DistributedClusterClient::connect(&rpc, &leaders).await?;
    Ok((rpc, leaders, client))
}

fn spec(target_count: u64) -> DistributedJobSpec {
    DistributedJobSpec {
        job_id: JobID::new(),
        name: "parallel counter".into(),
        parallelism: 2,
        target_count,
        step_delay_ms: 5,
    }
}

async fn wait_for(
    client: &DistributedClusterClient,
    id: JobID,
    ready: impl Fn(&DistributedJobReport) -> bool,
) -> Result<DistributedJobReport> {
    timeout(LIMIT, async {
        loop {
            let report = client.query_job_status(id).await?;
            if ready(&report) {
                return Ok(report);
            }
            assert_eq!(report.status, JobStatus::Running, "{report:?}");
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("job did not reach expected status")
}

fn counters(checkpoint: &CompletedCheckpoint) -> Vec<(u64, u64)> {
    let states =
        &checkpoint.operator_states[&OperatorID::from_bytes(*checkpoint.job_id.as_bytes())];
    (0..2)
        .map(|index| {
            let handle = &states[&flink_core::SubtaskIndex(index)].managed_operator_state[0];
            let StreamStateHandle::Inline(bytes) = &handle.delegate else {
                panic!("expected inline counter")
            };
            serde_json::from_slice(bytes).unwrap()
        })
        .collect()
}

#[tokio::test]
async fn checkpoint_metadata_matches_published_state_and_survives_jobmaster_restart() -> Result<()>
{
    let job = spec(100_000);
    let id = job.job_id;
    let store = Arc::new(StandaloneCompletedCheckpointStore::new(1)?);
    for restart in [false, true] {
        let (rpc, leaders, client) = cluster(store.clone()).await?;
        DistributedTaskExecutor::start(rpc.clone(), ResourceID::new("tm"), 2, &leaders, HEARTBEAT)
            .await?;
        assert_eq!(client.query_job_checkpoints(id).await?, None);
        client.submit_job(job.clone()).await?;
        if !restart {
            client.trigger_checkpoint(id).await?;
        }
        let stored = store.latest_checkpoint().unwrap();
        let history = client.query_job_checkpoints(id).await?.unwrap();
        assert_eq!(history.completed.len(), 1);
        let snapshot = &history.completed[0];
        assert_eq!(snapshot.kind, SnapshotKind::Checkpoint);
        assert_eq!(snapshot.info, CheckpointInfo::from(stored.as_ref()));
        assert_eq!(snapshot.trigger_timestamp, stored.timestamp);
        assert!(snapshot.trigger_timestamp > 0);
        assert_eq!(snapshot.completion_timestamp, stored.completion_timestamp);
        assert_eq!(snapshot.subtasks.len(), 2);
        let states = stored.operator_states.values().next().unwrap();
        for (index, subtask) in snapshot.subtasks.iter().enumerate() {
            assert!(
                (stored.timestamp..=stored.completion_timestamp).contains(&subtask.ack_timestamp)
            );
            let state = &states[&flink_core::SubtaskIndex(index as u32)];
            assert_eq!(
                subtask.state_size,
                state.managed_operator_state[0].delegate.state_size()
            );
            if restart {
                assert_eq!(subtask.ack_timestamp, stored.completion_timestamp);
            }
        }
        assert_eq!(history.restored.map(|(id, _)| id), restart.then_some(1));
        assert_eq!(client.query_job_checkpoints(id).await?.unwrap(), history);
        rpc.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn registration_accepts_legacy_and_partial_memory_fields() -> Result<()> {
    let store = Arc::new(StandaloneCompletedCheckpointStore::new(1)?);
    let (rpc, leaders, client) = cluster(store).await?;
    let ResourceManagerId(LeaderSessionID(token)) = leaders.resource_manager_id;
    let rm = rpc
        .connect_fenced::<FencedTcpRpcGateway>(&leaders.resource_manager_address, token.to_vec())
        .await?;
    let mut legacy = serde_json::json!({
        "resource_id": ResourceID::new("tm"),
        "rpc_address": "tcp://127.0.0.1:0/taskexecutor",
        "num_slots": 2,
        "free_slots": 1,
    });
    rm.call(
        "register_task_executor",
        serde_json::to_vec(&legacy).unwrap(),
    )
    .await?;
    let worker = &client.list_task_executors().await?[0];
    assert_eq!(worker.hardware, TaskManagerHardwareDescription::default());
    assert_eq!(
        worker.memory_configuration,
        TaskManagerMemoryConfiguration::default()
    );
    // A pre-upgrade worker has no request_slot RPC. Re-registering it must
    // preserve reservations while refreshing the reported budget.
    rm.call("allocate_slots", b"1".to_vec()).await?;
    legacy["hardware"] = serde_json::json!({"cpu_cores": 4});
    legacy["memory_configuration"] = serde_json::json!({"managed_memory": 123});
    rm.call(
        "register_task_executor",
        serde_json::to_vec(&legacy).unwrap(),
    )
    .await?;
    let worker = &client.list_task_executors().await?[0];
    assert_eq!(worker.free_slots, 1);
    assert_eq!(worker.hardware.cpu_cores, 4);
    assert_eq!(worker.hardware.physical_memory, 0);
    assert_eq!(worker.memory_configuration.managed_memory, 123);
    assert_eq!(worker.memory_configuration.task_heap, 0);
    rpc.close().await
}

#[tokio::test]
async fn taskmanager_pressure_rejects_reservation_and_deployment_until_recovery() -> Result<()> {
    struct PressureOnDeploy {
        fired: AtomicBool,
        pressure: Arc<AtomicBool>,
    }
    impl RpcFaultInjector for PressureOnDeploy {
        fn before_call(&self, _: &str, method: &str) -> Result<RpcAction> {
            if method == "deploy_task" && !self.fired.swap(true, Ordering::AcqRel) {
                self.pressure.store(true, Ordering::Release);
            }
            Ok(RpcAction::Pass)
        }
    }
    let pressure = Arc::new(AtomicBool::new(true));
    let mut rpc = TcpRpcService::bind(HOST, 0).await?;
    rpc.set_fault_injector(Some(Arc::new(PressureOnDeploy {
        fired: AtomicBool::new(false),
        pressure: pressure.clone(),
    })));
    let store = Arc::new(StandaloneCompletedCheckpointStore::new(1)?);
    let (rpc, leaders, client) = start_cluster(rpc, store).await?;
    let hardware = TaskManagerHardwareDescription {
        cpu_cores: 4,
        physical_memory: 1024 << 20,
        free_memory: 820 << 20,
        managed_memory: 328 << 20,
    };
    let memory = TaskManagerMemoryConfiguration {
        total_process_memory: hardware.physical_memory,
        total_flink_memory: hardware.free_memory,
        managed_memory: hardware.managed_memory,
        ..Default::default()
    };
    let tm = DistributedTaskExecutor::start_with_resources(
        rpc.clone(),
        ResourceID::new("tm"),
        2,
        &leaders,
        HEARTBEAT,
        hardware.clone(),
        memory.clone(),
        pressure.clone(),
    )
    .await?;
    let worker = &client.list_task_executors().await?[0];
    assert_eq!(worker.hardware, hardware);
    assert_eq!(worker.memory_configuration, memory);
    let ResourceManagerId(LeaderSessionID(token)) = leaders.resource_manager_id;
    let rm = rpc
        .connect_fenced::<FencedTcpRpcGateway>(&leaders.resource_manager_address, token.to_vec())
        .await?;
    let error = rm.call("allocate_slots", b"2".to_vec()).await.unwrap_err();
    assert_eq!(error.code(), ErrorCode::Backpressure);
    assert!(error.message.contains("memory pressure"));
    assert_eq!(client.cluster_overview().await?.slots_available, 2);

    // Let the reservation succeed, then raise pressure just before deployment.
    pressure.store(false, Ordering::Release);
    let job = spec(100_000);
    let error = client.submit_job(job.clone()).await.unwrap_err();
    assert_eq!(error.code(), ErrorCode::Backpressure);
    assert!(error.message.contains("memory pressure"));
    assert!(tm.deployed_attempts().is_empty());
    assert_eq!(client.cluster_overview().await?.slots_available, 2);
    pressure.store(false, Ordering::Release);
    let id = client.submit_job(job).await?;
    pressure.store(true, Ordering::Release);
    assert_eq!(tm.deployed_attempts().len(), 2);
    assert_eq!(client.trigger_checkpoint(id).await?, 1);
    client.cancel_job(id).await?;
    assert!(tm.deployed_attempts().is_empty());
    rpc.close().await
}

#[tokio::test]
async fn slot_admission_preserves_round_robin_and_skips_overloaded_workers() -> Result<()> {
    let store = Arc::new(StandaloneCompletedCheckpointStore::new(1)?);
    let (rpc, leaders, client) = cluster(store).await?;
    let other = Arc::new(TcpRpcService::bind(HOST, 0).await?);
    let pressure = Arc::new(AtomicBool::new(false));
    DistributedTaskExecutor::start_with_resources(
        rpc.clone(),
        ResourceID::new("a"),
        2,
        &leaders,
        HEARTBEAT,
        Default::default(),
        Default::default(),
        pressure.clone(),
    )
    .await?;
    DistributedTaskExecutor::start(other.clone(), ResourceID::new("b"), 2, &leaders, HEARTBEAT)
        .await?;
    let ResourceManagerId(LeaderSessionID(token)) = leaders.resource_manager_id;
    let rm = rpc
        .connect_fenced::<FencedTcpRpcGateway>(&leaders.resource_manager_address, token.to_vec())
        .await?;
    for (busy, expected, index) in [
        (false, "a", 0),
        (false, "b", 0),
        (true, "b", 1),
        (false, "a", 1),
    ] {
        pressure.store(busy, Ordering::Release);
        let response = rm.call("allocate_slots", b"1".to_vec()).await?;
        let [slot]: [SlotAssignment; 1] = serde_json::from_slice(&response).unwrap();
        assert_eq!(slot.resource_id, ResourceID::new(expected));
        assert_eq!(slot.slot_index, index);
    }
    assert_eq!(client.cluster_overview().await?.slots_available, 0);
    other.close().await?;
    rpc.close().await
}

#[tokio::test]
async fn distributed_registration_checkpoint_and_completion() -> Result<()> {
    let store = Arc::new(StandaloneCompletedCheckpointStore::new(2)?);
    let (rpc, leaders, client) = cluster(store.clone()).await?;
    for address in [
        &leaders.job_master_address,
        &leaders.resource_manager_address,
    ] {
        let stale = rpc
            .connect_fenced::<FencedTcpRpcGateway>(address, vec![0; 16])
            .await;
        assert_eq!(stale.err().unwrap().code(), ErrorCode::Fencing);
    }
    let worker = Arc::new(TcpRpcService::bind(HOST, 0).await?);
    let tm = DistributedTaskExecutor::start(
        worker.clone(),
        ResourceID::new("tm"),
        2,
        &leaders,
        HEARTBEAT,
    )
    .await?;
    assert_eq!(
        client.list_task_executors().await?,
        vec![RegisteredTaskExecutor {
            resource_id: ResourceID::new("tm"),
            rpc_address: tm.address,
            num_slots: 2,
            free_slots: 2,
            hardware: Default::default(),
            memory_configuration: Default::default(),
        }]
    );
    let mut job = spec(80);
    job.parallelism = 3;
    assert!(client.submit_job(job.clone()).await.is_err());
    assert_eq!(client.list_task_executors().await?[0].free_slots, 2);
    job.parallelism = 2;
    let id = client.submit_job(job.clone()).await?;
    assert_eq!(id, job.job_id);
    assert!(client.submit_job(job).await.is_err());
    assert_eq!(client.list_task_executors().await?[0].free_slots, 0);
    assert_eq!(client.trigger_checkpoint(id).await?, 1);
    for (next, sum) in counters(&store.latest_checkpoint().unwrap()) {
        assert!((1..=80).contains(&next));
        assert_eq!(sum, next * (next - 1) / 2);
    }
    let report = wait_for(&client, id, |r| r.status == JobStatus::Finished).await?;
    assert_eq!(report.completed_checkpoints, [1]);
    assert_eq!(report.restored_from_checkpoint, None);
    assert_eq!(report.failover_count, 0);
    assert_eq!(report.outputs, [(0, 3240), (1, 3240)].into());
    assert!(
        matches!(client.cancel_job(id).await, Err(CancelJobError::Operation(error)) if error.code() == ErrorCode::State)
    );
    assert_eq!(
        client.query_job_status(id).await?.status,
        JobStatus::Finished
    );
    assert_eq!(client.list_task_executors().await?[0].free_slots, 2);
    worker.close().await?;
    rpc.close().await
}

#[derive(Default)]
struct HoldAck {
    enabled: AtomicBool,
    entered: Notify,
}

impl RpcFaultInjector for HoldAck {
    fn before_call(&self, _: &str, method: &str) -> Result<RpcAction> {
        if method == "acknowledge_checkpoint" && self.enabled.load(Ordering::SeqCst) {
            self.entered.notify_one();
            return Ok(RpcAction::Delay(LIMIT));
        }
        Ok(RpcAction::Pass)
    }
}

struct TempDir(PathBuf);
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn cancel_retries_only_unconfirmed_assignments() -> Result<()> {
    struct DropOneCancellation(AtomicBool);
    impl RpcFaultInjector for DropOneCancellation {
        fn before_call(&self, _: &str, method: &str) -> Result<RpcAction> {
            if method == "cancel_task" && self.0.swap(false, Ordering::SeqCst) {
                return Ok(RpcAction::Drop);
            }
            Ok(RpcAction::Pass)
        }
    }
    let mut rpc = TcpRpcService::bind(HOST, 0).await?;
    rpc.set_fault_injector(Some(Arc::new(DropOneCancellation(AtomicBool::new(true)))));
    let store = Arc::new(StandaloneCompletedCheckpointStore::new(1)?);
    let (rpc, leaders, client) = start_cluster(rpc, store).await?;
    let tm =
        DistributedTaskExecutor::start(rpc.clone(), ResourceID::new("tm"), 2, &leaders, HEARTBEAT)
            .await?;
    let id = client.submit_job(spec(100_000)).await?;
    assert!(client.cancel_job(id).await.is_err());
    assert_eq!(
        client.query_job_status(id).await?.status,
        JobStatus::Cancelling
    );
    assert_eq!(tm.deployed_attempts().len(), 1);
    assert_eq!(client.cluster_overview().await?.slots_available, 1);
    client.cancel_job(id).await?;
    assert!(tm.deployed_attempts().is_empty());
    let overview = client.cluster_overview().await?;
    assert_eq!((overview.jobs_cancelled, overview.slots_available), (1, 2));
    rpc.close().await
}

#[tokio::test]
async fn cancel_interrupts_pending_checkpoint_and_releases_real_deployments() -> Result<()> {
    let job = spec(100_000);
    let id = job.job_id;
    let dir = TempDir(std::env::temp_dir().join(format!("flink-cancel-test-{id}")));
    let store = Arc::new(FsCompletedCheckpointStore::new(
        Arc::new(LocalFileSystem),
        FsPath::new(dir.0.join("checkpoints")),
        id,
        1,
    )?);
    let (rpc, leaders, client) = cluster(store.clone()).await?;
    let fault = Arc::new(HoldAck::default());
    let mut worker = TcpRpcService::bind(HOST, 0).await?;
    worker.set_fault_injector(Some(fault.clone()));
    let worker = Arc::new(worker);
    let tm = DistributedTaskExecutor::start(
        worker.clone(),
        ResourceID::new("tm"),
        2,
        &leaders,
        HEARTBEAT,
    )
    .await?;
    assert!(
        matches!(client.cancel_job(id).await, Err(CancelJobError::NotFound(missing)) if missing == id)
    );
    assert_eq!(client.cluster_overview().await?.slots_available, 2);
    client.submit_job(job).await?;
    assert_eq!(tm.deployed_attempts().len(), 2);
    let overview = client.cluster_overview().await?;
    assert_eq!((overview.slots_available, overview.jobs_running), (0, 1));
    assert_eq!(client.trigger_checkpoint(id).await?, 1);
    let exports = dir.0.join("exports");
    let saved = client.trigger_savepoint(id, Some(exports.clone())).await?;
    let location = FsPath::new(&saved.external_pointer);
    let before = flink_state::load_savepoint(&LocalFileSystem, &location)?;

    fault.enabled.store(true, Ordering::SeqCst);
    let trigger = client.clone();
    let pending = tokio::spawn(async move { trigger.trigger_checkpoint(id).await });
    timeout(LIMIT, fault.entered.notified())
        .await
        .expect("missing barrier");
    timeout(Duration::from_secs(2), client.cancel_job(id))
        .await
        .expect("cancel blocked behind the pending checkpoint")?;
    assert_eq!(
        pending.await.unwrap().unwrap_err().code(),
        ErrorCode::Cancelled
    );
    let report = client.query_job_status(id).await?;
    assert_eq!(report.status, JobStatus::Canceled);
    assert_eq!(report.stop_mode, None);
    assert_eq!(report.latest_savepoint, Some(saved));
    assert_eq!(report.completed_checkpoints, [1]);
    assert_eq!(client.list_jobs().await?[0].status, JobStatus::Canceled);
    assert!(store.latest_checkpoint().is_none());
    assert!(client.trigger_checkpoint(id).await.is_err());
    assert!(tm.deployed_attempts().is_empty());
    assert_eq!(client.list_task_executors().await?[0].free_slots, 2);
    assert!(
        matches!(client.cancel_job(id).await, Err(CancelJobError::Operation(e)) if e.code() == ErrorCode::State && e.message.contains("Canceled"))
    );
    let overview = client.cluster_overview().await?;
    assert_eq!((overview.slots_total, overview.slots_available), (2, 2));
    assert_eq!(
        (
            overview.jobs_running,
            overview.jobs_cancelled,
            overview.jobs_finished,
            overview.jobs_failed
        ),
        (0, 1, 0, 0)
    );
    assert_eq!(std::fs::read_dir(exports)?.count(), 1);
    let after = flink_state::load_savepoint(&LocalFileSystem, &location)?;
    assert_eq!((after.job_id, after.checkpoint_id), (id, 2));
    assert_eq!(counters(&after), counters(&before));
    worker.close().await?;
    rpc.close().await
}

#[tokio::test]
async fn distributed_tm_failure_recovers_exactly_once_from_checkpoint() -> Result<()> {
    let job = spec(180);
    let id = job.job_id;
    let dir = TempDir(std::env::temp_dir().join(format!("flink-counter-{id}")));
    let open =
        || FsCompletedCheckpointStore::new(Arc::new(LocalFileSystem), FsPath::new(&dir.0), id, 2);
    let store: Arc<dyn CompletedCheckpointStore> = Arc::new(open()?);
    let (rpc, leaders, client) = cluster(store.clone()).await?;
    let fault = Arc::new(HoldAck::default());
    let mut victim = TcpRpcService::bind(HOST, 0).await?;
    victim.set_fault_injector(Some(fault.clone()));
    let victim = Arc::new(victim);
    let survivor = Arc::new(TcpRpcService::bind(HOST, 0).await?);
    for (worker, name) in [(&victim, "a"), (&survivor, "b")] {
        DistributedTaskExecutor::start(
            worker.clone(),
            ResourceID::new(name),
            2,
            &leaders,
            HEARTBEAT,
        )
        .await?;
    }
    client.submit_job(job).await?;
    assert!(client
        .list_task_executors()
        .await?
        .iter()
        .all(|tm| tm.free_slots == 1));
    assert_eq!(client.trigger_checkpoint(id).await?, 1);
    sleep(Duration::from_millis(100)).await;
    assert_eq!(client.trigger_checkpoint(id).await?, 2);
    let saved = counters(&store.latest_checkpoint().unwrap());
    assert!(saved
        .iter()
        .all(|&(next, sum)| next > 2 && sum == next * (next - 1) / 2));

    // Lose a worker after its barrier but before its ACK. Checkpoint 3 must
    // abort, including the surviving worker's partial acknowledgement.
    fault.enabled.store(true, Ordering::SeqCst);
    let trigger = client.clone();
    let pending = tokio::spawn(async move { trigger.trigger_checkpoint(id).await });
    timeout(LIMIT, fault.entered.notified())
        .await
        .expect("barrier did not reach victim");
    victim.close().await?;
    assert!(pending.await.unwrap().is_err());
    let recovered = wait_for(&client, id, |r| r.failover_count == 1).await?;
    assert_eq!(recovered.restored_from_checkpoint, Some(2));
    let workers = client.list_task_executors().await?;
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0].resource_id, ResourceID::new("b"));
    assert_eq!(workers[0].free_slots, 0);
    assert_eq!(client.trigger_checkpoint(id).await?, 4);
    let restored = counters(&store.latest_checkpoint().unwrap());
    assert!(restored[0].0 >= saved[0].0);
    assert!(
        restored[1].0 > restored[0].0,
        "unaffected region should keep progressing"
    );
    let report = wait_for(&client, id, |r| r.status == JobStatus::Finished).await?;
    assert_eq!(report.completed_checkpoints, [1, 2, 4]);
    assert_eq!(report.failover_count, 1);
    assert_eq!(report.outputs, [(0, 16290), (1, 16290)].into());
    assert_eq!(client.list_task_executors().await?[0].free_slots, 2);
    assert_eq!(
        open()?
            .all_checkpoints()
            .iter()
            .map(|c| c.checkpoint_id)
            .collect::<Vec<_>>(),
        [2, 4]
    );
    survivor.close().await?;
    rpc.close().await
}

#[tokio::test]
async fn distributed_task_failure_fences_late_attempts_on_a_live_worker() -> Result<()> {
    let store = Arc::new(StandaloneCompletedCheckpointStore::new(1)?);
    let (rpc, leaders, client) = cluster(store).await?;
    let worker = Arc::new(TcpRpcService::bind(HOST, 0).await?);
    let tm = DistributedTaskExecutor::start(
        worker.clone(),
        ResourceID::new("tm"),
        2,
        &leaders,
        HEARTBEAT,
    )
    .await?;
    let id = client.submit_job(spec(80)).await?;
    let [failed, other]: [_; 2] = tm.deployed_attempts().try_into().unwrap();
    assert_eq!(client.trigger_checkpoint(id).await?, 1);
    let events = worker
        .connect_fenced::<FencedTcpRpcGateway>(
            &leaders.job_master_address,
            (leaders.job_master_id.0).0.to_vec(),
        )
        .await?;
    let update = |outcome| {
        events.call(
            "task_state_update",
            serde_json::to_vec(&(id, failed, outcome)).unwrap(),
        )
    };
    update(TaskOutcome::Failed("counter failed".into())).await?;
    let attempts = tm.deployed_attempts();
    assert!(attempts.contains(&other));
    let mut replacement = failed;
    replacement.attempt_number.0 += 1;
    assert!(attempts.contains(&replacement));
    assert!(!attempts.contains(&failed));
    update(TaskOutcome::Finished(u64::MAX)).await?;
    let report = wait_for(&client, id, |r| r.status == JobStatus::Finished).await?;
    assert_eq!(report.failover_count, 1);
    assert_eq!(report.restored_from_checkpoint, Some(1));
    assert_eq!(report.outputs, [(0, 3240), (1, 3240)].into());
    assert!(tm.deployed_attempts().is_empty());
    worker.close().await?;
    rpc.close().await
}

#[tokio::test]
async fn distributed_savepoints_survive_retention_and_stop_both_modes() -> Result<()> {
    use flink_state::load_savepoint;

    for drain in [false, true] {
        let job = spec(10_000);
        let id = job.job_id;
        let dir = TempDir(std::env::temp_dir().join(format!("flink-savepoint-test-{id}")));
        let base = dir.0.join("checkpoints");
        let target = dir.0.join("exports");
        let store = Arc::new(FsCompletedCheckpointStore::new(
            Arc::new(LocalFileSystem),
            FsPath::new(&base),
            id,
            1,
        )?);
        let (rpc, leaders, client) = cluster(store.clone()).await?;
        assert_eq!(client.cluster_overview().await?.taskmanagers, 0);
        assert!(client.list_jobs().await?.is_empty());
        let worker = Arc::new(TcpRpcService::bind(HOST, 0).await?);
        let tm = DistributedTaskExecutor::start(
            worker.clone(),
            ResourceID::new("tm"),
            3,
            &leaders,
            HEARTBEAT,
        )
        .await?;
        client.submit_job(job.clone()).await?;
        let overview = client.cluster_overview().await?;
        assert_eq!(
            (
                overview.taskmanagers,
                overview.slots_total,
                overview.slots_available
            ),
            (1, 3, 1)
        );
        assert_eq!(overview.jobs_running, 1);
        assert_eq!(client.trigger_checkpoint(id).await?, 1);
        let saved = client.trigger_savepoint(id, Some(target.clone())).await?;
        assert_eq!(saved.checkpoint_id, 2);
        assert!(PathBuf::from(&saved.external_pointer).starts_with(&target));
        assert_eq!(store.latest_checkpoint().unwrap().checkpoint_id, 1);
        assert_eq!(client.trigger_checkpoint(id).await?, 3);
        assert!(!base.join("chk-1").exists());
        let location = FsPath::new(&saved.external_pointer);
        let loaded = load_savepoint(&LocalFileSystem, &location)?;
        assert_eq!((loaded.job_id, loaded.checkpoint_id), (id, 2));
        let positions = counters(&loaded);
        let jobs = client.list_jobs().await?;
        assert_eq!(jobs.len(), 1);
        assert_eq!(
            (jobs[0].job_id, &jobs[0].name, jobs[0].status),
            (id, &job.name, JobStatus::Running)
        );
        assert_eq!(jobs[0].latest_savepoint.as_ref(), Some(&saved));
        let latest = jobs[0].latest_checkpoint.as_ref().unwrap();
        assert_eq!(latest.checkpoint_id, 3);
        assert_eq!(PathBuf::from(&latest.external_pointer), base.join("chk-3"));

        // Failure after the sources have paused must neither stop the job nor
        // remove any state. A subsequent barrier must observe running sources.
        let invalid_dir = base.join("chk-3/_metadata");
        let previous = std::fs::read(&invalid_dir)?;
        assert!(client
            .stop_with_savepoint(id, Some(invalid_dir.clone()), drain)
            .await
            .is_err());
        assert_eq!(std::fs::read(invalid_dir)?, previous);
        assert_eq!(client.trigger_checkpoint(id).await?, 5);
        let running = client.query_job_status(id).await?;
        assert_eq!(running.status, JobStatus::Running);
        assert_eq!(running.latest_savepoint.as_ref(), Some(&saved));
        assert_eq!(tm.deployed_attempts().len(), 2);
        sleep(Duration::from_millis(50)).await;
        let stopped = client
            .stop_with_savepoint(id, Some(target.clone()), drain)
            .await?;
        assert_eq!(stopped.checkpoint_id, 6);
        assert_ne!(stopped.external_pointer, saved.external_pointer);
        assert_eq!(
            load_savepoint(&LocalFileSystem, &location)?.checkpoint_id,
            2
        );
        let final_state =
            load_savepoint(&LocalFileSystem, &FsPath::new(&stopped.external_pointer))?;
        let report = client.query_job_status(id).await?;
        assert_eq!(
            report.stop_mode,
            Some(if drain {
                StopMode::Terminate
            } else {
                StopMode::Suspend
            })
        );
        assert_eq!(report.status, JobStatus::Finished);
        assert_eq!(report.completed_checkpoints, [1, 3, 5]);
        assert_eq!(report.latest_savepoint, Some(stopped.clone()));
        let history = client.query_job_checkpoints(id).await?.unwrap().completed;
        assert_eq!(history.len(), 5);
        for (snapshot, stored, kind) in [
            (&history[1], &loaded, SnapshotKind::Savepoint),
            (&history[4], &final_state, SnapshotKind::SyncSavepoint),
        ] {
            assert_eq!(snapshot.info, CheckpointInfo::from(stored));
            assert_eq!(snapshot.kind, kind);
            assert_eq!(snapshot.trigger_timestamp, stored.timestamp);
            assert_eq!(snapshot.completion_timestamp, stored.completion_timestamp);
        }
        for (index, (next, sum)) in counters(&final_state).into_iter().enumerate() {
            assert!(next > positions[index].0);
            assert_eq!(sum, next * (next - 1) / 2);
            assert_eq!(
                report.outputs.get(&(index as u32)).copied(),
                drain.then_some(sum)
            );
        }
        let jobs = client.list_jobs().await?;
        assert_eq!(jobs[0].status, JobStatus::Finished);
        assert_eq!(jobs[0].latest_savepoint.as_ref(), Some(&stopped));
        assert!(tm.deployed_attempts().is_empty());
        let overview = client.cluster_overview().await?;
        assert_eq!(
            (
                overview.jobs_running,
                overview.jobs_finished,
                overview.slots_available
            ),
            (0, 1, 3)
        );
        assert!(client.trigger_savepoint(id, Some(target)).await.is_err());
        worker.close().await?;
        rpc.close().await?;
    }
    Ok(())
}

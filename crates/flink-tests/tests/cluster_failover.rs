use flink_cluster::StandaloneRpcCluster;
use flink_core::{IntermediateDataSetID, JobVertexID, OperatorID, SubtaskIndex};
use flink_datastream::RestartStrategy;
use flink_runtime_control::{
    ClusterLeaders, DefaultExecutionGraph, DefaultExecutionGraphBuilder, DistributionPattern,
    ExecutionGraph, ExecutionState, IntermediateDataSet, JobEdge, JobStatus, ResultPartitionType,
};
use flink_state::{
    decode_checkpoint_metadata_with_type, CheckpointType, StoredCompletedCheckpoint,
    StreamStateHandle,
};
use flink_test_utils::{FaultAction, FaultRule, ManualClock, MiniClusterState, TestClock};
use flink_tests::{
    FailoverClusterHarness, FaultBridge, RestartDecision, RestartPolicySupervisor, TcpRpcHarness,
    TestWorkspace,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{fs, sync::Arc, time::Duration};
use tokio::{net::TcpListener, time::timeout};

const HEARTBEAT: Duration = Duration::from_millis(20);
const LIMIT: Duration = Duration::from_secs(10);

fn checked_counters(saved: &StoredCompletedCheckpoint) -> Vec<u64> {
    let operator = OperatorID::from_bytes(*saved.job_id.as_bytes());
    let states = &saved.operator_states[&operator];
    assert_eq!(states.len(), 2);
    (0..2)
        .map(|index| {
            let handles = &states[&SubtaskIndex(index)].managed_operator_state;
            assert_eq!(handles.len(), 1);
            let StreamStateHandle::Inline(bytes) = &handles[0].delegate else {
                panic!("expected an inline counter");
            };
            let (next, sum): (u64, u64) = serde_json::from_slice(bytes).unwrap();
            assert!(next > 1);
            assert_eq!(sum, (next - 1) * next / 2);
            next
        })
        .collect()
}

#[tokio::test]
async fn lost_task_manager_restores_only_committed_state_and_replaces_one_attempt() -> Result<()> {
    let mut cluster =
        FailoverClusterHarness::start(2, HEARTBEAT, Duration::from_secs(1), None, 10).await?;
    let lifecycle = cluster.lifecycle.clone();
    let ports = cluster.fixture.ports().unwrap();
    assert!(cluster.checkpoint_dir()?.is_dir());
    assert!(lifecycle.started.is_triggered());
    let bridge = Arc::new(FaultBridge::new(13));
    let mut rule = FaultRule::new("*", "acknowledge_checkpoint", FaultAction::ChannelDrop);
    rule.skip_first = 1;
    rule.max_triggers = Some(1);
    bridge.add_rule(rule)?;
    let victim = cluster
        .add_task_manager("a", 2, HEARTBEAT, Some(bridge.clone()))
        .await?;
    let survivor = cluster.add_task_manager("b", 2, HEARTBEAT, None).await?;
    let job = FailoverClusterHarness::counter_job_spec("recovery", 2, 240, 5);
    let id = cluster.client.submit_job(job).await?;
    let [mut replacement] = cluster.deployed_attempts(&victim)?.try_into().unwrap();
    let [unaffected] = cluster.deployed_attempts(&survivor)?.try_into().unwrap();
    replacement.attempt_number.0 += 1;

    // Wait for the live worker report before taking a nonempty checkpoint.
    timeout(LIMIT, async {
        loop {
            if cluster
                .client
                .task_executor_heartbeat(&victim)
                .await?
                .is_some_and(|p| p.deployed_tasks == 1)
            {
                return Ok::<_, RhError>(());
            }
            tokio::time::sleep(HEARTBEAT).await;
        }
    })
    .await
    .expect("no running TaskManager heartbeat")?;
    assert_eq!(cluster.client.trigger_checkpoint(id).await?, 1);
    let committed = checked_counters(&cluster.store.latest_checkpoint().unwrap());
    assert!(timeout(LIMIT, cluster.client.trigger_checkpoint(id))
        .await
        .unwrap()
        .is_err());
    assert!(bridge.first_fault_latch().is_triggered());
    assert_eq!(bridge.trigger_latch().generation(), 1);
    assert_eq!(cluster.store.latest_checkpoint().unwrap().checkpoint_id, 1);

    cluster.kill_task_manager(&victim).await?;
    let recovered = cluster
        .wait_for_job(id, LIMIT, |r| r.failover_count == 1)
        .await?;
    assert_eq!(recovered.restored_from_checkpoint, Some(1));
    assert_eq!(recovered.completed_checkpoints, [1]);
    let attempts = cluster.deployed_attempts(&survivor)?;
    assert_eq!(attempts.len(), 2);
    assert!(attempts.contains(&unaffected) && attempts.contains(&replacement));
    assert_eq!(cluster.client.trigger_checkpoint(id).await?, 3);
    let resumed = checked_counters(&cluster.store.latest_checkpoint().unwrap());
    assert!(resumed
        .iter()
        .zip(committed)
        .all(|(&after, before)| after >= before));
    let finished = cluster
        .wait_for_job(id, LIMIT, |r| r.status == JobStatus::Finished)
        .await?;
    assert_eq!(finished.completed_checkpoints, [1, 3]);
    assert_eq!(finished.outputs, [(0, 28_920), (1, 28_920)].into());
    assert_eq!(finished.failover_count, 1);
    let workers = cluster.client.list_task_executors().await?;
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0].free_slots, 2);
    let root = cluster.shutdown().await?;
    assert!(!root.exists());
    assert!(lifecycle.stopped.is_triggered());
    assert_eq!(lifecycle.transitions.generation(), 4);
    assert_eq!(
        lifecycle.recorded_events(),
        [
            ("before_start", MiniClusterState::Created, None),
            ("after_start", MiniClusterState::Running, Some(ports)),
            ("before_stop", MiniClusterState::Running, Some(ports)),
            ("after_stop", MiniClusterState::Stopped, None),
        ]
    );
    for port in [ports.jobmanager_rpc, ports.taskmanager_rpc, ports.rest] {
        TcpListener::bind(("127.0.0.1", port)).await?;
    }
    Ok(())
}

#[tokio::test]
async fn new_job_master_fences_the_old_leader_and_reopens_the_disk_checkpoint() -> Result<()> {
    let workspace = TestWorkspace::new("job_master", 1)?;
    let dir = workspace.mkdir("checkpoints")?;
    let port = workspace.port(0)?;
    let bind = || {
        StandaloneRpcCluster::bind(
            "127.0.0.1",
            port,
            Duration::from_secs(3),
            Some(dir.clone()),
            None,
        )
    };
    let observer = TcpRpcHarness::bind(None).await?;
    let first = bind().await?;
    first.start_local_worker(2).await?;
    let leaders = ClusterLeaders::discover(&observer.service, first.rpc_addr()).await?;
    let job = FailoverClusterHarness::counter_job_spec("recover_disk", 2, 120, 4);
    let id = first.client().submit_job(job.clone()).await?;
    assert_eq!(first.client().trigger_checkpoint(id).await?, 1);
    first.shutdown().await?;
    let metadata = dir.join(id.to_string()).join("chk-1/_metadata");
    let (kind, saved) = decode_checkpoint_metadata_with_type(&fs::read(metadata)?)?;
    assert_eq!((kind, saved.job_id), (CheckpointType::Checkpoint, id));
    let positions = checked_counters(&saved);

    let second = bind().await?;
    let current = ClusterLeaders::discover(&observer.service, second.rpc_addr()).await?;
    assert_eq!(leaders.job_master_address, current.job_master_address);
    assert_ne!(leaders.job_master_id, current.job_master_id);
    let old = observer
        .connect_fenced(
            &current.job_master_address,
            leaders.job_master_id.0 .0.to_vec(),
        )
        .await;
    assert_eq!(old.err().unwrap().code(), ErrorCode::Fencing);
    second.start_local_worker(2).await?;
    assert_eq!(second.client().submit_job(job).await?, id);
    let running = second.client().query_job_status(id).await?;
    assert_eq!(running.restored_from_checkpoint, Some(1));
    assert_eq!(second.client().trigger_checkpoint(id).await?, 2);
    let (_, next) = decode_checkpoint_metadata_with_type(&fs::read(
        dir.join(id.to_string()).join("chk-2/_metadata"),
    )?)?;
    assert!(checked_counters(&next)
        .into_iter()
        .zip(positions)
        .all(|(after, before)| after >= before));
    let final_report = timeout(LIMIT, async {
        loop {
            let report = second.client().query_job_status(id).await?;
            if report.status.is_terminal() {
                return Ok::<_, RhError>(report);
            }
            tokio::time::sleep(HEARTBEAT).await;
        }
    })
    .await
    .expect("restored job did not finish")?;
    assert_eq!(final_report.status, JobStatus::Finished);
    assert_eq!(final_report.outputs, [(0, 7260), (1, 7260)].into());
    assert_eq!(final_report.completed_checkpoints, [1, 2]);
    second.shutdown().await?;
    observer.close().await?;
    assert!(!workspace.into_root_and_cleanup().exists());
    Ok(())
}

fn pipeline() -> Result<DefaultExecutionGraph> {
    let mut job = FailoverClusterHarness::counter_job_spec("pipeline", 1, 10, 0).job_graph();
    let mut sink = job.vertices[0].clone();
    sink.id = JobVertexID::new();
    sink.name = "sink".into();
    sink.operator_ids = vec![OperatorID::new()];
    let id = IntermediateDataSetID::new();
    let source = &mut job.vertices[0];
    source.results.push(IntermediateDataSet {
        id,
        producer: source.id,
        result_type: ResultPartitionType::PipelinedBounded,
    });
    sink.inputs.push(JobEdge {
        output_tag: None,
        source: id,
        target: sink.id,
        distribution_pattern: DistributionPattern::Pointwise,
        is_broadcast: false,
        is_forward: true,
        type_number: 0,
    });
    job.vertices.push(sink);
    DefaultExecutionGraphBuilder::build(&job)
}

fn start_attempts(graph: &mut DefaultExecutionGraph) -> Result<()> {
    graph.transition_to_running()?;
    let attempts: Vec<_> = graph
        .execution_vertices()
        .iter()
        .map(|v| v.attempt_id)
        .collect();
    for attempt in attempts {
        for state in [
            ExecutionState::Scheduled,
            ExecutionState::Deploying,
            ExecutionState::Running,
        ] {
            assert!(graph.update_state(attempt, state)?);
        }
    }
    Ok(())
}

#[test]
fn fixed_delay_restarts_the_pipeline_then_exhausts_its_budget() -> Result<()> {
    let mut graph = pipeline()?;
    let clock = ManualClock::new(100);
    let mut policy = RestartPolicySupervisor::new(
        RestartStrategy::FixedDelay {
            attempts: 2,
            delay_ms: 35,
        },
        clock.clone(),
    );
    let cause = RhError::new(ErrorCode::State, "lost partition");
    let vertex = graph.execution_vertices()[0].id();
    let region = graph.pipelined_regions()[0].clone();
    assert_eq!(region.len(), 2);
    for attempt in 1..=2 {
        start_attempts(&mut graph)?;
        let stale = graph.execution_vertex(vertex).unwrap().attempt_id;
        assert_eq!(
            policy.on_vertex_failure(&mut graph, vertex, &cause)?,
            RestartDecision::Restart {
                attempt,
                scheduled_at_ms: 100 + u64::from(attempt) * 35,
                vertices: region.clone(),
            }
        );
        assert_eq!(graph.status(), JobStatus::Created);
        assert!(graph
            .execution_vertices()
            .iter()
            .all(|v| v.attempt_id.attempt_number.0 == attempt));
        assert!(!graph.update_state(stale, ExecutionState::Finished)?);
    }
    start_attempts(&mut graph)?;
    assert_eq!(
        policy.on_vertex_failure(&mut graph, vertex, &cause)?,
        RestartDecision::TerminalFailure {
            attempts_used: 2,
            final_status: JobStatus::Failed,
        }
    );
    assert_eq!(clock.now_millis(), 170);
    let (error, time) = graph.failure().unwrap();
    assert_eq!((&error.message, *time), (&cause.message, 170));
    Ok(())
}

#[test]
fn no_restart_fails_immediately_and_cancels_the_other_vertex() -> Result<()> {
    let mut graph = pipeline()?;
    start_attempts(&mut graph)?;
    let vertex = graph.execution_vertices()[0].id();
    let mut policy = RestartPolicySupervisor::new(RestartStrategy::NoRestart, ManualClock::new(17));
    let cause = RhError::new(ErrorCode::Network, "worker disconnected");
    assert_eq!(
        policy.on_vertex_failure(&mut graph, vertex, &cause)?,
        RestartDecision::TerminalFailure {
            attempts_used: 0,
            final_status: JobStatus::Failed,
        }
    );
    assert_eq!(
        graph.execution_vertices()[1].state(),
        ExecutionState::Canceled
    );
    assert_eq!(graph.failure().unwrap().0.code(), ErrorCode::Network);
    assert_eq!(policy.clock().now_millis(), 17);
    assert!(policy
        .on_vertex_failure(&mut graph, vertex, &cause)
        .is_err());
    Ok(())
}

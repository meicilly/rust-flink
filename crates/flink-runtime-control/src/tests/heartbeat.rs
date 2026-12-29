use super::*;
use async_trait::async_trait;
use flink_core::ResourceID;
use flink_rpc::{DefaultHeartbeatManager, RpcAction, RpcFaultInjector, RpcService, TcpRpcService};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::time::{advance, sleep, timeout, Instant};

const INTERVAL: Duration = Duration::from_millis(10);
const TIMEOUT: Duration = Duration::from_millis(35);

#[derive(Default)]
struct Listener {
    timeouts: Mutex<Vec<(ResourceID, Instant)>>,
    unreachable: Mutex<Vec<ResourceID>>,
    sent: AtomicUsize,
    received: Mutex<Vec<(ResourceID, usize)>>,
}

impl HeartbeatListener<usize, usize> for Listener {
    fn notify_heartbeat_timeout(&self, id: &ResourceID) {
        self.timeouts
            .lock()
            .unwrap()
            .push((id.clone(), Instant::now()));
    }

    fn notify_target_unreachable(&self, id: &ResourceID) {
        self.unreachable.lock().unwrap().push(id.clone());
    }

    fn report_payload(&self, id: &ResourceID, payload: usize) {
        self.received.lock().unwrap().push((id.clone(), payload));
    }

    fn retrieve_payload(&self, _: &ResourceID) -> usize {
        self.sent.fetch_add(1, Ordering::Relaxed) + 1
    }
}

async fn tick(duration: Duration) {
    advance(duration).await;
    tokio::task::yield_now().await;
}

#[test]
fn services_validate_intervals_and_failure_thresholds() {
    assert!(HeartbeatServicesImpl::new(Duration::ZERO, TIMEOUT, 1).is_err());
    assert!(HeartbeatServicesImpl::new(TIMEOUT, INTERVAL, 1).is_err());
    assert!(HeartbeatServicesImpl::new(INTERVAL, Duration::MAX, 1).is_err());
    assert!(HeartbeatServicesImpl::new(INTERVAL, TIMEOUT, 0).is_err());
    assert!(HeartbeatServicesImpl::new(INTERVAL, TIMEOUT, -2).is_err());
    assert!(HeartbeatServicesImpl::new(INTERVAL, INTERVAL, FAILED_RPC_DETECTION_DISABLED).is_ok());
}

#[tokio::test(start_paused = true)]
async fn bidirectional_payloads_keep_peers_alive_then_silence_times_out_exactly_once() -> Result<()>
{
    let services = HeartbeatServicesImpl::new(INTERVAL, TIMEOUT, 2)?;
    let jm = ResourceID::new("jm");
    let tm = ResourceID::new("tm");
    let sent = Arc::new(Listener::default());
    let replies = Arc::new(Listener::default());
    let sender = services.create_heartbeat_manager_sender(jm.clone(), sent.clone());
    let receiver = services.create_heartbeat_manager(tm.clone(), replies.clone());
    receiver.request_heartbeat(&jm, 1000).await?;
    assert!(replies.received.lock().unwrap().is_empty());
    receiver.monitor_target(jm.clone(), sender.clone());
    sender.monitor_target(tm.clone(), receiver.clone());
    assert_eq!(sender.last_heartbeat_from(&tm), None);
    let monitor = sender.monitor(&tm).unwrap();
    tick(Duration::ZERO).await;
    for _ in 0..12 {
        tick(INTERVAL).await;
    }
    assert!(sender.last_heartbeat_from(&tm).is_some());
    assert!(receiver.last_heartbeat_from(&jm).is_some());
    assert_eq!(monitor.state(), HeartbeatMonitorState::Running);
    assert!(sent.timeouts.lock().unwrap().is_empty());
    assert!(replies.timeouts.lock().unwrap().is_empty());
    let requests = replies.received.lock().unwrap().clone();
    let responses = sent.received.lock().unwrap().clone();
    assert!(requests.len() >= 12);
    assert_eq!(responses.len(), requests.len());
    for (i, (request, reply)) in requests.into_iter().zip(responses).enumerate() {
        assert_eq!(request, (jm.clone(), i + 1));
        assert_eq!(reply, (tm.clone(), i + 1));
    }

    // The stopped receiver returns successful RPC acknowledgements but sends
    // no heartbeat payload. Only an actual response can postpone the deadline.
    receiver.stop();
    let last = Instant::now();
    tick(TIMEOUT - Duration::from_millis(1)).await;
    assert!(sent.timeouts.lock().unwrap().is_empty());
    tick(Duration::from_millis(1)).await;
    assert_eq!(monitor.state(), HeartbeatMonitorState::TimedOut);
    sender.receive_heartbeat(&tm, 999).await?;
    tick(TIMEOUT * 4).await;
    assert_eq!(
        *sent.timeouts.lock().unwrap(),
        [(tm.clone(), last + TIMEOUT)]
    );
    assert!(sent.unreachable.lock().unwrap().is_empty());
    assert_eq!(
        sent.received.lock().unwrap().len(),
        replies.sent.load(Ordering::Relaxed)
    );
    sender.stop();
    assert_eq!(sender.last_heartbeat_from(&tm), None);
    Ok(())
}

#[derive(Default)]
struct FailingTarget(AtomicUsize);

#[async_trait]
impl HeartbeatTarget<usize> for FailingTarget {
    async fn request_heartbeat(&self, _: &ResourceID, _: usize) -> Result<()> {
        if self.0.fetch_add(1, Ordering::Relaxed) == 1 {
            Ok(())
        } else {
            Err(RhError::new(ErrorCode::Rpc, "unreachable"))
        }
    }
    async fn receive_heartbeat(&self, _: &ResourceID, _: usize) -> Result<()> {
        Err(RhError::new(ErrorCode::Rpc, "reply failed"))
    }
}

#[tokio::test(start_paused = true)]
async fn only_consecutive_rpc_failures_trigger_early_removal() -> Result<()> {
    let listener = Arc::new(Listener::default());
    let manager = HeartbeatServicesImpl::new(INTERVAL, TIMEOUT * 10, 2)?
        .create_heartbeat_manager_sender(ResourceID::new("jm"), listener.clone());
    let id = ResourceID::new("worker");
    let target = Arc::new(FailingTarget::default());
    manager.monitor_target(id.clone(), target.clone());
    manager.monitor_target(id.clone(), Arc::new(FailingTarget::default()));
    let monitor = manager.monitor(&id).unwrap();
    tick(Duration::ZERO).await;
    assert_eq!(monitor.failed_rpc_requests(), 1);
    tick(INTERVAL).await;
    assert_eq!(monitor.failed_rpc_requests(), 0);
    tick(INTERVAL).await;
    assert_eq!(monitor.failed_rpc_requests(), 1);
    assert!(listener.unreachable.lock().unwrap().is_empty());
    tick(INTERVAL).await;
    assert_eq!(monitor.state(), HeartbeatMonitorState::Unreachable);
    tick(TIMEOUT * 20).await;
    assert_eq!(target.0.load(Ordering::Relaxed), 4);
    assert_eq!(*listener.unreachable.lock().unwrap(), [id]);
    assert!(listener.timeouts.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn passive_timeout_disabled_rpc_detection_and_terminal_stop() -> Result<()> {
    let listener = Arc::new(Listener::default());
    let receiver = HeartbeatServicesImpl::new(INTERVAL, TIMEOUT, FAILED_RPC_DETECTION_DISABLED)?
        .create_heartbeat_manager(ResourceID::new("tm"), listener.clone());
    let jm = ResourceID::new("jm");
    let target = Arc::new(FailingTarget::default());
    receiver.monitor_target(jm.clone(), target.clone());
    let first = receiver.monitor(&jm).unwrap();
    for i in 1..=3 {
        assert!(receiver.request_heartbeat(&jm, i).await.is_err());
        tick(INTERVAL).await;
    }
    assert_eq!(first.failed_rpc_requests(), 3);
    assert_eq!(first.state(), HeartbeatMonitorState::Running);
    assert!(listener.unreachable.lock().unwrap().is_empty());
    receiver.unmonitor_target(&jm);
    assert_eq!(first.state(), HeartbeatMonitorState::Canceled);
    receiver.monitor_target(jm.clone(), target.clone());
    let next = receiver.monitor(&jm).unwrap();
    tick(TIMEOUT).await;
    assert_eq!(next.state(), HeartbeatMonitorState::TimedOut);
    assert_eq!(listener.timeouts.lock().unwrap().len(), 1);
    receiver.unmonitor_target(&jm);
    receiver.monitor_target(jm.clone(), target.clone());
    let last = receiver.monitor(&jm).unwrap();
    receiver.stop();
    receiver.stop();
    receiver.monitor_target(jm.clone(), target.clone());
    receiver.receive_heartbeat(&jm, 10).await?;
    tick(TIMEOUT * 2).await;
    assert_eq!(last.state(), HeartbeatMonitorState::Canceled);
    assert!(receiver.monitor(&jm).is_none());
    assert_eq!(listener.timeouts.lock().unwrap().len(), 1);
    assert_eq!(listener.received.lock().unwrap().len(), 3);
    assert_eq!(Arc::strong_count(&target), 1);
    Ok(())
}

#[derive(Default)]
struct Hung(AtomicUsize);

#[async_trait]
impl HeartbeatTarget<usize> for Hung {
    async fn receive_heartbeat(&self, _: &ResourceID, _: usize) -> Result<()> {
        unreachable!()
    }

    async fn request_heartbeat(&self, _: &ResourceID, _: usize) -> Result<()> {
        self.0.fetch_add(1, Ordering::Relaxed);
        std::future::pending().await
    }
}

#[tokio::test(start_paused = true)]
async fn hung_rpc_is_bounded_and_does_not_starve_a_healthy_rpc_peer() -> Result<()> {
    let start = Instant::now();
    let listener = Arc::new(Listener::default());
    let sender = HeartbeatServicesImpl::new(INTERVAL, TIMEOUT, 2)?
        .create_heartbeat_manager_sender(ResourceID::new("jm"), listener.clone());
    let bad = Arc::new(Hung::default());
    let id = ResourceID::new("bad");
    let good = ResourceID::new("healthy");
    let peer = Arc::new(DefaultHeartbeatManager::with_payload(
        good.clone(),
        |_, n: usize| n + 10,
    ));
    peer.monitor_target(ResourceID::new("jm"), sender.clone());
    sender.monitor_target(id.clone(), bad.clone());
    sender.monitor_target(good.clone(), peer.clone());
    tick(Duration::ZERO).await;
    for _ in 0..3 {
        tick(INTERVAL).await;
    }
    tick(TIMEOUT - INTERVAL * 3).await;
    assert_eq!(
        *listener.timeouts.lock().unwrap(),
        [(id.clone(), start + TIMEOUT)]
    );
    assert_eq!(bad.0.load(Ordering::Relaxed), 1);
    sender.unmonitor_target(&id);
    tick(INTERVAL).await;
    assert_eq!(Arc::strong_count(&bad), 1);
    let received = listener.received.lock().unwrap().clone();
    assert!(received.len() >= 4 && received.iter().all(|(id, n)| *id == good && *n > 10));
    sender.stop();
    peer.stop();
    tick(TIMEOUT * 2).await;
    assert_eq!(listener.timeouts.lock().unwrap().len(), 1);
    Ok(())
}

struct InterruptProbes {
    victim: String,
    action: RpcAction,
    enabled: AtomicBool,
    interrupted: AtomicUsize,
}

impl RpcFaultInjector for InterruptProbes {
    fn before_call(&self, address: &str, method: &str) -> Result<RpcAction> {
        if method == "request_heartbeat"
            && address == self.victim
            && self.enabled.load(Ordering::SeqCst)
        {
            self.interrupted.fetch_add(1, Ordering::SeqCst);
            return Ok(self.action);
        }
        Ok(RpcAction::Pass)
    }
}

async fn exercise_failover(
    action: RpcAction,
    heartbeat_timeout: Duration,
    expected_probes: usize,
) -> Result<()> {
    const HOST: &str = "127.0.0.1";
    let victim_rpc = Arc::new(TcpRpcService::bind(HOST, 0).await?);
    let healthy_rpc = Arc::new(TcpRpcService::bind(HOST, 0).await?);
    let mut rpc = TcpRpcService::bind(HOST, 0).await?;
    let fault = Arc::new(InterruptProbes {
        victim: format!("tcp://{HOST}:{}/taskexecutor", victim_rpc.port()),
        action,
        enabled: AtomicBool::new(false),
        interrupted: AtomicUsize::new(0),
    });
    rpc.set_fault_injector(Some(fault.clone()));
    let rpc = Arc::new(rpc);
    let services = HeartbeatServicesImpl::new(Duration::from_millis(20), heartbeat_timeout, 3)?;
    let rm = DistributedResourceManager::start_with_heartbeat_services(
        rpc.clone(),
        ResourceManagerId(LeaderSessionID([1; 16])),
        services,
    )?;
    let master = DistributedJobMaster::start(
        rpc.clone(),
        JobMasterId(LeaderSessionID([2; 16])),
        &rm.address,
        rm.id,
        Arc::new(StandaloneCompletedCheckpointStore::new(2)?),
    )
    .await?;
    let client = DistributedClusterClient::connect(&rpc, &master.leaders).await?;
    let a = ResourceID::new("a");
    let b = ResourceID::new("b");
    let victim =
        DistributedTaskExecutor::start(victim_rpc.clone(), a.clone(), 2, &master.leaders, INTERVAL)
            .await?;
    let healthy = DistributedTaskExecutor::start(
        healthy_rpc.clone(),
        b.clone(),
        2,
        &master.leaders,
        INTERVAL,
    )
    .await?;
    let id = client
        .submit_job(DistributedJobSpec {
            job_id: JobID::new(),
            name: "heartbeat failover".into(),
            parallelism: 2,
            target_count: 160,
            step_delay_ms: 5,
        })
        .await?;
    let [mut replacement]: [_; 1] = victim.deployed_attempts().try_into().unwrap();
    let [unaffected]: [_; 1] = healthy.deployed_attempts().try_into().unwrap();
    replacement.attempt_number.0 += 1;
    for worker in [&a, &b] {
        timeout(Duration::from_secs(2), async {
            loop {
                if let Some(report) = client.task_executor_heartbeat(worker).await? {
                    if report.deployed_tasks == 1 {
                        assert_eq!(&report.resource_id, worker);
                        assert_eq!(report.num_slots, 2);
                        return Ok::<_, RhError>(());
                    }
                }
                sleep(INTERVAL).await;
            }
        })
        .await
        .expect("no live deployment in heartbeat report")?;
    }
    assert_eq!(client.trigger_checkpoint(id).await?, 1);
    assert_eq!(client.query_job_status(id).await?.failover_count, 0);

    // Leave both TCP endpoints and both counters alive. Only the RM's probes
    // to one TaskExecutor are interrupted, without a shutdown or manual loss RPC.
    fault.enabled.store(true, Ordering::SeqCst);
    let recovered = timeout(Duration::from_secs(2), async {
        loop {
            let report = client.query_job_status(id).await?;
            assert_eq!(report.status, JobStatus::Running, "{report:?}");
            if report.failover_count > 0 {
                return Ok::<_, RhError>(report);
            }
            sleep(INTERVAL).await;
        }
    })
    .await
    .expect("job was not rescheduled")?;
    assert_eq!(fault.interrupted.load(Ordering::SeqCst), expected_probes);
    assert_eq!(recovered.failover_count, 1);
    assert_eq!(recovered.restored_from_checkpoint, Some(1));
    assert!(client.task_executor_heartbeat(&a).await?.is_none());
    let workers = client.list_task_executors().await?;
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0].resource_id, b);
    assert_eq!(workers[0].free_slots, 0);
    let attempts = healthy.deployed_attempts();
    assert_eq!(attempts.len(), 2);
    assert!(attempts.contains(&unaffected) && attempts.contains(&replacement));
    let final_report = timeout(Duration::from_secs(5), async {
        loop {
            let report = client.query_job_status(id).await?;
            if report.status.is_terminal() {
                return Ok::<_, RhError>(report);
            }
            sleep(INTERVAL).await;
        }
    })
    .await
    .expect("recovered job did not finish")?;
    assert_eq!(final_report.status, JobStatus::Finished);
    assert_eq!(final_report.outputs, [(0, 12880), (1, 12880)].into());
    assert_eq!(final_report.failover_count, 1);
    assert!(healthy.deployed_attempts().is_empty());
    assert!(victim.deployed_attempts().is_empty());
    let overview = client.cluster_overview().await?;
    assert_eq!(
        (
            overview.taskmanagers,
            overview.slots_total,
            overview.slots_available
        ),
        (1, 2, 2)
    );
    master.shutdown().await?;
    rm.shutdown().await?;
    victim_rpc.close().await?;
    healthy_rpc.close().await?;
    rpc.close().await
}

#[tokio::test]
async fn hung_tcp_probe_evicts_worker_and_recovers_region_from_checkpoint() -> Result<()> {
    exercise_failover(
        RpcAction::Delay(Duration::from_secs(10)),
        Duration::from_millis(250),
        1,
    )
    .await
}

#[tokio::test]
async fn three_failed_tcp_probes_recover_before_the_long_timeout() -> Result<()> {
    exercise_failover(RpcAction::Drop, Duration::from_secs(10), 3).await
}

use super::{state_error, YarnAmEntrypointConfig};
use flink_core::JobID;
use flink_runtime_control::DistributedClusterClient;
use flink_yarn::{
    AMRMClient, Container, ContainerExitStatus, ContainerId, ContainerLaunchContext,
    ContainerLaunchContextBuilder, ResourceSpec, YarnApplicationState, YarnDriverHandle,
    YarnHeartbeatLoop, YarnNodeManagerClient, YarnResourceManagerDriver, YarnWorkerEventHandler,
    YarnWorkerNode,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{watch, Mutex as AsyncMutex},
    time::{sleep, Instant},
};

#[derive(Default)]
struct State {
    active: BTreeMap<ContainerId, Container>,
    stopped_during_launch: Option<ContainerId>,
    // Includes requests still awaiting a grant or a replacement.
    desired: usize,
}

struct Events {
    state: Mutex<State>,
    stopped: watch::Sender<Option<(ErrorCode, String)>>,
}

impl YarnWorkerEventHandler for Events {
    fn on_worker_started(&self, worker: YarnWorkerNode) {
        let id = worker.container.id;
        tracing::info!(%id, "YARN TaskManager launched");
        let mut state = self.state.lock().unwrap();
        if state.stopped_during_launch.take() != Some(id) {
            state.active.insert(id, worker.container);
        }
    }

    fn on_worker_terminated(&self, id: ContainerId, status: ContainerExitStatus) {
        tracing::info!(%id, ?status, "YARN TaskManager terminated");
        let mut state = self.state.lock().unwrap();
        state.active.remove(&id);
        // The driver itself requests replacements for every other exit.
        if matches!(
            status,
            ContainerExitStatus::Success | ContainerExitStatus::Released
        ) {
            state.desired = state.desired.saturating_sub(1);
        }
    }

    fn on_fatal_error(&self, error: RhError) {
        tracing::error!(%error, "YARN heartbeat failed");
        self.stopped
            .send_replace(Some((error.code(), error.message)));
    }
}

// Supply the actual bound RPC endpoint, which is only known after the AM
// starts. The driver owns the command, slot count, resource ID and localization.
struct NativeNodeManager {
    inner: Arc<dyn YarnNodeManagerClient>,
    rpc: SocketAddr,
    binary: Option<String>,
    events: Arc<Events>,
}

pub(super) type NodeCall<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

impl YarnNodeManagerClient for NativeNodeManager {
    fn start_container<'s, 'c, 'a>(
        &'s self,
        container: &'c Container,
        mut context: ContainerLaunchContext,
    ) -> NodeCall<'a>
    where
        's: 'a,
        'c: 'a,
        Self: 'a,
    {
        Box::pin(async move {
            if self.events.stopped.borrow().is_some() {
                return Err(state_error("AM is stopping"));
            }
            context.environment.insert(
                "FLINK_JOBMANAGER_RPC_ADDRESS".into(),
                self.rpc.ip().to_string(),
            );
            context.environment.insert(
                "FLINK_JOBMANAGER_RPC_PORT".into(),
                self.rpc.port().to_string(),
            );
            // Only the AM reads the descriptor's config.yaml.
            context.environment.remove("FLINK_CONFIG_FILE");
            if let Some(path) = &self.binary {
                context.commands = ContainerLaunchContextBuilder::new(path)
                    .args(["--serve"])
                    .redirect_logs("taskmanager")
                    .build()?
                    .commands;
            }
            self.inner.start_container(container, context).await?;
            // Shutdown may have taken its active-worker snapshot during launch.
            if self.events.stopped.borrow().is_some() {
                self.inner
                    .stop_container(container.id, &container.node_id)
                    .await?;
                self.events.state.lock().unwrap().stopped_during_launch = Some(container.id);
            }
            Ok(())
        })
    }

    fn stop_container<'s, 'n, 'a>(&'s self, id: ContainerId, node: &'n str) -> NodeCall<'a>
    where
        's: 'a,
        'n: 'a,
        Self: 'a,
    {
        self.inner.stop_container(id, node)
    }
}

pub(crate) struct YarnWorkers {
    driver: YarnDriverHandle,
    nm: Arc<dyn YarnNodeManagerClient>,
    events: Arc<Events>,
    capability: ResourceSpec,
    slots: u32,
    timeout: Duration,
    // Never retire an idle container between the capacity check and the
    // JobMaster reserving its slots. Heartbeats run independently of this lock.
    admission: AsyncMutex<()>,
}

impl YarnWorkers {
    pub(super) async fn start(
        config: &YarnAmEntrypointConfig,
        rm: Arc<dyn AMRMClient>,
        nm: Arc<dyn YarnNodeManagerClient>,
        rpc: SocketAddr,
        tracking: &str,
    ) -> Result<Arc<Self>> {
        let id = config
            .options
            .application_id
            .ok_or_else(|| super::invalid("missing YARN application ID"))?;
        let events = Arc::new(Events {
            state: Mutex::default(),
            stopped: watch::channel(None).0,
        });
        let node = Arc::new(NativeNodeManager {
            inner: nm.clone(),
            rpc,
            binary: config.options.task_manager_binary.clone(),
            events: events.clone(),
        });
        let driver = YarnResourceManagerDriver::with_clients(
            rm,
            node,
            config.options.clone(),
            &config.submission(id)?,
        )?;
        let driver = YarnHeartbeatLoop::new(driver)
            .with_event_handler(events.clone())
            .start(tracking)
            .await?;
        Ok(Arc::new(Self {
            driver,
            nm,
            events,
            capability: config.options.task_manager,
            slots: config.options.slots_per_task_manager,
            timeout: config.worker_timeout,
            admission: AsyncMutex::new(()),
        }))
    }

    pub(super) fn active(&self) -> Vec<Container> {
        self.events
            .state
            .lock()
            .unwrap()
            .active
            .values()
            .cloned()
            .collect()
    }

    pub(super) fn wake_up(&self) {
        self.driver.wake_up();
    }

    pub(super) async fn stopped(&self) -> RhError {
        let mut receiver = self.events.stopped.subscribe();
        let reason = receiver.wait_for(Option::is_some).await.unwrap();
        let (code, message) = reason.as_ref().unwrap();
        RhError::new(*code, message.clone())
    }

    pub(super) fn close_admission(&self) {
        self.events.stopped.send_if_modified(|reason| {
            if reason.is_none() {
                *reason = Some((ErrorCode::Cancelled, "YARN AM is stopping".into()));
                true
            } else {
                false
            }
        });
    }

    pub(super) async fn request(&self) -> Result<u64> {
        if self.events.stopped.borrow().is_some() {
            return Err(state_error("AM is stopping"));
        }
        self.events.state.lock().unwrap().desired += 1;
        let result = self.driver.request_resource(self.capability).await;
        if result.is_err() {
            self.events.state.lock().unwrap().desired -= 1;
        }
        result
    }

    pub(super) async fn release(&self, id: ContainerId) -> Result<()> {
        let _guard = self.admission.lock().await;
        self.stop_worker(id).await
    }

    async fn stop_worker(&self, id: ContainerId) -> Result<()> {
        let node = self
            .events
            .state
            .lock()
            .unwrap()
            .active
            .get(&id)
            .ok_or_else(|| state_error(format!("unknown active container {id}")))?
            .node_id
            .clone();
        // RM release alone does not send the NM stop RPC. Always attempt both.
        let stop = self.nm.stop_container(id, &node).await;
        let release = self.driver.release_resource(id).await;
        // A heartbeat may already have consumed the NM's completion.
        if release.is_err() && !self.events.state.lock().unwrap().active.contains_key(&id) {
            return stop;
        }
        stop.and(release)
    }

    async fn wait_for_slots(
        &self,
        client: &DistributedClusterClient,
        required: u32,
        issued: &mut BTreeSet<u64>,
    ) -> Result<()> {
        let deadline = Instant::now() + self.timeout;
        let check_deadline = || {
            if Instant::now() >= deadline {
                Err(RhError::new(
                    ErrorCode::Backpressure,
                    "YARN TaskManager registration timed out",
                ))
            } else {
                Ok(())
            }
        };
        loop {
            check_deadline()?;
            let registered = client.list_task_executors().await?;
            let (active, desired) = {
                let state = self.events.state.lock().unwrap();
                (
                    state
                        .active
                        .keys()
                        .map(ToString::to_string)
                        .collect::<BTreeSet<_>>(),
                    state.desired,
                )
            };
            let mut free = 0u64;
            let mut ready = 0;
            for worker in &registered {
                if active.contains(&worker.resource_id.resource_id) {
                    ready += 1;
                    free += u64::from(worker.free_slots);
                }
            }
            // Expired workers remain visible to the control-plane allocator
            // until its heartbeat timeout. Do not reserve those stale slots.
            if free >= u64::from(required) && ready == registered.len() {
                return Ok(());
            }
            let missing = u64::from(required)
                .saturating_sub(free)
                .div_ceil(u64::from(self.slots)) as usize;
            for _ in desired.saturating_sub(ready)..missing {
                // Never time out an accepted request before learning the ID
                // that cancellation needs.
                check_deadline()?;
                issued.insert(self.request().await?);
            }
            sleep(Duration::from_millis(25)).await;
        }
    }

    pub(crate) async fn submit(
        &self,
        client: &DistributedClusterClient,
        plan: &crate::JobGraphExecution,
    ) -> Result<JobID> {
        let _guard = self.admission.lock().await;
        let mut issued = BTreeSet::new();
        let ready = tokio::select! {
            error = self.stopped() => return Err(error),
            result = self.wait_for_slots(client, plan.required_slots(), &mut issued) => result,
        };
        if let Err(error) = ready {
            // A failed admission owns no slots. Withdraw its pending asks and
            // stop grants that arrived while the cancellations were in flight.
            for &request in &issued {
                if self.driver.cancel_request(request).await.is_ok() {
                    self.events.state.lock().unwrap().desired -= 1;
                }
            }
            for worker in self.active() {
                if issued.contains(&worker.request_id) {
                    if let Err(cleanup) = self.stop_worker(worker.id).await {
                        tracing::warn!(%cleanup, "failed to roll back TaskManager launch");
                    }
                }
            }
            return Err(error);
        }
        plan.submit(client).await
    }

    pub(crate) async fn release_idle(&self, client: &DistributedClusterClient) -> Result<()> {
        let _guard = self.admission.lock().await;
        if self.events.stopped.borrow().is_some() {
            return Ok(());
        }
        let registered = client.list_task_executors().await?;
        for container in self.active() {
            if registered.iter().any(|w| {
                w.resource_id.resource_id == container.id.to_string() && w.free_slots == w.num_slots
            }) {
                self.stop_worker(container.id).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn shutdown(
        &self,
        state: YarnApplicationState,
        diagnostics: &str,
    ) -> Result<()> {
        let _guard = self.admission.lock().await;
        let mut result = Ok(());
        for worker in self.active() {
            result = result.and(self.stop_worker(worker.id).await);
        }
        let deregister = self.driver.shutdown(state, diagnostics).await;
        deregister.and(result)
    }
}

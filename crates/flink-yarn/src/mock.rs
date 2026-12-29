//! In-memory ResourceManager and NodeManager with deterministic allocation.
//! A shared mutex covers one protocol operation at a time and is never held
//! across an await point. Capacity is derived from live records, so completion,
//! release, AM failure and application kill cannot leak reservations.
use crate::{
    config_error, nonempty, state_error, AMRMClient, AllocateResponse, ApplicationId,
    ApplicationReport, ApplicationSubmissionContext, Container, ContainerExitStatus, ContainerId,
    ContainerLaunchContext, ContainerRequest, ContainerStatus, QueueInfo, ResourceSpec,
    YarnApplicationState as State, YarnClient, YarnNodeManagerClient,
};
use async_trait::async_trait;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard},
};

#[derive(Default)]
struct Workers {
    pending: BTreeMap<u64, ContainerRequest>,
    allocated: BTreeMap<ContainerId, Container>,
    launched: BTreeMap<ContainerId, ContainerLaunchContext>,
    completed: Vec<ContainerStatus>,
    sequence: u64,
    heartbeats: u64,
}

struct Application {
    submission: ApplicationSubmissionContext,
    report: ApplicationReport,
    // The registered AM session owns this attempt. A previous AM must not
    // consume a new attempt's heartbeat or release its containers.
    owner: Option<Arc<()>>,
    workers: Workers,
    failed_attempts: Vec<u64>,
}

impl Application {
    fn finish(&mut self, state: State, diagnostics: &str) {
        self.report.state = state;
        self.report.diagnostics = diagnostics.into();
        self.owner = None;
        self.workers = Workers::default();
    }

    fn complete(
        &mut self,
        id: ContainerId,
        exit_status: ContainerExitStatus,
        diagnostics: &str,
    ) -> Result<()> {
        self.workers
            .allocated
            .remove(&id)
            .ok_or_else(|| state_error(format!("unknown container {id}")))?;
        self.workers.launched.remove(&id);
        self.workers.completed.push(ContainerStatus {
            container_id: id,
            exit_status,
            diagnostics: diagnostics.into(),
        });
        Ok(())
    }
}

struct Scheduler {
    timestamp: u64,
    sequence: u32,
    queues: BTreeMap<String, ResourceSpec>,
    applications: BTreeMap<ApplicationId, Application>,
    submit_error: Option<String>,
    start_error: Option<String>,
}

impl Scheduler {
    fn app(&self, id: ApplicationId) -> Result<&Application> {
        self.applications
            .get(&id)
            .ok_or_else(|| state_error(format!("unknown application {id}")))
    }

    fn app_mut(&mut self, id: ApplicationId) -> Result<&mut Application> {
        self.applications
            .get_mut(&id)
            .ok_or_else(|| state_error(format!("unknown application {id}")))
    }

    fn running(&mut self, id: ApplicationId) -> Result<&mut Application> {
        let app = self.app_mut(id)?;
        if app.report.state != State::Running {
            return Err(state_error(format!("application {id} is not running")));
        }
        Ok(app)
    }

    fn queue(&self, name: &str) -> Result<QueueInfo> {
        let capacity = *self
            .queues
            .get(name)
            .ok_or_else(|| config_error(format!("unknown YARN queue {name}")))?;
        let mut available = capacity;
        for app in self
            .applications
            .values()
            .filter(|a| a.report.queue == name && !a.report.state.is_terminal())
        {
            if !app.submission.unmanaged_am {
                available = available.remaining(app.submission.resource);
            }
            for container in app.workers.allocated.values() {
                available = available.remaining(container.resource);
            }
        }
        Ok(QueueInfo {
            name: name.into(),
            capacity,
            available,
        })
    }
}

/// Cloneable submission client. Each new instance owns an independent scheduler.
#[derive(Clone)]
pub struct MockYarnClient(Arc<Mutex<Scheduler>>);

impl Default for MockYarnClient {
    fn default() -> Self {
        Self::new()
    }
}

impl MockYarnClient {
    /// Create a deterministic RM with a 64 GiB, 64 vcore default queue.
    pub fn new() -> Self {
        Self::with_timestamp(1_700_000_000_000)
    }

    /// Choose the RM epoch to model distinct clusters in one filesystem.
    pub fn with_timestamp(timestamp: u64) -> Self {
        Self(Arc::new(Mutex::new(Scheduler {
            timestamp,
            sequence: 0,
            queues: BTreeMap::from([("default".into(), ResourceSpec::new(65_536, 64))]),
            applications: BTreeMap::new(),
            submit_error: None,
            start_error: None,
        })))
    }

    fn lock(&self) -> Result<MutexGuard<'_, Scheduler>> {
        self.0
            .lock()
            .map_err(|_| RhError::new(ErrorCode::Internal, "mock YARN scheduler poisoned"))
    }

    /// Open a new AM session. Clone its handle to share one registration.
    pub fn amrm_client(&self) -> MockAMRMClient {
        MockAMRMClient::new(self.clone())
    }

    /// Open a NodeManager view of the same allocations and completion queue.
    pub fn node_manager_client(&self) -> MockYarnNodeManagerClient {
        MockYarnNodeManagerClient::new(self.clone())
    }

    /// Add or resize a queue without reducing capacity below current usage.
    pub fn set_queue_capacity(&self, name: &str, capacity: ResourceSpec) -> Result<()> {
        nonempty("queue", name)?;
        capacity.validate()?;
        let mut rm = self.lock()?;
        if let Ok(queue) = rm.queue(name) {
            if !queue.capacity.remaining(queue.available).fits_in(capacity) {
                return Err(state_error("queue capacity below current usage"));
            }
        }
        rm.queues.insert(name.into(), capacity);
        Ok(())
    }

    /// Reject the next submit before recording any application or capacity.
    pub fn fail_next_submission(&self, reason: impl Into<String>) -> Result<()> {
        self.lock()?.submit_error = Some(reason.into());
        Ok(())
    }

    /// Inspect the captured submission, including the AM launch context.
    pub fn submission_context(&self, id: ApplicationId) -> Result<ApplicationSubmissionContext> {
        Ok(self.lock()?.app(id)?.submission.clone())
    }

    /// Simulate an AM crash at an explicit time. The RM counts only failures
    /// inside the configured validity window and returns to Accepted for a retry.
    pub fn fail_application_master(
        &self,
        id: ApplicationId,
        now_ms: u64,
        reason: &str,
    ) -> Result<()> {
        let mut rm = self.lock()?;
        let app = rm.running(id)?;
        if app.failed_attempts.last().is_some_and(|&t| t > now_ms) {
            return Err(config_error("AM failure time moved backwards"));
        }
        let interval = app.submission.attempt_failures_validity_interval_ms;
        if interval > 0 {
            app.failed_attempts
                .retain(|&t| now_ms - t < interval as u64);
        }
        app.failed_attempts.push(now_ms);
        if app.failed_attempts.len() >= app.submission.max_attempts as usize {
            app.finish(State::Failed, reason);
        } else {
            app.finish(State::Accepted, reason);
            app.report.attempt += 1;
            app.report.tracking_url = None;
        }
        Ok(())
    }
}

#[async_trait]
impl YarnClient for MockYarnClient {
    async fn create_application(&self) -> Result<ApplicationId> {
        let mut rm = self.lock()?;
        rm.sequence = rm
            .sequence
            .checked_add(1)
            .ok_or_else(|| state_error("application IDs exhausted"))?;
        Ok(ApplicationId::new(rm.timestamp, rm.sequence))
    }

    async fn submit_application(&self, context: ApplicationSubmissionContext) -> Result<()> {
        context.validate()?;
        let mut rm = self.lock()?;
        if let Some(reason) = rm.submit_error.take() {
            return Err(RhError::new(ErrorCode::Rpc, reason));
        }
        let id = context.application_id;
        if id.cluster_timestamp != rm.timestamp
            || id.id == 0
            || id.id > rm.sequence
            || rm.applications.contains_key(&id)
        {
            return Err(state_error(format!(
                "unallocated or already submitted application ID {id}"
            )));
        }
        let queue = rm.queue(&context.queue)?;
        if !context.unmanaged_am && !context.resource.fits_in(queue.available) {
            return Err(RhError::new(
                ErrorCode::Backpressure,
                format!("insufficient capacity in queue {}", context.queue),
            ));
        }
        let report = ApplicationReport {
            application_id: id,
            name: context.application_name.clone(),
            queue: context.queue.clone(),
            state: State::Accepted,
            attempt: 1,
            tracking_url: None,
            diagnostics: String::new(),
        };
        rm.applications.insert(
            id,
            Application {
                submission: context,
                report,
                owner: None,
                workers: Workers::default(),
                failed_attempts: Vec::new(),
            },
        );
        Ok(())
    }

    async fn get_application_report(&self, id: ApplicationId) -> Result<ApplicationReport> {
        Ok(self.lock()?.app(id)?.report.clone())
    }

    async fn list_applications(&self) -> Result<Vec<ApplicationReport>> {
        Ok(self
            .lock()?
            .applications
            .values()
            .map(|app| app.report.clone())
            .collect())
    }

    async fn kill_application(&self, id: ApplicationId) -> Result<()> {
        let mut rm = self.lock()?;
        let app = rm.app_mut(id)?;
        if !app.report.state.is_terminal() {
            app.finish(State::Killed, "killed by client");
        }
        Ok(())
    }

    async fn get_queue_info(&self, queue: &str) -> Result<QueueInfo> {
        self.lock()?.queue(queue)
    }
}

/// AM/RM and NodeManager view of a [`MockYarnClient`].
#[derive(Clone)]
pub struct MockAMRMClient(MockYarnClient, Arc<()>);

impl MockAMRMClient {
    /// Connect to the scheduler used for submission.
    pub fn new(client: MockYarnClient) -> Self {
        Self(client, Arc::new(()))
    }

    fn registered<'a>(
        &self,
        rm: &'a mut Scheduler,
        id: ApplicationId,
    ) -> Result<&'a mut Application> {
        let app = rm.app_mut(id)?;
        if !app
            .owner
            .as_ref()
            .is_some_and(|owner| Arc::ptr_eq(owner, &self.1))
        {
            return Err(RhError::new(
                ErrorCode::Fencing,
                format!("no current AM registration for {id}"),
            ));
        }
        Ok(app)
    }

    /// Inject a process exit. Capacity is released now and status is delivered
    /// exactly once, on the next heartbeat.
    pub fn complete_container(
        &self,
        id: ContainerId,
        exit: impl Into<ContainerExitStatus>,
        diagnostics: &str,
    ) -> Result<()> {
        self.0
            .lock()?
            .running(id.application_id)?
            .complete(id, exit.into(), diagnostics)
    }

    /// Reject the next NodeManager launch, leaving the allocation for release.
    pub fn fail_next_start(&self, reason: impl Into<String>) -> Result<()> {
        self.0.lock()?.start_error = Some(reason.into());
        Ok(())
    }

    /// Inspect a launched worker's actual NodeManager context.
    pub fn launch_context(&self, id: ContainerId) -> Result<ContainerLaunchContext> {
        self.0
            .lock()?
            .app(id.application_id)?
            .workers
            .launched
            .get(&id)
            .cloned()
            .ok_or_else(|| state_error(format!("container {id} is not launched")))
    }

    /// Count accepted heartbeat calls within the current attempt.
    pub fn heartbeat_count(&self, id: ApplicationId) -> Result<u64> {
        Ok(self.0.lock()?.app(id)?.workers.heartbeats)
    }

    /// Snapshot of demand still waiting for capacity.
    pub fn pending_requests(&self, id: ApplicationId) -> Result<Vec<ContainerRequest>> {
        Ok(self
            .0
            .lock()?
            .app(id)?
            .workers
            .pending
            .values()
            .cloned()
            .collect())
    }
}

#[async_trait]
impl AMRMClient for MockAMRMClient {
    async fn register_application_master(
        &self,
        id: ApplicationId,
        tracking_url: &str,
    ) -> Result<()> {
        let mut rm = self.0.lock()?;
        let app = rm.app_mut(id)?;
        if app.report.state != State::Accepted {
            return Err(state_error(format!(
                "cannot register AM in {:?}",
                app.report.state
            )));
        }
        app.report.state = State::Running;
        app.owner = Some(self.1.clone());
        app.report.tracking_url = Some(tracking_url.into());
        Ok(())
    }

    async fn unregister_application_master(
        &self,
        id: ApplicationId,
        state: State,
        diagnostics: &str,
    ) -> Result<()> {
        if !state.is_terminal() {
            return Err(config_error("AM deregistration requires a terminal state"));
        }
        let mut rm = self.0.lock()?;
        self.registered(&mut rm, id)?.finish(state, diagnostics);
        Ok(())
    }

    async fn request_container(&self, id: ApplicationId, request: ContainerRequest) -> Result<()> {
        request.resource.validate()?;
        if let Some(label) = &request.node_label {
            nonempty("container node label", label)?;
        }
        let mut rm = self.0.lock()?;
        let app = rm.app(id)?;
        let mut limit = rm.queue(&app.report.queue)?.capacity;
        if !app.submission.unmanaged_am {
            limit = limit.remaining(app.submission.resource);
        }
        if !request.resource.fits_in(limit) {
            return Err(config_error(
                "worker exceeds queue capacity after AM reservation",
            ));
        }
        let pending = &mut self.registered(&mut rm, id)?.workers.pending;
        if pending.contains_key(&request.request_id) {
            return Err(state_error("duplicate outstanding request ID"));
        }
        pending.insert(request.request_id, request);
        Ok(())
    }

    async fn cancel_container_request(&self, id: ApplicationId, request_id: u64) -> Result<()> {
        let mut rm = self.0.lock()?;
        self.registered(&mut rm, id)?
            .workers
            .pending
            .remove(&request_id)
            .ok_or_else(|| state_error("unknown pending request"))?;
        Ok(())
    }

    async fn release_container(&self, id: ContainerId) -> Result<()> {
        let mut rm = self.0.lock()?;
        let app = self.registered(&mut rm, id.application_id)?;
        // Completion may have raced the release between two heartbeats.
        if app.workers.completed.iter().any(|s| s.container_id == id) {
            return Ok(());
        }
        app.complete(id, ContainerExitStatus::Released, "released by AM")
    }

    async fn allocate(&self, id: ApplicationId) -> Result<AllocateResponse> {
        let mut rm = self.0.lock()?;
        let mut available = rm.queue(&rm.app(id)?.report.queue)?.available;
        let app = self.registered(&mut rm, id)?;
        let workers = &mut app.workers;
        workers.heartbeats += 1;
        let mut allocated = Vec::new();
        // Allocate in request-ID order. A temporarily unschedulable request
        // stays queued and does not block a smaller request that fits.
        workers.pending.retain(|&request_id, request| {
            if !request.resource.fits_in(available) {
                return true;
            }
            available = available.remaining(request.resource);
            workers.sequence += 1;
            let container = Container {
                id: ContainerId {
                    application_id: id,
                    attempt: app.report.attempt,
                    sequence: workers.sequence,
                },
                request_id,
                node_id: format!("node-{}:8041", workers.sequence),
                resource: request.resource,
                node_label: request.node_label.clone(),
            };
            workers.allocated.insert(container.id, container.clone());
            allocated.push(container);
            false
        });
        Ok(AllocateResponse {
            allocated_containers: allocated,
            completed_containers: std::mem::take(&mut workers.completed),
        })
    }
}

#[async_trait]
impl YarnNodeManagerClient for MockAMRMClient {
    async fn start_container(
        &self,
        container: &Container,
        context: ContainerLaunchContext,
    ) -> Result<()> {
        self.0
            .node_manager_client()
            .start(Some(self), container, context)
    }

    async fn stop_container(&self, container_id: ContainerId, node_id: &str) -> Result<()> {
        self.0
            .node_manager_client()
            .stop(Some(self), container_id, node_id)
    }
}

/// NodeManager handle for drivers using separate RM and NM clients.
#[derive(Clone)]
pub struct MockYarnNodeManagerClient(MockYarnClient);

impl MockYarnNodeManagerClient {
    /// Share the scheduler that granted the containers.
    pub fn new(client: MockYarnClient) -> Self {
        Self(client)
    }

    fn start(
        &self,
        am: Option<&MockAMRMClient>,
        container: &Container,
        context: ContainerLaunchContext,
    ) -> Result<()> {
        context.validate()?;
        let mut rm = self.0.lock()?;
        if let Some(reason) = rm.start_error.take() {
            return Err(RhError::new(ErrorCode::Rpc, reason));
        }
        let id = container.id.application_id;
        let workers = &mut match am {
            Some(am) => am.registered(&mut rm, id)?,
            None => rm.running(id)?,
        }
        .workers;
        if workers.allocated.get(&container.id) != Some(container)
            || workers.launched.contains_key(&container.id)
        {
            return Err(state_error(format!(
                "invalid or already launched allocation {}",
                container.id
            )));
        }
        workers.launched.insert(container.id, context);
        Ok(())
    }

    fn stop(&self, am: Option<&MockAMRMClient>, id: ContainerId, node_id: &str) -> Result<()> {
        let mut rm = self.0.lock()?;
        let app = match am {
            Some(am) => am.registered(&mut rm, id.application_id)?,
            None => rm.running(id.application_id)?,
        };
        if !app.workers.launched.contains_key(&id)
            || app.workers.allocated.get(&id).map(|c| c.node_id.as_str()) != Some(node_id)
        {
            return Err(state_error(format!(
                "container {id} is not running on this node"
            )));
        }
        app.complete(id, ContainerExitStatus::Released, "stopped by NodeManager")
    }
}

#[async_trait]
impl YarnNodeManagerClient for MockYarnNodeManagerClient {
    async fn start_container(
        &self,
        container: &Container,
        context: ContainerLaunchContext,
    ) -> Result<()> {
        self.start(None, container, context)
    }

    async fn stop_container(&self, container_id: ContainerId, node_id: &str) -> Result<()> {
        self.stop(None, container_id, node_id)
    }
}

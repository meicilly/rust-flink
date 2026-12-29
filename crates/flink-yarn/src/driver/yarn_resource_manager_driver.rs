//! Event-driven TaskManager provisioning for a YARN ApplicationMaster.
use super::YarnWorkerEventHandler;
use crate::{
    cluster::TM_BINARY, state_error, AMRMClient, AllocateResponse, ApplicationId,
    ApplicationSubmissionContext, Container, ContainerExitStatus, ContainerId,
    ContainerLaunchContext, ContainerLaunchContextBuilder, ContainerRequest,
    NativeBinaryDistribution, ResourceSpec, YarnApplicationState, YarnConfigOptions,
    YarnNodeManagerClient,
};
use flink_core::ResourceID;
use rh_common_error::{ErrorCode, Result};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

/// A successfully started TaskManager, identified by its YARN container.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct YarnWorkerNode {
    /// Allocation returned by the ResourceManager.
    pub container: Container,
    /// Flink identity with the NodeManager address as diagnostic metadata.
    pub resource_id: ResourceID,
    /// Exact context accepted by the NodeManager.
    pub launch_context: ContainerLaunchContext,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Created,
    Running,
    Stopped,
}

/// Serializes AM operations and matches each request to at most one worker.
///
/// Drive [`heartbeat`](Self::heartbeat) at [`heartbeat_interval`](Self::heartbeat_interval).
/// Successful exits and explicit releases retire demand. Preemption is replaced
/// for free. OOM, process failures and launch failures consume the attempt's
/// worker failure budget. Reaching the limit fails the application immediately.
pub struct YarnResourceManagerDriver {
    id: ApplicationId,
    options: YarnConfigOptions,
    am: ContainerLaunchContext,
    rm: Arc<dyn AMRMClient>,
    nm: Arc<dyn YarnNodeManagerClient>,
    phase: Phase,
    next_request: u64,
    pending: BTreeMap<u64, ContainerRequest>,
    active: BTreeMap<ContainerId, YarnWorkerNode>,
    failures: u32,
    /// Installed by the background loop. Manual heartbeats need no event copies.
    pub(super) events: Option<Arc<dyn YarnWorkerEventHandler>>,
}

impl YarnResourceManagerDriver {
    /// Construct a driver when the two protocols share one client, as in
    /// [`crate::MockAMRMClient`].
    pub fn new<C: AMRMClient + YarnNodeManagerClient + 'static>(
        client: Arc<C>,
        options: YarnConfigOptions,
        submission: &ApplicationSubmissionContext,
    ) -> Result<Self> {
        Self::with_clients(client.clone(), client, options, submission)
    }

    /// Construct a driver with independent RM and NodeManager transports.
    pub fn with_clients(
        rm: Arc<dyn AMRMClient>,
        nm: Arc<dyn YarnNodeManagerClient>,
        options: YarnConfigOptions,
        submission: &ApplicationSubmissionContext,
    ) -> Result<Self> {
        options.validate()?;
        submission.validate()?;
        Ok(Self {
            id: submission.application_id,
            options,
            am: submission.am_container.clone(),
            rm,
            nm,
            phase: Phase::Created,
            next_request: 0,
            pending: BTreeMap::new(),
            active: BTreeMap::new(),
            failures: 0,
            events: None,
        })
    }

    /// Register this AM once. Worker operations are rejected before registration.
    pub async fn initialize(&mut self, tracking_url: &str) -> Result<()> {
        if self.phase != Phase::Created {
            return Err(state_error("AM already initialized or stopped"));
        }
        self.rm
            .register_application_master(self.id, tracking_url)
            .await?;
        self.phase = Phase::Running;
        Ok(())
    }

    fn ensure_running(&self) -> Result<()> {
        if self.phase != Phase::Running {
            return Err(state_error("YARN driver is not running"));
        }
        Ok(())
    }

    /// Whether the AM can issue new requests.
    pub fn is_running(&self) -> bool {
        self.phase == Phase::Running
    }

    /// The shorter request interval is used only while waiting for allocations.
    pub fn heartbeat_interval(&self) -> Duration {
        if self.pending.is_empty() {
            self.options.heartbeat_interval
        } else {
            self.options.container_request_heartbeat_interval
        }
    }

    /// Outstanding demand keyed by the correlation ID returned by `request_resource`.
    pub fn pending_requests(&self) -> &BTreeMap<u64, ContainerRequest> {
        &self.pending
    }

    /// Successfully launched workers, excluding intentionally released ones.
    pub fn active_containers(&self) -> &BTreeMap<ContainerId, YarnWorkerNode> {
        &self.active
    }

    /// Counted worker failures in the current AM attempt.
    pub fn failed_containers(&self) -> u32 {
        self.failures
    }

    /// Request a single TaskManager. The next heartbeat may grant the request.
    pub async fn request_resource(&mut self, resource: ResourceSpec) -> Result<u64> {
        self.ensure_running()?;
        resource.validate()?;
        let request_id = self
            .next_request
            .checked_add(1)
            .ok_or_else(|| state_error("request IDs exhausted"))?;
        let request = ContainerRequest {
            request_id,
            resource,
            node_label: self
                .options
                .task_manager_node_label
                .clone()
                .or_else(|| self.options.node_label.clone()),
        };
        self.rm.request_container(self.id, request.clone()).await?;
        self.next_request = request_id;
        self.pending.insert(request_id, request);
        Ok(request_id)
    }

    /// Cancel one unfulfilled request without affecting active containers.
    pub async fn cancel_request(&mut self, request_id: u64) -> Result<()> {
        self.ensure_running()?;
        if !self.pending.contains_key(&request_id) {
            return Err(state_error("unknown pending request"));
        }
        self.rm
            .cancel_container_request(self.id, request_id)
            .await?;
        self.pending.remove(&request_id);
        Ok(())
    }

    /// Release an active container. A late completion cannot trigger replacement.
    pub async fn release_resource(&mut self, id: ContainerId) -> Result<()> {
        self.ensure_running()?;
        if !self.active.contains_key(&id) {
            return Err(state_error(format!("unknown active container {id}")));
        }
        self.rm.release_container(id).await?;
        self.active.remove(&id);
        if let Some(events) = &self.events {
            events.on_worker_terminated(id, ContainerExitStatus::Released);
        }
        Ok(())
    }

    /// Process one RM delta and launch every matched allocation. An RM transport
    /// error leaves demand intact. Errors after consuming a delta fail the AM
    /// to avoid silently orphaning containers from the same batch.
    pub async fn heartbeat(&mut self) -> Result<AllocateResponse> {
        self.ensure_running()?;
        let response = self.rm.allocate(self.id).await.inspect_err(|error| {
            // A killed or superseded AM no longer owns any demand. Never
            // deregister here, since another attempt may already be running.
            if error.code() == ErrorCode::Fencing {
                self.stop();
            }
        })?;
        if let Err(error) = self.process(&response).await {
            let failed = self
                .rm
                .unregister_application_master(
                    self.id,
                    YarnApplicationState::Failed,
                    &error.message,
                )
                .await;
            self.stop();
            if let Err(deregister) = failed {
                return Err(state_error(format!(
                    "{error}, failed to unregister AM: {deregister}"
                )));
            }
            return Err(error);
        }
        Ok(response)
    }

    async fn process(&mut self, response: &AllocateResponse) -> Result<()> {
        for status in &response.completed_containers {
            // A duplicate completion or an acknowledgement for a released
            // container no longer owns a slot in the active set.
            let Some(worker) = self.active.remove(&status.container_id) else {
                continue;
            };
            // Emit before charging the failure budget, including the final exit
            // for which heartbeat() returns an error instead of the RM delta.
            if let Some(events) = &self.events {
                events.on_worker_terminated(status.container_id, status.exit_status);
            }
            match status.exit_status {
                ContainerExitStatus::Success | ContainerExitStatus::Released => continue,
                ContainerExitStatus::Preempted => {}
                exit => self.count_failure(&format!(
                    "{} {exit:?}: {}",
                    status.container_id, status.diagnostics
                ))?,
            }
            self.request_resource(worker.container.resource).await?;
        }
        for container in &response.allocated_containers {
            if container.id.application_id != self.id {
                return Err(state_error("allocation belongs to another application"));
            }
            if self.active.contains_key(&container.id) {
                continue;
            }
            let Some(request) = self.pending.remove(&container.request_id) else {
                self.rm.release_container(container.id).await?;
                continue;
            };
            if !request.resource.fits_in(container.resource)
                || request.node_label != container.node_label
            {
                self.rm.release_container(container.id).await?;
                self.request_resource(request.resource).await?;
                continue;
            }
            let context = self.task_manager_context(container)?;
            match self.nm.start_container(container, context.clone()).await {
                Ok(()) => {
                    let resource_id = ResourceID {
                        resource_id: container.id.to_string(),
                        metadata: container.node_id.clone(),
                    };
                    let worker = YarnWorkerNode {
                        container: container.clone(),
                        resource_id,
                        launch_context: context,
                    };
                    if let Some(events) = &self.events {
                        events.on_worker_started(worker.clone());
                    }
                    self.active.insert(container.id, worker);
                }
                Err(error) => {
                    self.rm.release_container(container.id).await?;
                    self.count_failure(&format!("{} launch failed: {error}", container.id))?;
                    self.request_resource(request.resource).await?;
                }
            }
        }
        Ok(())
    }

    fn count_failure(&mut self, reason: &str) -> Result<()> {
        self.failures += 1;
        if self.failures >= self.options.max_failed_containers {
            return Err(state_error(format!(
                "worker failure limit reached ({}): {reason}",
                self.failures
            )));
        }
        tracing::warn!(failures = self.failures, %reason, "replacing failed YARN worker");
        Ok(())
    }

    fn task_manager_context(&self, container: &Container) -> Result<ContainerLaunchContext> {
        let opts = &self.options;
        let native = NativeBinaryDistribution::is_native(&self.am);
        let mut builder = if native {
            NativeBinaryDistribution::task_manager_command()
                .env(
                    "FLINK_TASKMANAGER_MEMORY_PROCESS_SIZE",
                    format!("{}m", container.resource.memory_mb),
                )
                .env(
                    "FLINK_TASKMANAGER_NUMBER_OF_TASK_SLOTS",
                    opts.slots_per_task_manager.to_string(),
                )
                .env("FLINK_TASKMANAGER_RESOURCE_ID", container.id.to_string())
        } else if opts.task_manager_binary.is_some() {
            ContainerLaunchContextBuilder::new(format!("./{TM_BINARY}"))
        } else {
            ContainerLaunchContextBuilder::java("org.apache.flink.yarn.YarnTaskExecutorRunner")
                .command_template(&opts.container_start_command_template)
                .jvm_args(&opts.task_manager_jvm_args)
        };
        for key in [
            "_FLINK_CLASSPATH",
            "CLASSPATH",
            "FLINK_LIB_DIR",
            "FLINK_OPT_DIR",
            "FLINK_CONF_DIR",
            "_FLINK_YARN_FILES",
            "HADOOP_USER_NAME",
            "JAVA_HOME",
            "_LOCAL_KEYTAB_PATH",
            "_KEYTAB_PRINCIPAL",
            "_REMOTE_KEYTAB_PATH",
        ] {
            if let Some(value) = self.am.environment.get(key) {
                builder = builder.env(key, value);
            }
        }
        let host = container
            .node_id
            .rsplit_once(':')
            .map_or(container.node_id.as_str(), |(host, _)| host);
        if !native {
            builder = builder.args(["--configDir", "."]).args([
                format!(
                    "-Dtaskmanager.memory.process.size={}m",
                    container.resource.memory_mb
                ),
                format!(
                    "-Dtaskmanager.numberOfTaskSlots={}",
                    opts.slots_per_task_manager
                ),
                format!("-Dtaskmanager.resource-id={}", container.id),
            ]);
        }
        builder
            .local_resources(&self.am.local_resources)
            .tokens(self.am.tokens.clone())
            .acls(opts.view_acls.as_deref(), opts.modify_acls.as_deref())
            .env("_APP_ID", self.id.to_string())
            .env("_FLINK_NODE_ID", host)
            .env("CONTAINER_ID", container.id.to_string())
            .redirect_logs("taskmanager")
            .build()
    }

    fn stop(&mut self) {
        self.active.clear();
        self.pending.clear();
        self.phase = Phase::Stopped;
    }

    /// End the application and relinquish all outstanding demand and workers.
    pub async fn deregister_application(
        &mut self,
        state: YarnApplicationState,
        diagnostics: &str,
    ) -> Result<()> {
        self.ensure_running()?;
        self.rm
            .unregister_application_master(self.id, state, diagnostics)
            .await?;
        self.stop();
        Ok(())
    }

    /// Unregister the AM with its terminal state and relinquish all workers.
    pub async fn shutdown(
        &mut self,
        final_state: YarnApplicationState,
        diagnostics: &str,
    ) -> Result<()> {
        self.deregister_application(final_state, diagnostics).await
    }

    /// Finish a healthy application.
    pub async fn terminate(&mut self) -> Result<()> {
        self.deregister_application(YarnApplicationState::Finished, "")
            .await
    }
}

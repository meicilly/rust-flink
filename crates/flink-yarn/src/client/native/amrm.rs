use super::{super::rpc, wire, NativeYarnNodeManagerClient, YarnIpcConfig};
use crate::{
    config_error,
    ipc::{
        apache::{
            AllocateRequestProto, AllocateResponseProto, RegisterApplicationMasterResponseProto,
        },
        AMCommandProto, FinalApplicationStatusProto, FinishApplicationMasterRequestProto,
        FinishApplicationMasterResponseProto, HrpcAuthConfig, HrpcClient,
        RegisterApplicationMasterRequestProto, ResourceRequestProto,
    },
    nonempty, state_error, AMRMClient, AllocateResponse, ApplicationId, ContainerId,
    ContainerRequest, YarnApplicationState,
};
use async_trait::async_trait;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use tokio::sync::Mutex;

const PROTOCOL: &str = "org.apache.hadoop.yarn.api.ApplicationMasterProtocolPB";

/// Native ApplicationMasterProtocol client for a single application attempt.
/// Clones share the registration, pending resource requests and response ID.
#[derive(Clone)]
pub struct NativeYarnAmrmClient {
    rpc: HrpcClient,
    am_host: String,
    am_rpc_port: i32,
    session: Arc<Mutex<Option<Session>>>,
    nodes: NativeYarnNodeManagerClient,
}

struct Session {
    app: ApplicationId,
    registration: RegisterApplicationMasterRequestProto,
    response_id: i32,
    // The supported Hadoop records echo priority on each grant. Assign a
    // distinct priority per outstanding ask, preserving the driver's u64 IDs.
    next_priority: i32,
    requests: BTreeMap<i32, ContainerRequest>,
    changes: BTreeMap<i32, ResourceRequestProto>,
    releases: BTreeSet<ContainerId>,
}

fn registered(session: &mut Option<Session>, id: ApplicationId) -> Result<&mut Session> {
    session
        .as_mut()
        .filter(|s| s.app == id)
        .ok_or_else(|| state_error("ApplicationMaster is not registered for this application"))
}

impl NativeYarnAmrmClient {
    /// Establish a SIMPLE connection to the RM scheduler RPC address.
    pub async fn connect(config: YarnIpcConfig) -> Result<Self> {
        Self::connect_with_auth(config, HrpcAuthConfig::default(), HrpcAuthConfig::default()).await
    }

    /// Connect with independent scheduler and NodeManager authentication.
    /// A SIMPLE node policy uses each scheduler-issued NMToken when available.
    /// Explicit NM credentials take precedence over tokens from the scheduler.
    pub async fn connect_with_auth(
        config: YarnIpcConfig,
        scheduler_auth: HrpcAuthConfig,
        node_auth: HrpcAuthConfig,
    ) -> Result<Self> {
        nonempty("YARN AM host", &config.am_host)?;
        if !(-1..=65535).contains(&config.am_rpc_port) {
            return Err(config_error("invalid YARN AM RPC port"));
        }
        let rpc = HrpcClient::connect_with_config(
            &config.scheduler_address,
            PROTOCOL,
            config.rpc.clone().with_auth(scheduler_auth),
        )
        .await?;
        Ok(Self {
            rpc,
            am_host: config.am_host,
            am_rpc_port: config.am_rpc_port,
            session: Arc::default(),
            nodes: NativeYarnNodeManagerClient::with_config(config.rpc.with_auth(node_auth)),
        })
    }

    /// Return the peer that can launch this attempt's grants on their assigned nodes.
    pub fn node_manager_client(&self) -> NativeYarnNodeManagerClient {
        self.nodes.clone()
    }

    async fn register(&self, request: &RegisterApplicationMasterRequestProto) -> Result<()> {
        let response: RegisterApplicationMasterResponseProto =
            self.rpc.call("registerApplicationMaster", request).await?;
        self.nodes
            .update_nm_tokens(response.nm_tokens_from_previous_attempts)
            .await
    }

    /// Report a terminal outcome. The caller may repeat this if the RM has
    /// not yet acknowledged unregistration.
    pub async fn finish_application_master(
        &self,
        id: ApplicationId,
        state: YarnApplicationState,
        diagnostics: &str,
    ) -> Result<FinishApplicationMasterResponseProto> {
        let status = match state {
            YarnApplicationState::Finished => FinalApplicationStatusProto::AppSucceeded,
            YarnApplicationState::Failed => FinalApplicationStatusProto::AppFailed,
            YarnApplicationState::Killed => FinalApplicationStatusProto::AppKilled,
            _ => return Err(config_error("AM deregistration requires a terminal state")),
        };
        let mut session = self.session.lock().await;
        let current = registered(&mut session, id)?;
        let request = FinishApplicationMasterRequestProto {
            diagnostics: Some(diagnostics.into()),
            tracking_url: current.registration.tracking_url.clone(),
            final_application_status: Some(status),
        };
        let response: FinishApplicationMasterResponseProto =
            self.rpc.call("finishApplicationMaster", &request).await?;
        if response.is_unregistered == Some(true) {
            *session = None;
            self.nodes.shutdown().await;
        }
        Ok(response)
    }

    /// Close the RPC sockets without reporting a terminal application state.
    pub async fn shutdown(&self) {
        self.rpc.shutdown().await;
        *self.session.lock().await = None;
        self.nodes.shutdown().await;
    }
}

#[async_trait]
impl AMRMClient for NativeYarnAmrmClient {
    async fn register_application_master(
        &self,
        id: ApplicationId,
        tracking_url: &str,
    ) -> Result<()> {
        let mut session = self.session.lock().await;
        if session.is_some() {
            return Err(state_error("ApplicationMaster already registered"));
        }
        let registration = RegisterApplicationMasterRequestProto {
            host: Some(self.am_host.clone()),
            rpc_port: Some(self.am_rpc_port),
            tracking_url: Some(tracking_url.into()),
        };
        self.register(&registration).await?;
        *session = Some(Session {
            app: id,
            registration,
            response_id: 0,
            next_priority: 0,
            requests: BTreeMap::new(),
            changes: BTreeMap::new(),
            releases: BTreeSet::new(),
        });
        Ok(())
    }

    async fn unregister_application_master(
        &self,
        id: ApplicationId,
        state: YarnApplicationState,
        diagnostics: &str,
    ) -> Result<()> {
        let response = self
            .finish_application_master(id, state, diagnostics)
            .await?;
        if response.is_unregistered != Some(true) {
            return Err(rpc("RM has not yet confirmed AM unregistration"));
        }
        Ok(())
    }

    async fn request_container(&self, id: ApplicationId, request: ContainerRequest) -> Result<()> {
        request.resource.validate()?;
        if let Some(label) = &request.node_label {
            nonempty("container node label", label)?;
        }
        let mut session = self.session.lock().await;
        let state = registered(&mut session, id)?;
        if state
            .requests
            .values()
            .any(|r| r.request_id == request.request_id)
        {
            return Err(state_error("duplicate YARN container request ID"));
        }
        let priority = state
            .next_priority
            .checked_add(1)
            .ok_or_else(|| state_error("YARN request priorities exhausted"))?;
        state.next_priority = priority;
        state
            .changes
            .insert(priority, wire::ask(priority, &request, 1));
        state.requests.insert(priority, request);
        Ok(())
    }

    async fn cancel_container_request(&self, id: ApplicationId, request_id: u64) -> Result<()> {
        let mut session = self.session.lock().await;
        let state = registered(&mut session, id)?;
        let (&priority, request) = state
            .requests
            .iter()
            .find(|(_, r)| r.request_id == request_id)
            .ok_or_else(|| state_error("unknown YARN container request ID"))?;
        state
            .changes
            .insert(priority, wire::ask(priority, request, 0));
        state.requests.remove(&priority);
        Ok(())
    }

    async fn release_container(&self, id: ContainerId) -> Result<()> {
        let mut session = self.session.lock().await;
        let state = registered(&mut session, id.application_id)?;
        state.releases.insert(id);
        self.nodes.update_tokens(vec![], [id]).await;
        Ok(())
    }

    async fn allocate(&self, id: ApplicationId) -> Result<AllocateResponse> {
        // Serialize heartbeats. Commit the new response ID, asks and releases
        // only after the complete delta has been decoded and validated.
        let mut session = self.session.lock().await;
        let state = registered(&mut session, id)?;
        let request = AllocateRequestProto {
            ask: state.changes.values().cloned().collect(),
            release: state
                .releases
                .iter()
                .copied()
                .map(TryInto::try_into)
                .collect::<Result<_>>()?,
            response_id: Some(state.response_id),
            progress: Some(0.0),
        };
        let response: AllocateResponseProto = self.rpc.call("allocate", &request).await?;
        match response.a_m_command {
            Some(AMCommandProto::Shutdown) => {
                return Err(RhError::new(ErrorCode::Fencing, "RM requested AM shutdown"));
            }
            Some(AMCommandProto::Resync) => {
                self.register(&state.registration).await?;
                state.response_id = 0;
                state.changes = state
                    .requests
                    .iter()
                    .map(|(&p, r)| (p, wire::ask(p, r, 1)))
                    .collect();
                return Ok(AllocateResponse::default());
            }
            None => {}
        }
        let response_id = response
            .response_id
            .filter(|id| *id >= 0)
            .ok_or_else(|| rpc("invalid RM allocation response ID"))?;
        let completed_containers = response
            .completed_container_statuses
            .into_iter()
            .map(|status| wire::completion(status, id))
            .collect::<Result<Vec<_>>>()?;
        let mut allocated_containers = Vec::new();
        let mut tokens = Vec::new();
        let mut granted = BTreeSet::new();
        let mut unused = BTreeSet::new();
        for grant in response.allocated_containers {
            let container_id = wire::container_id(grant.id.as_ref(), id)?;
            let priority = grant
                .priority
                .as_ref()
                .and_then(|p| p.priority)
                .ok_or_else(|| rpc("missing RM allocation priority"))?;
            // A grant can race with cancellation. Return unmatched containers
            // in the next heartbeat without handing them to the driver.
            let Some(request) = state
                .requests
                .get(&priority)
                .filter(|_| granted.insert(priority))
            else {
                unused.insert(container_id);
                continue;
            };
            let container = wire::grant(container_id, request, &grant)?;
            if let Some(token) = grant.container_token {
                tokens.push((container_id, container.node_id.clone(), token));
            }
            allocated_containers.push(container);
        }
        self.nodes.update_nm_tokens(response.nm_tokens).await?;
        self.nodes
            .update_tokens(tokens, completed_containers.iter().map(|s| s.container_id))
            .await;
        for priority in granted {
            state.requests.remove(&priority);
        }
        state.changes.clear();
        state.releases = unused;
        state.response_id = response_id;
        Ok(AllocateResponse {
            allocated_containers,
            completed_containers,
        })
    }
}

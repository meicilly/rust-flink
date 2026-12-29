//! YARN ResourceManager REST v1 and ApplicationMaster HTTP client factory.
//!
//! RM administrative operations use Hadoop's REST API. The default AM/RM
//! gateway for Hadoop's ApplicationMasterProtocol accepts JSON POSTs to
//! `/ws/v1/cluster/apps/{applicationId}/amrm/{operation}` for `register`,
//! `request`, `allocate`, `cancel`, `release` and `unregister`. IDs use YARN's
//! textual forms. The gateway must deduplicate replayed operations on retries.
use super::{
    http::{decode, Transport},
    rpc, wire, AMRMClient, AllocateResponse, ApplicationReport, ContainerRequest,
    HttpYarnNodeManagerClient, NativeYarnAmrmClient, QueueInfo, YarnApplicationState, YarnClient,
    YarnNodeManagerClient, YarnTlsConfig, YarnTransportMode,
};
use crate::{
    config_error, nonempty, ApplicationId, ApplicationSubmissionContext, ContainerId,
    DelegationTokenProvider, HrpcAuthConfig, YarnIpcConfig,
};
use async_trait::async_trait;
use rh_common_error::Result;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

const APPS: &str = "/ws/v1/cluster/apps";

/// HTTP(S) connection, failover and retry policy. HTTPS uses system trust
/// anchors unless the client or factory is configured with custom TLS settings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct YarnClientTransportConfig {
    /// Ordered RM base URLs, with optional proxy path prefixes. Include every
    /// trusted HA origin when using credentials across redirects.
    pub rm_endpoints: Vec<String>,
    /// Timeout for DNS, TCP and TLS negotiation, in milliseconds.
    pub connect_timeout_ms: u64,
    /// Deadline for writing a request and reading its entire response, in milliseconds.
    pub read_timeout_ms: u64,
    /// Maximum 307/302 hops across one operation, preserving the verb and body.
    pub max_redirects: usize,
    /// Additional passes after all endpoints have failed transiently.
    pub max_retries: usize,
    /// Delay between retry passes in milliseconds.
    pub retry_backoff_ms: u64,
}

impl Default for YarnClientTransportConfig {
    fn default() -> Self {
        Self {
            rm_endpoints: vec!["http://localhost:8088".into()],
            connect_timeout_ms: 10_000,
            read_timeout_ms: 30_000,
            max_redirects: 5,
            max_retries: 2,
            retry_backoff_ms: 200,
        }
    }
}

/// Creates submission and AM/RM clients sharing the last successful RM and provider.
#[derive(Clone)]
pub struct DefaultYarnResourceManagerClientFactory(Transport);

impl DefaultYarnResourceManagerClientFactory {
    /// Validate the RM addresses and timeouts without opening a connection.
    pub fn new(config: YarnClientTransportConfig) -> Result<Self> {
        Ok(Self(Transport::new(config)?))
    }

    /// Configure verified HTTPS with custom trust anchors or mutual TLS.
    pub fn with_tls(self, tls: YarnTlsConfig) -> Result<Self> {
        Ok(Self(self.0.with_tls(tls)?))
    }

    /// Use this source of credentials for both kinds of RM client.
    pub fn with_token_provider(self, provider: Arc<dyn DelegationTokenProvider>) -> Self {
        Self(self.0.with_provider(provider))
    }

    /// Create a client for application submission and monitoring.
    pub fn create_yarn_client(&self) -> HttpYarnClient {
        HttpYarnClient(self.0.clone())
    }

    /// Create the ApplicationMaster client used by Flink's resource manager driver.
    pub fn create_resource_manager_client(&self) -> HttpAMRMClient {
        HttpAMRMClient(self.0.clone())
    }

    /// Create an AM/RM client, equivalent to [`Self::create_resource_manager_client`].
    pub fn create_amrm_client(&self) -> HttpAMRMClient {
        self.create_resource_manager_client()
    }

    /// Create a native driver pair with endpoint-specific SASL credentials.
    /// HTTP provider settings and launch tokens are independent of IPC login.
    pub async fn create_native_driver_clients(
        &self,
        config: YarnIpcConfig,
        scheduler_auth: HrpcAuthConfig,
        node_auth: HrpcAuthConfig,
    ) -> Result<(Arc<dyn AMRMClient>, Arc<dyn YarnNodeManagerClient>)> {
        let am = NativeYarnAmrmClient::connect_with_auth(config, scheduler_auth, node_auth).await?;
        let nodes = am.node_manager_client();
        Ok((Arc::new(am), Arc::new(nodes)))
    }

    /// Build the matching pair for [`crate::YarnResourceManagerDriver::with_clients`].
    /// HTTP clients inherit TLS and the token provider. Native clients use
    /// SIMPLE and share the RM-issued container tokens for NodeManager launches.
    pub async fn create_driver_clients(
        &self,
        mode: YarnTransportMode,
    ) -> Result<(Arc<dyn AMRMClient>, Arc<dyn YarnNodeManagerClient>)> {
        match mode {
            YarnTransportMode::HttpJson => Ok((
                Arc::new(self.create_amrm_client()),
                Arc::new(HttpYarnNodeManagerClient(self.0.node_transport())),
            )),
            YarnTransportMode::HadoopIpc(config) => {
                self.create_native_driver_clients(
                    config,
                    HrpcAuthConfig::default(),
                    HrpcAuthConfig::default(),
                )
                .await
            }
        }
    }
}

/// Asynchronous YARN REST v1 submission, scheduler and application client.
#[derive(Clone)]
pub struct HttpYarnClient(Transport);

/// Identity and lifecycle information returned by the ResourceManager REST API.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct YarnClusterInfo {
    /// Cluster identifier used in application IDs.
    pub id: u64,
    /// ResourceManager start time in milliseconds since the Unix epoch.
    pub started_on: u64,
    /// Service state, for example `STARTED`.
    pub state: String,
    /// High availability state, for example `ACTIVE` or `STANDBY`.
    pub ha_state: String,
    /// YARN ResourceManager release.
    pub resource_manager_version: String,
    /// Hadoop Common release.
    pub hadoop_version: String,
}

impl HttpYarnClient {
    /// Configure an independent REST client.
    pub fn new(config: YarnClientTransportConfig) -> Result<Self> {
        Ok(Self(Transport::new(config)?))
    }

    /// Fetch the RM's cluster information, including its version and HA state.
    pub async fn get_cluster_info(&self) -> Result<YarnClusterInfo> {
        #[derive(Deserialize)]
        struct Response {
            #[serde(rename = "clusterInfo")]
            info: YarnClusterInfo,
        }
        let bytes = self.0.request("GET", "/ws/v1/cluster/info", None).await?;
        Ok(decode::<Response>(&bytes)?.info)
    }

    /// Configure verified HTTPS with custom trust anchors or mutual TLS.
    pub fn with_tls(self, tls: YarnTlsConfig) -> Result<Self> {
        Ok(Self(self.0.with_tls(tls)?))
    }

    /// Consult the provider for each request, replay and redirect.
    pub fn with_token_provider(self, provider: Arc<dyn DelegationTokenProvider>) -> Self {
        Self(self.0.with_provider(provider))
    }
}

#[async_trait]
impl YarnClient for HttpYarnClient {
    async fn create_application(&self) -> Result<ApplicationId> {
        let bytes = self
            .0
            .request("POST", &format!("{APPS}/new-application"), None)
            .await?;
        let response: Value = decode(&bytes)?;
        wire::app_id(&response["application-id"])
    }

    async fn submit_application(&self, context: ApplicationSubmissionContext) -> Result<()> {
        context.validate()?;
        self.0
            .request("POST", APPS, Some(wire::submission(&context)))
            .await?;
        Ok(())
    }

    async fn get_application_report(&self, id: ApplicationId) -> Result<ApplicationReport> {
        let bytes = self.0.request("GET", &format!("{APPS}/{id}"), None).await?;
        let response: Value = decode(&bytes)?;
        let report = wire::report(&response["app"])?;
        if report.application_id != id {
            return Err(rpc("RM returned an unexpected application ID"));
        }
        Ok(report)
    }

    async fn list_applications(&self) -> Result<Vec<ApplicationReport>> {
        let bytes = self.0.request("GET", APPS, None).await?;
        let response: Value = decode(&bytes)?;
        let apps = response
            .get("apps")
            .ok_or_else(|| rpc("missing YARN apps"))?;
        if apps.is_null() || apps.as_object().is_some_and(|obj| obj.is_empty()) {
            return Ok(Vec::new());
        }
        let entries = apps
            .get("app")
            .ok_or_else(|| rpc("missing YARN app list"))?;
        match entries {
            Value::Null => Ok(Vec::new()),
            Value::Array(apps) => apps.iter().map(wire::report).collect(),
            app => Ok(vec![wire::report(app)?]),
        }
    }

    async fn kill_application(&self, id: ApplicationId) -> Result<()> {
        self.0
            .request(
                "PUT",
                &format!("{APPS}/{id}/state"),
                Some(json!({"state":"KILLED"})),
            )
            .await?;
        Ok(())
    }

    async fn get_queue_info(&self, queue: &str) -> Result<QueueInfo> {
        nonempty("queue", queue)?;
        let bytes = self
            .0
            .request("GET", "/ws/v1/cluster/scheduler", None)
            .await?;
        let response: Value = decode(&bytes)?;
        wire::queue_info(&response, queue, &self.0).await
    }
}

/// JSON gateway client for AM registration, worker demand and allocation deltas.
/// The gateway returns `allocatedContainers` with `containerId`, `requestId`,
/// `nodeId`, `resource` and optional `nodeLabel`, plus `completedContainers`
/// with `containerId`, numeric `exitStatus` and optional `diagnostics`.
#[derive(Clone)]
pub struct HttpAMRMClient(Transport);

impl HttpAMRMClient {
    /// Connect to the AM/RM gateway at the configured RM endpoints.
    pub fn new(config: YarnClientTransportConfig) -> Result<Self> {
        Ok(Self(Transport::new(config)?))
    }

    /// Configure verified HTTPS with custom trust anchors or mutual TLS.
    pub fn with_tls(self, tls: YarnTlsConfig) -> Result<Self> {
        Ok(Self(self.0.with_tls(tls)?))
    }

    /// Share a static or renewing provider with the submission and NM clients.
    pub fn with_token_provider(self, provider: Arc<dyn DelegationTokenProvider>) -> Self {
        Self(self.0.with_provider(provider))
    }

    async fn post(&self, id: ApplicationId, operation: &str, mut body: Value) -> Result<Vec<u8>> {
        body["applicationId"] = json!(id.to_string());
        self.0
            .request("POST", &format!("{APPS}/{id}/amrm/{operation}"), Some(body))
            .await
    }
}

#[async_trait]
impl AMRMClient for HttpAMRMClient {
    async fn register_application_master(
        &self,
        id: ApplicationId,
        tracking_url: &str,
    ) -> Result<()> {
        self.post(id, "register", json!({"trackingUrl": tracking_url}))
            .await?;
        Ok(())
    }

    async fn unregister_application_master(
        &self,
        id: ApplicationId,
        state: YarnApplicationState,
        diagnostics: &str,
    ) -> Result<()> {
        let state = match state {
            YarnApplicationState::Finished => "FINISHED",
            YarnApplicationState::Failed => "FAILED",
            YarnApplicationState::Killed => "KILLED",
            _ => return Err(config_error("AM deregistration requires a terminal state")),
        };
        self.post(
            id,
            "unregister",
            json!({"state":state, "diagnostics":diagnostics}),
        )
        .await?;
        Ok(())
    }

    async fn request_container(&self, id: ApplicationId, request: ContainerRequest) -> Result<()> {
        request.resource.validate()?;
        if let Some(label) = &request.node_label {
            nonempty("container node label", label)?;
        }
        self.post(
            id,
            "request",
            json!({
                "requestId":request.request_id,
                "resource":wire::resource(request.resource),
                "nodeLabel":request.node_label,
            }),
        )
        .await?;
        Ok(())
    }

    async fn cancel_container_request(&self, id: ApplicationId, request_id: u64) -> Result<()> {
        self.post(id, "cancel", json!({"requestId":request_id}))
            .await?;
        Ok(())
    }

    async fn release_container(&self, id: ContainerId) -> Result<()> {
        self.post(
            id.application_id,
            "release",
            json!({"containerId":wire::container_id(id)}),
        )
        .await?;
        Ok(())
    }

    async fn allocate(&self, id: ApplicationId) -> Result<AllocateResponse> {
        let bytes = self.post(id, "allocate", json!({})).await?;
        wire::allocation(&bytes, id)
    }
}

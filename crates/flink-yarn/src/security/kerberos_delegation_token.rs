//! SPNEGO pass-through and RM REST delegation token acquisition and renewal.
//! Kerberos login and service-ticket generation belong to the caller's GSSAPI
//! integration. Keytab contents and local paths are never sent to YARN.
use crate::{
    client::{
        http::{decode, Transport},
        rpc,
    },
    config_error, nonempty, state_error, YarnClientTransportConfig, YarnTlsConfig,
};
use async_trait::async_trait;
use flink_filesystems::WebHdfsConfig;
use rh_common_error::Result;
use serde::Deserialize;
use serde_json::json;
use std::{
    fmt,
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{Mutex, Notify},
    task::JoinHandle,
    time::sleep,
};

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Authentication material for YARN HTTP clients and WebHDFS snapshots.
/// The default sends anonymous requests. Debug formatting omits credentials.
#[derive(Clone, PartialEq, Eq)]
pub struct YarnSecurityConfig {
    /// Kerberos principal, also used as the renewer when obtaining an RM token.
    pub principal: Option<String>,
    /// Local keytab path for an external Kerberos login provider.
    pub keytab_path: Option<String>,
    /// Precomputed SPNEGO service ticket, optionally prefixed with `Negotiate `.
    pub spnego_token: Option<String>,
    /// Hadoop URL-encoded token, before HTTP query-component escaping.
    pub delegation_token: Option<String>,
    /// Maximum time between renewals in milliseconds. Shorter leases renew earlier.
    pub renew_interval_ms: u64,
    /// Absolute token expiration in Unix milliseconds, if known.
    pub token_expiry_ms: Option<u64>,
}

impl Default for YarnSecurityConfig {
    fn default() -> Self {
        Self {
            principal: None,
            keytab_path: None,
            spnego_token: None,
            delegation_token: None,
            renew_interval_ms: 3_600_000,
            token_expiry_ms: None,
        }
    }
}

impl fmt::Debug for YarnSecurityConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("YarnSecurityConfig")
            .field("renew_interval_ms", &self.renew_interval_ms)
            .field("token_expiry_ms", &self.token_expiry_ms)
            .finish_non_exhaustive()
    }
}

impl YarnSecurityConfig {
    /// Check the token's absolute deadline. An unknown deadline is not expired.
    pub fn is_expired_at(&self, unix_ms: u64) -> bool {
        self.token_expiry_ms.is_some_and(|expiry| unix_ms >= expiry)
    }

    /// Check the deadline against the system clock.
    pub fn is_expired(&self) -> bool {
        self.is_expired_at(now_ms())
    }

    fn validate(&self) -> Result<()> {
        if let Some(principal) = &self.principal {
            nonempty("Kerberos principal", principal)?;
        }
        if let Some(keytab) = &self.keytab_path {
            nonempty("Kerberos keytab path", keytab)?;
            if self.principal.is_none() {
                return Err(config_error("a Kerberos keytab requires a principal"));
            }
        }
        if self.spnego_token.is_none()
            && self.delegation_token.is_none()
            && self.principal.is_some()
        {
            return Err(config_error(
                "Kerberos login requires a supplied SPNEGO or delegation token",
            ));
        }
        let spnego = self
            .spnego_token
            .as_deref()
            .map(|s| s.strip_prefix("Negotiate ").unwrap_or(s));
        for value in [spnego, self.delegation_token.as_deref()]
            .into_iter()
            .flatten()
        {
            if value.is_empty() || !value.bytes().all(|b| b.is_ascii_graphic()) {
                return Err(config_error("invalid YARN HTTP authentication token"));
            }
        }
        Ok(())
    }

    pub(crate) fn ensure_valid(&self) -> Result<()> {
        self.validate()?;
        if self.is_expired() {
            return Err(state_error("YARN delegation token expired"));
        }
        Ok(())
    }

    /// Full HTTP Authorization value with a single Negotiate scheme prefix.
    pub fn authorization(&self) -> Option<String> {
        self.spnego_token
            .as_deref()
            .map(|s| format!("Negotiate {}", s.strip_prefix("Negotiate ").unwrap_or(s)))
    }

    /// Build a credential snapshot for an HTTP NameNode endpoint. Call again
    /// after renewal to populate a new WebHDFS filesystem with fresh credentials.
    pub fn webhdfs_config(&self, endpoint: impl Into<String>) -> Result<WebHdfsConfig> {
        self.ensure_valid()?;
        Ok(WebHdfsConfig {
            endpoint: endpoint.into(),
            kerberos_auth_header: self.authorization(),
            delegation_token: self.delegation_token.clone(),
            ..WebHdfsConfig::default()
        })
    }
}

/// A source of credentials consulted before each HTTP attempt, including redirects.
#[async_trait]
pub trait DelegationTokenProvider: Send + Sync {
    /// Return a current credential snapshot or fail without sending a request.
    async fn credentials(&self) -> Result<YarnSecurityConfig>;

    /// Populate WebHDFS with the same current credentials as the YARN clients.
    async fn webhdfs_config(&self, endpoint: &str) -> Result<WebHdfsConfig> {
        self.credentials().await?.webhdfs_config(endpoint)
    }
}

/// Fixed credentials. Expired or malformed tokens are rejected on use.
#[derive(Clone, Debug, Default)]
pub struct StaticDelegationTokenProvider(YarnSecurityConfig);

impl StaticDelegationTokenProvider {
    /// Use already acquired credentials without starting a renewal task.
    pub fn new(config: YarnSecurityConfig) -> Self {
        Self(config)
    }
}

#[async_trait]
impl DelegationTokenProvider for StaticDelegationTokenProvider {
    async fn credentials(&self) -> Result<YarnSecurityConfig> {
        self.0.ensure_valid()?;
        Ok(self.0.clone())
    }
}

/// Shares one RM token across concurrent callers. The first use starts a Tokio
/// renewal task that continues during idle periods and stops on drop. Requests
/// also check the deadline, so a delayed timer cannot serve expired credentials.
///
/// A supplied SPNEGO ticket authenticates the token service itself. A missing or
/// expired token is acquired with the configured principal as renewer. A live
/// token is renewed through the RM's delegation-token expiration endpoint.
pub struct RenewingDelegationTokenManager {
    service: Arc<TokenService>,
    worker: OnceLock<JoinHandle<()>>,
}

struct TokenService {
    transport: Transport,
    state: Mutex<TokenState>,
    reschedule: Notify,
}

struct TokenState {
    config: YarnSecurityConfig,
    refresh_at: u64,
}

#[derive(Deserialize)]
struct Lease {
    token: Option<String>,
    #[serde(rename = "expiration-time")]
    expiry: u64,
}

impl RenewingDelegationTokenManager {
    /// Configure the RM token service. A zero interval cannot schedule renewals.
    pub fn new(config: YarnSecurityConfig, transport: YarnClientTransportConfig) -> Result<Self> {
        Self::configure(config, transport, None)
    }

    /// Use the same custom HTTPS trust or client identity as the RM clients.
    pub fn new_with_tls(
        config: YarnSecurityConfig,
        transport: YarnClientTransportConfig,
        tls: YarnTlsConfig,
    ) -> Result<Self> {
        Self::configure(config, transport, Some(tls))
    }

    fn configure(
        config: YarnSecurityConfig,
        transport: YarnClientTransportConfig,
        tls: Option<YarnTlsConfig>,
    ) -> Result<Self> {
        config.validate()?;
        if config.renew_interval_ms == 0 || config.spnego_token.is_none() {
            return Err(config_error(
                "renewal requires SPNEGO and a positive interval",
            ));
        }
        if config.delegation_token.is_none() && config.principal.is_none() {
            return Err(config_error(
                "token acquisition requires a renewer principal",
            ));
        }
        // Token management requires Kerberos authentication, even when the
        // normal requests are authenticated by delegation token.
        let service_auth = YarnSecurityConfig {
            spnego_token: config.spnego_token.clone(),
            ..Default::default()
        };
        let mut transport = Transport::new(transport)?
            .with_provider(Arc::new(StaticDelegationTokenProvider::new(service_auth)));
        if let Some(tls) = tls {
            transport = transport.with_tls(tls)?;
        }
        let now = now_ms();
        let refresh_at = match config.token_expiry_ms {
            Some(expiry) => expiry
                .saturating_sub(config.renew_interval_ms)
                .min(now.saturating_add(config.renew_interval_ms)),
            None => now.saturating_add(config.renew_interval_ms),
        };
        Ok(Self {
            service: Arc::new(TokenService {
                transport,
                state: Mutex::new(TokenState { config, refresh_at }),
                reschedule: Notify::new(),
            }),
            worker: OnceLock::new(),
        })
    }

    /// Acquire or renew now and return the lease granted by the RM.
    pub async fn renew(&self) -> Result<YarnSecurityConfig> {
        let mut state = self.service.state.lock().await;
        self.service.refresh(&mut state).await?;
        // A manually acquired lease can be shorter than the previous one.
        self.service.reschedule.notify_one();
        self.start_worker();
        Ok(state.config.clone())
    }

    fn start_worker(&self) {
        self.worker.get_or_init(|| {
            let service = self.service.clone();
            tokio::spawn(async move {
                loop {
                    let next = service.state.lock().await.refresh_at;
                    tokio::select! {
                        _ = service.reschedule.notified() => continue,
                        _ = sleep(Duration::from_millis(next.saturating_sub(now_ms()))) => {}
                    }
                    if service.current().await.is_err() {
                        // Never echo server content, credentials or request URLs.
                        tracing::warn!("YARN delegation token refresh failed");
                        sleep(Duration::from_secs(1)).await;
                    }
                }
            })
        });
    }
}

impl Drop for RenewingDelegationTokenManager {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.get() {
            worker.abort();
        }
    }
}

#[async_trait]
impl DelegationTokenProvider for RenewingDelegationTokenManager {
    async fn credentials(&self) -> Result<YarnSecurityConfig> {
        let config = self.service.current().await?;
        self.start_worker();
        Ok(config)
    }
}

impl TokenService {
    async fn current(&self) -> Result<YarnSecurityConfig> {
        // Serialize renewal across RM, AMRM, NM and the idle timer.
        let mut state = self.state.lock().await;
        if state.config.delegation_token.is_none()
            || state.config.is_expired()
            || now_ms() >= state.refresh_at
        {
            if let Err(error) = self.refresh(&mut state).await {
                if state.config.delegation_token.is_none() || state.config.is_expired() {
                    return Err(error);
                }
                // A temporary service failure must not discard a live lease.
                let retry_ms = state.config.renew_interval_ms.min(1000);
                state.refresh_at = now_ms()
                    .saturating_add(retry_ms)
                    .min(state.config.token_expiry_ms.unwrap_or(u64::MAX));
                tracing::warn!("YARN renewal failed, retaining unexpired credentials");
            }
        }
        state.config.ensure_valid()?;
        Ok(state.config.clone())
    }

    async fn refresh(&self, state: &mut TokenState) -> Result<()> {
        let config = &state.config;
        let token = config
            .delegation_token
            .as_deref()
            .filter(|_| !config.is_expired());
        let bytes = if let Some(token) = token {
            self.transport
                .token_request(
                    "/ws/v1/cluster/delegation-token/expiration",
                    None,
                    Some(token),
                )
                .await?
        } else {
            let renewer = config.principal.as_deref().ok_or_else(|| {
                state_error("a renewer principal is required to replace an expired token")
            })?;
            self.transport
                .token_request(
                    "/ws/v1/cluster/delegation-token",
                    Some(json!({"renewer": renewer})),
                    None,
                )
                .await?
        };
        let lease: Lease = decode(&bytes)?;
        let mut updated = config.clone();
        updated.delegation_token = Some(
            lease
                .token
                .or_else(|| token.map(str::to_owned))
                .ok_or_else(|| rpc("RM did not issue a delegation token"))?,
        );
        updated.token_expiry_ms = Some(lease.expiry);
        updated.ensure_valid()?;
        let now = now_ms();
        let remaining = lease.expiry.saturating_sub(now);
        if remaining < 2 {
            return Err(rpc("RM returned an unusable token lifetime"));
        }
        // Leave at least 20% of a short lease for retries.
        state.refresh_at = now
            + updated
                .renew_interval_ms
                .min(remaining - remaining.div_ceil(5));
        state.config = updated;
        Ok(())
    }
}

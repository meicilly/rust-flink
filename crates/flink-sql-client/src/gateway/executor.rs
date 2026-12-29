use super::{
    http::Http,
    results::{Page, Status},
    StatementResult,
};
use crate::{
    invalid, protocol, Configuration, OperationHandle, OperationStatus, Result, RhError,
    SessionEnvironment, SessionHandle, RESULT_MODE,
};
use flink_sql_gateway::{SqlGatewayRestServer, SqlGatewayService};
use rh_common_error::ErrorCode;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::BTreeSet, time::Duration};
use tokio::{sync::oneshot, task::JoinHandle, time::sleep};

const POLL_INTERVAL: Duration = Duration::from_millis(10);

enum ConfigApi {
    Embedded(SqlGatewayService),
    Rest,
    StatementOverrides,
}

/// A single Gateway session. All statement operations use HTTP, including in
/// embedded mode. Dropping the last owner signals the runtime to release the
/// session and stop its embedded server. Await `close_session` for confirmation.
pub struct Executor {
    http: Http,
    session: SessionHandle,
    config_api: ConfigApi,
    properties: Configuration,
    // Rust's in-process configure_session can merge but cannot remove keys.
    reset_keys: BTreeSet<String>,
    stop: oneshot::Sender<()>,
    cleanup: JoinHandle<Result<()>>,
}

impl Executor {
    pub async fn embedded(properties: Configuration) -> Result<Self> {
        let service = SqlGatewayService::new();
        let server = SqlGatewayRestServer::bind("127.0.0.1:0", service.clone()).await?;
        let http = Http::new(&format!("http://{}", server.local_addr()))?;
        Self::open(http, environment(properties), Some((service, server))).await
    }

    pub async fn connect(endpoint: &str, properties: Configuration) -> Result<Self> {
        Self::open_session(endpoint, environment(properties)).await
    }

    pub async fn open_session(endpoint: &str, environment: SessionEnvironment) -> Result<Self> {
        Self::open(Http::new(endpoint)?, environment, None).await
    }

    async fn open(
        http: Http,
        environment: SessionEnvironment,
        embedded: Option<(SqlGatewayService, SqlGatewayRestServer)>,
    ) -> Result<Self> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Opened {
            session_handle: SessionHandle,
        }
        let session = http
            .request("POST", "/v2/sessions", Some(json!(environment)))
            .await?
            .json::<Opened>()?
            .session_handle;
        let (config_api, server) = match embedded {
            Some((service, server)) => (ConfigApi::Embedded(service), Some(server)),
            None => (ConfigApi::Rest, None),
        };
        // Dropping the sender also wakes the task. No blocking a current-thread
        // runtime in Drop, and the server stays alive until DELETE completes.
        let (stop, stopped) = oneshot::channel();
        let client = http.clone();
        let cleanup = tokio::spawn(async move {
            let _ = stopped.await;
            let close = status(&client, "DELETE", &session_path(session)).await;
            if let Some(server) = server {
                server.shutdown().await?;
            }
            require_closed(close?)
        });
        let mut executor = Self {
            http,
            session,
            config_api,
            properties: environment.properties,
            reset_keys: BTreeSet::new(),
            stop,
            cleanup,
        };
        if matches!(executor.config_api, ConfigApi::Rest) {
            // Only the Rust server's explicit "Unknown endpoint" enables the
            // compatibility path. Do not hide auth failures or missing sessions.
            match executor.rest_config().await? {
                Some(properties) => executor.properties = properties,
                None => executor.config_api = ConfigApi::StatementOverrides,
            }
        }
        Ok(executor)
    }

    pub fn endpoint(&self) -> String {
        self.http.endpoint()
    }

    pub fn session_handle(&self) -> SessionHandle {
        self.session
    }

    pub async fn close_session(self) -> Result<()> {
        let _ = self.stop.send(());
        self.cleanup
            .await
            .map_err(|e| RhError::new(ErrorCode::Internal, e.to_string()))?
    }

    pub(crate) fn has_native_config(&self) -> bool {
        matches!(self.config_api, ConfigApi::Rest)
    }

    pub(crate) fn properties(&self) -> &Configuration {
        &self.properties
    }

    async fn rest_config(&self) -> Result<Option<Configuration>> {
        #[derive(Deserialize)]
        struct Config {
            properties: Configuration,
        }
        let response = self
            .http
            .request("GET", &session_path(self.session), None)
            .await?;
        if response.missing_endpoint() {
            return Ok(None);
        }
        Ok(Some(response.json::<Config>()?.properties))
    }

    pub async fn get_session_config(&self) -> Result<Configuration> {
        match &self.config_api {
            ConfigApi::Rest => self
                .rest_config()
                .await?
                .ok_or_else(|| protocol("Missing Gateway session configuration endpoint")),
            ConfigApi::Embedded(service) => {
                let mut config = service.get_session_config(self.session).await?;
                config.retain(|key, _| !self.reset_keys.contains(key));
                Ok(config)
            }
            ConfigApi::StatementOverrides => Ok(self.properties.clone()),
        }
    }

    async fn configure_statement(&self, statement: String) -> Result<()> {
        self.http
            .request(
                "POST",
                &format!("{}/configure-session", session_path(self.session)),
                Some(json!({ "statement": statement })),
            )
            .await?
            .json::<Value>()?;
        Ok(())
    }

    /// Merge settings into this session without replacing its catalog.
    pub async fn configure_session(&mut self, properties: Configuration) -> Result<()> {
        if let ConfigApi::Embedded(service) = &self.config_api {
            service
                .configure_session(self.session, properties.clone())
                .await?;
        }
        for (key, value) in properties {
            if self.has_native_config() {
                self.configure_statement(format!("SET {} = {}", quote(&key), quote(&value)))
                    .await?;
            }
            self.reset_keys.remove(&key);
            self.properties.insert(key, value);
        }
        Ok(())
    }

    /// RESET removes explicit settings, including those supplied at startup.
    pub async fn reset_session(&mut self, key: Option<&str>) -> Result<()> {
        match &self.config_api {
            ConfigApi::Rest => {
                self.configure_statement(
                    key.map_or_else(|| "RESET".into(), |k| format!("RESET {}", quote(k))),
                )
                .await?;
                self.properties = self.get_session_config().await?;
                return Ok(());
            }
            ConfigApi::Embedded(service) if key.is_none() || key == Some(RESULT_MODE) => {
                service
                    .configure_session(
                        self.session,
                        Configuration::from([(RESULT_MODE.into(), "table".into())]),
                    )
                    .await?;
            }
            _ => {}
        }
        if let Some(key) = key {
            self.properties.remove(key);
            self.reset_keys.insert(key.into());
        } else {
            self.reset_keys.extend(self.properties.keys().cloned());
            self.properties.clear();
            self.reset_keys.insert(RESULT_MODE.into());
        }
        Ok(())
    }

    pub async fn execute_statement(
        &self,
        statement: &str,
        execution_config: Configuration,
    ) -> Result<OperationHandle> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Submitted {
            operation_handle: OperationHandle,
        }
        let mut config = Configuration::new();
        if matches!(self.config_api, ConfigApi::StatementOverrides) {
            config.clone_from(&self.properties);
            if self.reset_keys.contains(RESULT_MODE) {
                // Mask a changelog property supplied when opening the session.
                config.insert(RESULT_MODE.into(), "table".into());
            }
        }
        config.extend(execution_config);
        let body = json!({"statement": statement, "executionConfig": config});
        Ok(self
            .http
            .request(
                "POST",
                &format!("{}/statements", session_path(self.session)),
                Some(body),
            )
            .await?
            .json::<Submitted>()?
            .operation_handle)
    }

    fn operation(&self, op: OperationHandle) -> String {
        format!("{}/operations/{op}", session_path(self.session))
    }

    pub async fn get_operation_status(&self, op: OperationHandle) -> Result<OperationStatus> {
        status(&self.http, "GET", &format!("{}/status", self.operation(op))).await
    }

    pub async fn cancel_operation(&self, op: OperationHandle) -> Result<OperationStatus> {
        status(
            &self.http,
            "POST",
            &format!("{}/cancel", self.operation(op)),
        )
        .await
    }

    pub async fn close_operation(&self, op: OperationHandle) -> Result<OperationStatus> {
        let state = status(
            &self.http,
            "DELETE",
            &format!("{}/close", self.operation(op)),
        )
        .await?;
        require_closed(state)?;
        Ok(state)
    }

    pub async fn wait_operation(&self, op: OperationHandle) -> Result<OperationStatus> {
        loop {
            let state = self.get_operation_status(op).await?;
            if state.is_terminal() {
                return Ok(state);
            }
            sleep(POLL_INTERVAL).await;
        }
    }

    /// Read every page including EOS. `max_rows` is a page size, never a
    /// total row limit. An empty result gets its schema from the EOS page.
    pub async fn fetch_results(
        &self,
        op: OperationHandle,
        max_rows: usize,
    ) -> Result<StatementResult> {
        if max_rows == 0 {
            return Err(invalid("maxRows must be positive"));
        }
        let base = format!("{}/result/", self.operation(op));
        let mut uri = format!("{base}0?rowFormat=JSON&maxRows={max_rows}");
        let mut token = 0_u64;
        let mut output = None;
        loop {
            let page = self.http.request("GET", &uri, None).await?.json::<Page>()?;
            uri = match page {
                Page::NotReady { next_result_uri } => {
                    sleep(POLL_INTERVAL).await;
                    next_result_uri
                }
                Page::Payload {
                    result,
                    next_result_uri,
                } => {
                    result.append(&mut output)?;
                    token = token
                        .checked_add(1)
                        .ok_or_else(|| protocol("Result token overflow"))?;
                    next_result_uri
                }
                Page::Eos {
                    result,
                    next_result_uri,
                } => {
                    if next_result_uri.is_some() {
                        return Err(protocol("Unexpected continuation after EOS"));
                    }
                    result.append(&mut output)?;
                    return output.ok_or_else(|| protocol("Missing result metadata"));
                }
            };
            // Preserve the gateway's query parameters, but never follow a
            // continuation to a different operation or replay an old page.
            if uri.split('?').next() != Some(&format!("{base}{token}")) {
                return Err(protocol("Invalid nextResultUri for this operation"));
            }
        }
    }

    /// Submit one statement and release its operation on both success and
    /// failure. ERROR details are returned by the result route, not /status.
    pub async fn execute(&self, statement: &str) -> Result<StatementResult> {
        let op = self
            .execute_statement(statement, Configuration::new())
            .await?;
        let result = async {
            match self.wait_operation(op).await? {
                OperationStatus::Finished => self.fetch_results(op, 1000).await,
                OperationStatus::Error => {
                    self.fetch_results(op, 1).await?;
                    Err(protocol("Gateway operation failed without a diagnostic"))
                }
                state => Err(RhError::new(
                    ErrorCode::Cancelled,
                    format!("Operation {op} is {state:?}"),
                )),
            }
        }
        .await;
        let closed = self.close_operation(op).await;
        let result = result?;
        closed?;
        Ok(result)
    }
}

fn environment(properties: Configuration) -> SessionEnvironment {
    SessionEnvironment {
        session_name: Some("flink-sql-client".into()),
        properties,
    }
}

fn session_path(session: SessionHandle) -> String {
    format!("/v2/sessions/{session}")
}

async fn status(http: &Http, method: &str, path: &str) -> Result<OperationStatus> {
    Ok(http
        .request(method, path, None)
        .await?
        .json::<Status>()?
        .status)
}

fn require_closed(state: OperationStatus) -> Result<()> {
    if state == OperationStatus::Closed {
        Ok(())
    } else {
        Err(protocol(format!("Expected CLOSED, got {state:?}")))
    }
}

fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

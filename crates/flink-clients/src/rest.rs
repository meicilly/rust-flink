use crate::{
    deployment::is_sensitive, CheckpointingStatistics, ClusterOverview, FlinkError, JobDetailsInfo,
    JobGraphPackage, JobSummary, SavepointResponse,
};
use flink_runtime_web::{http::read_response, EmptyResponse, JobList, SavepointRequest};
use rh_common_error::{ErrorCode, Result};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, net::Ipv6Addr, path::Path, time::Duration};
use tokio::{io::AsyncWriteExt, net::TcpStream, time::timeout};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RESPONSE: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobSubmissionResponse {
    #[serde(alias = "job-id", alias = "id")]
    pub job_id: flink_core::JobID,
    pub status: crate::JobStatus,
}

#[derive(Clone, Debug)]
pub struct RestClusterClient {
    address: String,
    prefix: String,
}

impl RestClusterClient {
    /// Accept a SocketAddr, host:port, or http://host[:port][/base/path].
    /// For example, a URL ending in /v1 selects the versioned routes.
    pub fn new(base_url: impl ToString) -> Result<Self> {
        let url = base_url.to_string();
        let invalid = || {
            FlinkError::new(
                ErrorCode::Config,
                "Expected http://host[:port] or host:port",
            )
        };
        let plain = url.strip_prefix("http://");
        let rest = plain.unwrap_or(&url);
        if rest.contains("://")
            || rest.contains(['?', '#', '\\'])
            || rest.bytes().any(|b| !b.is_ascii_graphic())
        {
            return Err(invalid());
        }
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        let (host, port) = if let Some(bracketed) = authority.strip_prefix('[') {
            let (host, suffix) = bracketed.split_once(']').ok_or_else(invalid)?;
            host.parse::<Ipv6Addr>().map_err(|_| invalid())?;
            let port = if suffix.is_empty() {
                None
            } else {
                Some(suffix.strip_prefix(':').ok_or_else(invalid)?)
            };
            (format!("[{host}]"), port)
        } else {
            let (host, port) = authority
                .split_once(':')
                .map_or((authority, None), |(h, p)| (h, Some(p)));
            if host.is_empty()
                || !host
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
            {
                return Err(invalid());
            }
            (host.to_string(), port)
        };
        let port = match port {
            Some(p) if p.bytes().all(|b| b.is_ascii_digit()) => {
                p.parse::<u16>().map_err(|_| invalid())?
            }
            None if plain.is_some() => 80,
            _ => return Err(invalid()),
        };
        if port == 0 {
            return Err(invalid());
        }
        Ok(Self {
            address: format!("{host}:{port}"),
            prefix: format!("/{path}").trim_end_matches('/').to_string(),
        })
    }

    /// Submit the JSON document verbatim, including any restore settings.
    /// A client explicitly constructed with a /v1 base already has the prefix.
    pub async fn submit_job_graph(&self, job_graph_json: &Value) -> Result<JobSubmissionResponse> {
        self.submit(job_graph_json, None).await
    }

    /// Preflight and submit a graph file or package without waiting for completion.
    pub async fn submit_job_graph_file(
        &self,
        path: impl AsRef<Path>,
    ) -> Result<JobSubmissionResponse> {
        self.submit_package(&JobGraphPackage::load(path, BTreeMap::new())?)
            .await
    }

    /// The native v1 endpoint rejects unknown JobGraph fields. Carry extra
    /// properties separately for proxies that consume them. Only settings
    /// projected into the graph affect the native session runtime.
    pub async fn submit_package(&self, package: &JobGraphPackage) -> Result<JobSubmissionResponse> {
        let settings: BTreeMap<_, _> = package
            .configuration()
            .iter()
            .filter(|(k, _)| !is_sensitive(k) && !k.starts_with("client."))
            .collect();
        let config = serde_json::to_string(&settings)
            .map_err(|e| FlinkError::new(ErrorCode::Serialization, e.to_string()))?;
        self.submit(package.job_graph(), Some(&config)).await
    }

    async fn submit(
        &self,
        job_graph_json: &Value,
        config: Option<&str>,
    ) -> Result<JobSubmissionResponse> {
        let path = if self.prefix.ends_with("/v1") {
            "/jobs"
        } else {
            "/v1/jobs"
        };
        let body = serde_json::to_vec(job_graph_json)
            .map_err(|e| FlinkError::new(ErrorCode::Serialization, e.to_string()))?;
        self.request_json("POST", path, &body, config).await
    }

    pub async fn get_overview(&self) -> Result<ClusterOverview> {
        self.request("GET", "/overview", &[]).await
    }

    pub async fn list_jobs(&self) -> Result<Vec<JobSummary>> {
        Ok(self.request::<JobList>("GET", "/jobs", &[]).await?.jobs)
    }

    pub async fn get_job_details(&self, job_id: &str) -> Result<JobDetailsInfo> {
        self.job_details(job_id).await
    }

    pub(crate) async fn job_details<T: DeserializeOwned>(&self, job_id: &str) -> Result<T> {
        self.request("GET", &job_path(job_id, "")?, &[]).await
    }

    pub(crate) async fn diagnostics(&self, job_id: &str, suffix: &str) -> Result<Option<String>> {
        let path = job_path(job_id, suffix)?;
        let (status, bytes) = self.exchange("GET", &path, &[], None).await?;
        match status {
            404 | 405 | 501 => Ok(None),
            200..=299 => Ok(Some(String::from_utf8_lossy(&bytes).into_owned())),
            _ => Err(http_error("GET", &path, status, &bytes)),
        }
    }

    pub async fn get_job_checkpoints(&self, job_id: &str) -> Result<CheckpointingStatistics> {
        self.request("GET", &job_path(job_id, "/checkpoints")?, &[])
            .await
    }

    pub async fn trigger_savepoint(
        &self,
        job_id: &str,
        target_directory: Option<&str>,
        cancel_job: bool,
        drain: bool,
    ) -> Result<SavepointResponse> {
        let body = serde_json::to_vec(&SavepointRequest {
            target_directory: target_directory.map(String::from),
            cancel_job,
            drain,
        })
        .map_err(|e| FlinkError::new(ErrorCode::Serialization, e.to_string()))?;
        self.request("POST", &job_path(job_id, "/savepoints")?, &body)
            .await
    }

    pub async fn cancel_job(&self, job_id: &str) -> Result<()> {
        self.request::<EmptyResponse>("PATCH", &job_path(job_id, "?mode=cancel")?, &[])
            .await?;
        Ok(())
    }

    async fn request<T: DeserializeOwned>(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> Result<T> {
        self.request_json(method, path, body, None).await
    }

    async fn request_json<T: DeserializeOwned>(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
        config: Option<&str>,
    ) -> Result<T> {
        let (status, bytes) = self.exchange(method, path, body, config).await?;
        let path = format!("{}{path}", self.prefix);
        if !(200..300).contains(&status) {
            return Err(http_error(method, &path, status, &bytes));
        }
        serde_json::from_slice(&bytes).map_err(|e| {
            FlinkError::new(
                ErrorCode::Serialization,
                format!("{method} {path}: HTTP {status}: invalid JSON response: {e}"),
            )
        })
    }

    async fn exchange(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
        config: Option<&str>,
    ) -> Result<(u16, Vec<u8>)> {
        let path = format!("{}{path}", self.prefix);
        let extra = config.map_or_else(String::new, |json| {
            format!("X-Flink-Configuration: {json}\r\n")
        });
        let headers = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nAccept: application/json\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{extra}Connection: close\r\n\r\n",
            self.address, body.len(),
        );
        if headers.len() > 16 * 1024 {
            return Err(FlinkError::new(
                ErrorCode::Config,
                "REST headers exceed 16 KiB",
            ));
        }
        let exchange = async {
            let mut stream = TcpStream::connect(self.address.as_str()).await?;
            stream.write_all(headers.as_bytes()).await?;
            stream.write_all(body).await?;
            read_response(&mut stream, MAX_RESPONSE).await
        };
        timeout(REQUEST_TIMEOUT, exchange)
            .await
            .map_err(|_| FlinkError::new(ErrorCode::Network, format!("{method} {path} timed out")))?
            .map_err(|e| {
                FlinkError::new(
                    ErrorCode::Network,
                    format!("{method} http://{}{path}: {e}", self.address),
                )
            })
    }
}

fn http_error(method: &str, path: &str, status: u16, bytes: &[u8]) -> FlinkError {
    let code = match status {
        400 | 413 => ErrorCode::Config,
        404 | 409 => ErrorCode::State,
        502..=504 => ErrorCode::Network,
        _ => ErrorCode::Rpc,
    };
    FlinkError::new(
        code,
        format!("{method} {path}: HTTP {status}: {}", error_message(bytes)),
    )
}

fn job_path(id: &str, suffix: &str) -> Result<String> {
    if id.is_empty()
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
    {
        return Err(FlinkError::new(ErrorCode::Config, "Invalid job ID"));
    }
    Ok(format!("/jobs/{id}{suffix}"))
}

fn error_message(bytes: &[u8]) -> String {
    if let Ok(value) = serde_json::from_slice::<Value>(bytes) {
        if let Some(errors) = value["errors"].as_array() {
            let messages: Vec<_> = errors.iter().filter_map(Value::as_str).collect();
            if !messages.is_empty() {
                return messages.join("; ");
            }
        }
        if let Some(message) = value["message"]
            .as_str()
            .or_else(|| value["error"].as_str())
        {
            return message.to_string();
        }
    }
    String::from_utf8_lossy(bytes)
        .trim()
        .chars()
        .take(1024)
        .collect()
}

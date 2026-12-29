use super::OutputSink;
use crate::{deployment::invalid, JobStatus, RestClusterClient};
use flink_core::JobID;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::Deserialize;
use serde_json::Value;
use std::{collections::BTreeMap, future::Future, time::Duration};
use tokio::time::{sleep, timeout};

pub(super) struct MonitorOptions {
    interval: Duration,
    limit: Option<Duration>,
}

fn duration(key: &str, value: &str) -> Result<Duration> {
    let value = value.trim();
    let (n, unit) = value.split_at(
        value
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(value.len()),
    );
    let bad = || invalid(format!("{key} must be a positive duration in ms, s or min"));
    let factor = match unit.trim() {
        "" | "ms" => 1,
        "s" => 1000,
        "min" => 60_000,
        _ => return Err(bad()),
    };
    n.parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(factor))
        .filter(|&n| n > 0)
        .map(Duration::from_millis)
        .ok_or_else(bad)
}

// The job details endpoint has more fields than status monitoring needs.
// Some servers additionally expose failure information inline.
#[derive(Deserialize)]
struct Observation {
    #[serde(alias = "id")]
    jid: Option<JobID>,
    #[serde(alias = "status")]
    state: JobStatus,
    name: Option<String>,
    #[serde(
        alias = "failure-cause",
        alias = "failureCause",
        alias = "exception",
        alias = "error"
    )]
    failure: Option<Value>,
    #[serde(alias = "events")]
    logs: Option<Value>,
}

impl MonitorOptions {
    pub(super) fn from_config(config: &BTreeMap<String, String>) -> Result<Self> {
        let read = |keys: &[&str]| {
            keys.iter()
                .find_map(|key| config.get(*key).map(|v| duration(key, v)))
                .transpose()
        };
        Ok(Self {
            interval: read(&[
                "client.poll-interval-ms",
                "client.poll-interval",
                "client.polling-interval",
            ])?
            .unwrap_or(Duration::from_secs(1)),
            limit: read(&[
                "client.timeout-ms",
                "client.timeout",
                "client.poll-timeout-ms",
            ])?,
        })
    }

    // Deployment may return before the AM registers or the Service resolves.
    // Retry only reads. Replaying an ambiguous POST risks running a job twice.
    async fn ready<T, F: Future<Output = Result<T>>>(
        &self,
        mut read: impl FnMut() -> F,
    ) -> Result<T> {
        let mut last = None;
        let result = timeout(self.limit.unwrap_or(Duration::from_secs(60)), async {
            loop {
                match read().await {
                    Err(e) if matches!(e.code(), ErrorCode::Network | ErrorCode::State) => {
                        last = Some(e)
                    }
                    result => return result,
                }
                sleep(self.interval).await;
            }
        })
        .await;
        result.unwrap_or_else(|_| {
            Err(RhError::new(
                ErrorCode::Network,
                format!(
                    "timed out waiting for the deployed cluster{}",
                    last.map_or_else(String::new, |e| format!(": {e}"))
                ),
            ))
        })
    }

    pub(super) async fn wait_for_session(&self, client: &RestClusterClient) -> Result<()> {
        self.ready(|| client.get_overview()).await.map(drop)
    }

    pub(super) async fn follow(
        &self,
        client: &RestClusterClient,
        job_id: JobID,
        initial: Option<JobStatus>,
        emit: &mut OutputSink<'_>,
    ) -> Result<()> {
        let id = job_id.to_string();
        let mut previous = initial;
        let mut logs = LogTail::default();
        let watch = async {
            if let Some(state) = initial.filter(|s| s.is_globally_terminal()) {
                return terminal(client, &id, state, None).await;
            }
            loop {
                let observation: Observation = if previous.is_none() {
                    self.ready(|| client.job_details(&id)).await?
                } else {
                    client.job_details(&id).await?
                };
                if observation.jid.is_some_and(|jid| jid != job_id) {
                    return Err(RhError::new(
                        ErrorCode::State,
                        format!("received details for the wrong job, expected {id}"),
                    ));
                }
                let state = observation.state;
                if previous != Some(state) {
                    let status = format!("{state:?}").to_ascii_uppercase();
                    emit(&format!("Job {id} is {status}\n"));
                    previous = Some(state);
                }
                logs.update(client, &id, observation.logs, emit).await;
                if state.is_globally_terminal() {
                    let detail = observation
                        .failure
                        .as_ref()
                        .map(diagnostic_text)
                        .filter(|s| !s.is_empty())
                        .or(observation.name);
                    return terminal(client, &id, state, detail).await;
                }
                sleep(self.interval).await;
            }
        };
        match self.limit {
            None => watch.await,
            Some(limit) => timeout(limit, watch).await.map_err(|_| {
                RhError::new(
                    ErrorCode::Network,
                    format!(
                        "timed out waiting for job {id} after {} ms",
                        limit.as_millis()
                    ),
                )
            })?,
        }
    }
}

async fn terminal(
    client: &RestClusterClient,
    id: &str,
    state: JobStatus,
    detail: Option<String>,
) -> Result<()> {
    if state == JobStatus::Finished {
        return Ok(());
    }
    let status = format!("{state:?}").to_ascii_uppercase();
    let reason = match client.diagnostics(id, "/exceptions").await {
        Ok(Some(body)) => decode(&body),
        _ => String::new(),
    };
    let reason = if reason.is_empty() {
        detail.unwrap_or_else(|| "no exception details available".into())
    } else {
        reason
    };
    Err(RhError::new(
        ErrorCode::State,
        format!("Job {id} {status}: {reason}"),
    ))
}

#[derive(Default)]
struct LogTail {
    previous: String,
    unsupported: bool,
}

impl LogTail {
    async fn update(
        &mut self,
        client: &RestClusterClient,
        id: &str,
        inline: Option<Value>,
        emit: &mut OutputSink<'_>,
    ) {
        let snapshot = if let Some(inline) = inline {
            diagnostic_text(&inline)
        } else if self.unsupported {
            return;
        } else {
            match client.diagnostics(id, "/logs").await {
                Ok(Some(body)) => decode(&body),
                Ok(None) => {
                    self.unsupported = true;
                    return;
                }
                Err(_) => return, // Optional logging cannot decide job success.
            }
        };
        // A log endpoint may return the whole file. Emit the new suffix, or
        // start over when rotation replaces the old snapshot.
        let delta = snapshot.strip_prefix(&self.previous).unwrap_or(&snapshot);
        if !delta.is_empty() {
            emit(delta);
            if !delta.ends_with('\n') {
                emit("\n");
            }
        }
        self.previous = snapshot;
    }
}

fn decode(body: &str) -> String {
    serde_json::from_str(body).map_or_else(|_| body.to_owned(), |value| diagnostic_text(&value))
}

fn diagnostic_text(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        Value::Array(entries) => entries
            .iter()
            .map(diagnostic_text)
            .collect::<Vec<_>>()
            .join("\n"),
        Value::Object(entries) => {
            let mut fields = [
                "root-exception",
                "exceptionHistory",
                "all-exceptions",
                "entries",
                "logs",
                "events",
                "exception",
                "stacktrace",
                "message",
            ]
            .into_iter()
            .filter_map(|key| entries.get(key))
            .peekable();
            // Preserve custom diagnostics as JSON, but an empty Flink exception
            // history carries no reason and must allow the job detail fallback.
            if fields.peek().is_none() {
                return value.to_string();
            }
            fields
                .map(diagnostic_text)
                .find(|s| !s.is_empty())
                .unwrap_or_default()
        }
        _ => value.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::{decode, diagnostic_text};
    use serde_json::json;

    #[test]
    fn empty_exception_reports_leave_the_job_detail_available() {
        let report = r#"{
            "root-exception": null, "timestamp": null, "all-exceptions": [], "truncated": false,
            "exceptionHistory": {"entries": [], "truncated": false}
        }"#;
        assert!(decode(report).is_empty());
        assert!(decode(r#"{"root-exception":null,"all-exceptions":[]}"#).is_empty());
    }

    #[test]
    fn diagnostics_prefer_the_root_then_history_and_preserve_legacy_text() {
        let mut report = json!({
            "root-exception": "root",
            "exceptionHistory": {"entries": [{"stacktrace": "trace"}]},
            "all-exceptions": [{"exception": "legacy"}]
        });
        assert_eq!(diagnostic_text(&report), "root");
        report["root-exception"] = json!(null);
        assert_eq!(diagnostic_text(&report), "trace");
        report["exceptionHistory"]["entries"] = json!([]);
        assert_eq!(diagnostic_text(&report), "legacy");
        assert_eq!(decode("plain text"), "plain text");
        assert_eq!(decode(r#"{"reason":"custom"}"#), r#"{"reason":"custom"}"#);
    }
}

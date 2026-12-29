//! SQL Gateway REST v2. Each HTTP/1.1 connection carries one request and
//! response. Follow nextResultUri until an EOS response has no continuation.
//! The result endpoint accepts `maxRows` (default 1000) and `rowFormat`
//! (`JSON` or `PLAIN_TEXT`). Both are preserved in continuation URIs.
mod http;
mod results;

pub use http::SqlGatewayRestServer;

use crate::{
    invalid, Configuration, GatewayError, GatewayResult, OperationHandle, SessionEnvironment,
    SessionHandle, SqlGatewayService,
};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StatementRequest {
    statement: String,
    execution_config: Option<Configuration>,
}

fn json_object<T: DeserializeOwned>(body: &[u8]) -> GatewayResult<T> {
    if !body.trim_ascii_start().starts_with(b"{") {
        return Err(invalid("Expected a JSON object"));
    }
    serde_json::from_slice(body).map_err(|e| invalid(format!("Invalid JSON request: {e}")))
}

fn empty_request(body: &[u8]) -> GatewayResult<()> {
    if !body.is_empty() {
        json_object::<serde::de::IgnoredAny>(body)?;
    }
    Ok(())
}

fn session_id(value: &str) -> GatewayResult<SessionHandle> {
    value
        .parse()
        .map_err(|_| GatewayError::NotFound("Unknown session".into()))
}

fn operation_id(value: &str) -> GatewayResult<OperationHandle> {
    value
        .parse()
        .map_err(|_| GatewayError::NotFound("Unknown operation".into()))
}

async fn route(
    service: &SqlGatewayService,
    method: &str,
    target: &str,
    body: &[u8],
) -> GatewayResult<Value> {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let parts: Vec<_> = path.split('/').collect();
    let response = match (method, parts.as_slice()) {
        ("GET", ["", "v2", "info"]) => json!({"productName":"Apache Flink", "version":"2.0.0"}),
        ("POST", ["", "v2", "sessions"]) => {
            let environment = if body.is_empty() {
                SessionEnvironment::default()
            } else {
                json_object(body)?
            };
            let handle = service.open_session(environment).await?;
            json!({"sessionHandle": handle})
        }
        ("DELETE", ["", "v2", "sessions", sid]) => {
            empty_request(body)?;
            service.close_session(session_id(sid)?).await?;
            json!({"status":"CLOSED"})
        }
        ("POST", ["", "v2", "sessions", sid, "statements"]) => {
            let request: StatementRequest = json_object(body)?;
            let handle = service
                .execute_statement(
                    session_id(sid)?,
                    request.statement,
                    request.execution_config.unwrap_or_default(),
                )
                .await?;
            json!({"operationHandle": handle})
        }
        (_, ["", "v2", "sessions", sid, "operations", oid, rest @ ..]) => {
            empty_request(body)?;
            let session = session_id(sid)?;
            let operation = operation_id(oid)?;
            let status = match (method, rest) {
                ("GET", ["status"]) => service.get_operation_status(session, operation).await?,
                ("POST", ["cancel"]) => service.cancel_operation(session, operation).await?,
                ("DELETE", ["close"]) => service.close_operation(session, operation).await?,
                ("GET", ["result", token]) => {
                    let token = token.parse().map_err(|_| invalid("Invalid result token"))?;
                    return results::fetch(service, session, operation, token, query).await;
                }
                _ => return Err(GatewayError::NotFound("Unknown operation endpoint".into())),
            };
            json!({"status": status})
        }
        _ => return Err(GatewayError::NotFound("Unknown endpoint".into())),
    };
    Ok(response)
}

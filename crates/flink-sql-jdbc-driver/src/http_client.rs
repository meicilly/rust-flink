//! One request per socket, as used by the Rust gateway.
use crate::{invalid, protocol, DriverUri, ErrorCode, Result, RhError};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    time::timeout,
};

const MAX_BODY: usize = 64 * 1024 * 1024;
const MAX_HEADERS: usize = 16 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone)]
pub(crate) struct HttpClient {
    host: String,
    port: u16,
}

impl HttpClient {
    pub fn new(uri: &DriverUri) -> Self {
        Self {
            host: uri.host.clone(),
            port: uri.port,
        }
    }

    pub async fn request<T: DeserializeOwned>(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> Result<T> {
        let body = body.map(|v| v.to_string()).unwrap_or_default();
        let (status, bytes) = timeout(IO_TIMEOUT, self.exchange(method, path, &body))
            .await
            .map_err(|_| RhError::new(ErrorCode::Network, "SQL Gateway HTTP request timed out"))?
            .map_err(|e| {
                if e.code() == ErrorCode::Io {
                    RhError::new(
                        ErrorCode::Network,
                        format!("SQL Gateway {method} {path}: {}", e.message),
                    )
                } else {
                    e
                }
            })?;
        if status != 200 {
            return Err(http_error(status, &bytes));
        }
        serde_json::from_slice(&bytes)
            .map_err(|e| protocol(format!("Invalid gateway response to {method} {path}: {e}")))
    }

    async fn exchange(&self, method: &str, path: &str, body: &str) -> Result<(u16, Vec<u8>)> {
        if self.host.bytes().any(|b| b.is_ascii_control() || b == b' ') {
            return Err(invalid("Illegal HTTP host"));
        }
        let host = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        let mut stream = TcpStream::connect((self.host.as_str(), self.port)).await?;
        let headers = format!(
            "{method} {path} HTTP/1.1\r\nHost: {host}:{}\r\nConnection: close\r\nAccept: application/json\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            self.port, body.len()
        );
        stream.write_all(headers.as_bytes()).await?;
        stream.write_all(body.as_bytes()).await?;
        read_response(BufReader::new(stream)).await
    }
}

fn http_error(status: u16, bytes: &[u8]) -> RhError {
    let detail = serde_json::from_slice::<Value>(bytes)
        .ok()
        .and_then(|json| {
            Some(
                json.get("errors")?
                    .as_array()?
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join("\n"),
            )
        })
        .filter(|message| !message.is_empty())
        .unwrap_or_else(|| String::from_utf8_lossy(bytes).into_owned());
    let code = match status {
        404 => ErrorCode::State,
        408 | 504 => ErrorCode::Network,
        429 | 503 => ErrorCode::Backpressure,
        400 if detail.starts_with("State: ") => ErrorCode::State,
        400 if detail.starts_with("Cancelled: ") || detail.ends_with("in state Canceled") => {
            ErrorCode::Cancelled
        }
        400..=499 => ErrorCode::Config,
        500 => ErrorCode::Internal,
        _ => ErrorCode::Network,
    };
    RhError::new(code, format!("HTTP {status}: {detail}"))
}

pub(crate) fn missing_endpoint(error: &RhError) -> bool {
    error.code() == ErrorCode::State && error.message == "HTTP 404: Unknown endpoint"
}

fn malformed() -> RhError {
    protocol("Malformed gateway HTTP response")
}

async fn line<R: AsyncRead + Unpin>(
    input: &mut BufReader<R>,
    budget: &mut usize,
) -> Result<String> {
    let mut text = String::new();
    let n = input.take(*budget as u64).read_line(&mut text).await?;
    *budget -= n;
    if !text.ends_with("\r\n") {
        return Err(malformed());
    }
    text.truncate(n - 2);
    Ok(text)
}

async fn read_response<R: AsyncRead + Unpin>(mut input: BufReader<R>) -> Result<(u16, Vec<u8>)> {
    let mut budget = MAX_HEADERS;
    let status_line = line(&mut input, &mut budget).await?;
    let status = status_line
        .strip_prefix("HTTP/1.1 ")
        .and_then(|s| s.split(' ').next())
        .filter(|s| s.len() == 3 && s.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|s| s.parse().ok())
        .ok_or_else(malformed)?;
    let mut length = None;
    let mut chunked = false;
    loop {
        let header = line(&mut input, &mut budget).await?;
        if header.is_empty() {
            break;
        }
        let (key, value) = header.split_once(':').ok_or_else(malformed)?;
        let value = value.trim();
        if key.eq_ignore_ascii_case("content-length") {
            if length.is_some() || chunked || !value.bytes().all(|b| b.is_ascii_digit()) {
                return Err(malformed());
            }
            length = Some(value.parse::<usize>().map_err(|_| malformed())?);
        } else if key.eq_ignore_ascii_case("transfer-encoding") {
            if length.is_some() || chunked || !value.eq_ignore_ascii_case("chunked") {
                return Err(malformed());
            }
            chunked = true;
        }
    }
    let mut body = Vec::new();
    if chunked {
        loop {
            let mut chunk_budget = MAX_HEADERS;
            let header = line(&mut input, &mut chunk_budget).await?;
            let size = header.split(';').next().ok_or_else(malformed)?;
            if !size.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(malformed());
            }
            let size = usize::from_str_radix(size, 16).map_err(|_| malformed())?;
            if size == 0 {
                while !line(&mut input, &mut budget).await?.is_empty() {}
                break;
            }
            read_part(&mut input, &mut body, size).await?;
            if input.read_u16().await? != u16::from_be_bytes(*b"\r\n") {
                return Err(malformed());
            }
        }
    } else if let Some(size) = length {
        read_part(&mut input, &mut body, size).await?;
    } else {
        input
            .take(MAX_BODY as u64 + 1)
            .read_to_end(&mut body)
            .await?;
        if body.len() > MAX_BODY {
            return Err(protocol("HTTP body too large"));
        }
    }
    Ok((status, body))
}

async fn read_part<R: AsyncRead + Unpin>(
    input: &mut R,
    body: &mut Vec<u8>,
    size: usize,
) -> Result<()> {
    let offset = body.len();
    if size > MAX_BODY - offset {
        return Err(protocol("HTTP body too large"));
    }
    body.resize(offset + size, 0);
    input.read_exact(&mut body[offset..]).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn framing_and_errors() -> Result<()> {
        let chunked = b"HTTP/1.1 200 OK\r\ntRanSfer-encoding: Chunked\r\n\r\n3;ext=1\r\nabc\r\n2\r\nde\r\n0\r\nTrailer: x\r\n\r\n";
        assert_eq!(
            read_response(BufReader::new(&chunked[..])).await?,
            (200, b"abcde".to_vec())
        );
        let fixed = b"HTTP/1.1 503 Busy\r\nContent-Length: 19\r\n\r\n{\"errors\":[\"busy\"]}extra";
        let (status, body) = read_response(BufReader::new(&fixed[..])).await?;
        let error = http_error(status, &body);
        assert_eq!(error.code(), ErrorCode::Backpressure);
        assert_eq!(error.message, "HTTP 503: busy");
        Ok(())
    }

    #[tokio::test]
    async fn rejects_ambiguous_truncated_and_oversized_bodies() {
        for response in [
            "Content-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            "Content-Length: 2\r\nContent-Length: 2\r\n\r\nok",
            "Content-Length: 5\r\n\r\nx",
            "Content-Length: 999999999\r\n\r\n",
            "Transfer-Encoding: chunked\r\n\r\nz\r\n",
            "Transfer-Encoding: chunked\r\n\r\n1\r\nx!!",
        ] {
            let bytes = format!("HTTP/1.1 200 OK\r\n{response}");
            assert!(read_response(BufReader::new(bytes.as_bytes()))
                .await
                .is_err());
        }
    }
}

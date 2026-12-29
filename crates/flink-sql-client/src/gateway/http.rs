use crate::{invalid, protocol, Result, RhError};
use rh_common_error::ErrorCode;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::{net::Ipv6Addr, time::Duration};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    time::timeout,
};

const MAX_PAGE_BYTES: usize = 64 * 1024 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub(super) struct Http {
    authority: String,
}

impl Http {
    pub fn new(endpoint: &str) -> Result<Self> {
        let bad_url = || invalid("Expected an endpoint of the form http://host:port");
        let authority = endpoint
            .strip_prefix("http://")
            .ok_or_else(bad_url)?
            .trim_end_matches('/');
        let (host, port) = authority.rsplit_once(':').ok_or_else(bad_url)?;
        let valid_host = if let Some(ip) = host.strip_prefix('[').and_then(|s| s.strip_suffix(']'))
        {
            ip.parse::<Ipv6Addr>().is_ok()
        } else {
            !host.is_empty()
                && host
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
        };
        if !valid_host
            || !port.bytes().all(|b| b.is_ascii_digit())
            || !matches!(port.parse::<u16>(), Ok(1..))
        {
            return Err(bad_url());
        }
        Ok(Self {
            authority: authority.into(),
        })
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}", self.authority)
    }

    // Each exchange uses one socket. Framing, not a peer closing the socket,
    // determines when a response with a length or final chunk is complete.
    pub async fn request(&self, method: &str, path: &str, body: Option<Value>) -> Result<Response> {
        if !path.starts_with('/') || !path.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(protocol("Invalid Gateway request path"));
        }
        let payload = body.map(|v| v.to_string()).unwrap_or_default();
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nAccept: application/json\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
            self.authority, payload.len()
        );
        timeout(IO_TIMEOUT, async {
            let mut socket = TcpStream::connect(&self.authority).await.map_err(|e| {
                RhError::new(
                    ErrorCode::Network,
                    format!("Cannot connect to {}: {e}", self.authority),
                )
            })?;
            socket.write_all(request.as_bytes()).await?;
            read_response(&mut BufReader::new(socket)).await
        })
        .await
        .map_err(|_| RhError::new(ErrorCode::Network, format!("Timeout on {method} {path}")))?
    }
}

pub(super) struct Response {
    status: u16,
    body: Vec<u8>,
}

impl Response {
    pub fn missing_endpoint(&self) -> bool {
        self.status == 404 && self.error_message() == "Unknown endpoint"
    }

    fn error_message(&self) -> String {
        #[derive(serde::Deserialize)]
        struct Errors {
            errors: Vec<String>,
        }
        match serde_json::from_slice::<Errors>(&self.body) {
            Ok(error) => error.errors.join("\n"),
            Err(_) => String::from_utf8_lossy(&self.body).into_owned(),
        }
    }

    pub fn json<T: DeserializeOwned>(self) -> Result<T> {
        if !(200..300).contains(&self.status) {
            let code = match self.status {
                400 => ErrorCode::Config,
                404 => ErrorCode::State,
                503 => ErrorCode::Backpressure,
                _ => ErrorCode::Network,
            };
            return Err(RhError::new(
                code,
                format!("Gateway HTTP {}: {}", self.status, self.error_message()),
            ));
        }
        serde_json::from_slice(&self.body)
            .map_err(|e| protocol(format!("Invalid Gateway response: {e}")))
    }
}

async fn line(reader: &mut (impl AsyncBufRead + Unpin), budget: &mut usize) -> Result<String> {
    let mut text = String::new();
    let len = reader.take(*budget as u64).read_line(&mut text).await?;
    *budget -= len;
    if !text.ends_with("\r\n") {
        return Err(protocol("Truncated or oversized HTTP header"));
    }
    text.truncate(len - 2);
    Ok(text)
}

async fn read_response(reader: &mut (impl AsyncBufRead + Unpin)) -> Result<Response> {
    let mut budget = 64 * 1024;
    let start = line(reader, &mut budget).await?;
    let status = start
        .strip_prefix("HTTP/1.1 ")
        .and_then(|s| s.split(' ').next())
        .filter(|s| s.len() == 3)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| protocol("Invalid HTTP/1.1 status line"))?;
    let mut length = None;
    let mut chunked = false;
    loop {
        let header = line(reader, &mut budget).await?;
        if header.is_empty() {
            break;
        }
        let (name, value) = header
            .split_once(':')
            .ok_or_else(|| protocol("Invalid HTTP header"))?;
        let value = value.trim();
        if name.eq_ignore_ascii_case("Content-Length") {
            if length.is_some() || !value.bytes().all(|b| b.is_ascii_digit()) {
                return Err(protocol("Invalid or duplicate Content-Length"));
            }
            length = Some(
                value
                    .parse::<usize>()
                    .map_err(|_| protocol("Invalid Content-Length"))?,
            );
        } else if name.eq_ignore_ascii_case("Transfer-Encoding") {
            if chunked || !value.eq_ignore_ascii_case("chunked") {
                return Err(protocol("Unsupported Transfer-Encoding"));
            }
            chunked = true;
        }
    }
    let mut body = Vec::new();
    if chunked {
        if length.is_some() {
            return Err(protocol("Ambiguous HTTP response framing"));
        }
        loop {
            let header = line(reader, &mut budget).await?;
            let size = header.split(';').next().unwrap_or_default().trim();
            if !size.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(protocol("Invalid HTTP chunk size"));
            }
            let size =
                usize::from_str_radix(size, 16).map_err(|_| protocol("Invalid HTTP chunk size"))?;
            if size == 0 {
                while !line(reader, &mut budget).await?.is_empty() {}
                break;
            }
            let offset = body.len();
            if size > MAX_PAGE_BYTES - offset {
                return Err(protocol("Gateway response too large"));
            }
            body.resize(offset + size, 0);
            reader.read_exact(&mut body[offset..]).await?;
            if reader.read_u16().await? != u16::from_be_bytes(*b"\r\n") {
                return Err(protocol("Invalid HTTP chunk terminator"));
            }
        }
    } else {
        let len = length.ok_or_else(|| protocol("Missing HTTP response length"))?;
        if len > MAX_PAGE_BYTES {
            return Err(protocol("Gateway response too large"));
        }
        body.resize(len, 0);
        reader.read_exact(&mut body).await?;
    }
    Ok(Response { status, body })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn consumes_only_the_framed_body() {
        for (framing, encoded) in [
            ("cOnTeNt-LeNgTh: 5", "\"沪\""),
            (
                "TRANSFER-ENCODING: Chunked",
                "1;ext=x\r\n\"\r\n3\r\n沪\r\n1\r\n\"\r\n0\r\nX-Trailer: y\r\n\r\n",
            ),
        ] {
            let input = format!("HTTP/1.1 200 OK\r\n{framing}\r\n\r\n{encoded}extra");
            let mut bytes = input.as_bytes();
            let response = read_response(&mut bytes).await.unwrap();
            assert_eq!(response.json::<String>().unwrap(), "沪");
            assert_eq!(bytes, b"extra");
        }
    }

    #[tokio::test]
    async fn rejects_truncated_and_ambiguous_messages() {
        for tail in [
            "Content-Length: 4\r\n\r\n{}",
            "Content-Length: 2\r\nContent-Length: 2\r\n\r\n{}",
            "Content-Length: 0\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            "Transfer-Encoding: chunked\r\n\r\n2\r\n{}!!0\r\n\r\n",
            "Transfer-Encoding: chunked\r\n\r\nfffffffffffffff\r\n",
        ] {
            let input = format!("HTTP/1.1 200 OK\r\n{tail}");
            assert!(read_response(&mut input.as_bytes()).await.is_err());
        }
    }

    #[test]
    fn validates_the_entire_authority() {
        for endpoint in [
            "https://host:1",
            "http://host",
            "http://a/b:123",
            "http://host:0",
            "http://a\r\nX:2",
        ] {
            assert!(Http::new(endpoint).is_err());
        }
        assert!(Http::new("http://[::1]:8083/").is_ok());
    }
}

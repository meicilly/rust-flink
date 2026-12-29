use super::*;
use serde_json::{json, Value};
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::timeout,
};

mod credentials;
mod driver;
mod election;
mod ha_services;
mod rest;
mod watch;

const LIMIT: Duration = Duration::from_secs(10);

fn lease() -> Lease {
    Lease {
        metadata: ObjectMeta {
            name: "leader".into(),
            namespace: "analytics".into(),
            ..ObjectMeta::default()
        },
        spec: LeaseSpec {
            holder_identity: Some("jm-a".into()),
            lease_duration_seconds: Some(10),
            acquire_time: Some("2024-02-29T12:00:00.000000Z".into()),
            renew_time: Some("2024-02-29T12:00:05.123000Z".into()),
            lease_transitions: Some(1),
        },
    }
}

async fn bind() -> Result<(TcpListener, KubeClientConfig)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut config = KubeClientConfig::new(format!("http://{}", listener.local_addr()?));
    config.bearer_token = Some("loopback-token".into());
    config.namespace = "analytics".into();
    Ok((listener, config))
}

async fn read_request(
    socket: &mut (impl AsyncRead + Unpin),
    method: &str,
    target: &str,
) -> Result<Value> {
    let mut reader = BufReader::new(socket);
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    assert_eq!(line, format!("{method} {target} HTTP/1.1\r\n"));
    let mut length = None;
    let mut auth = false;
    let mut host = false;
    let mut json = false;
    loop {
        line.clear();
        reader.read_line(&mut line).await?;
        if line == "\r\n" {
            break;
        }
        let (key, value) = line.trim_end().split_once(": ").unwrap();
        match key.to_ascii_lowercase().as_str() {
            "authorization" => auth = value == "Bearer loopback-token",
            "host" => host = value.starts_with("127.0.0.1:"),
            "content-length" => length = Some(value.parse::<usize>().unwrap()),
            "content-type" => json = value == "application/json",
            _ => {}
        }
    }
    assert!(auth && host);
    let mut bytes = vec![0; length.unwrap()];
    reader.read_exact(&mut bytes).await?;
    if bytes.is_empty() {
        return Ok(Value::Null);
    }
    assert!(json);
    Ok(serde_json::from_slice(&bytes).unwrap())
}

async fn request(listener: &TcpListener, method: &str, target: &str) -> Result<(TcpStream, Value)> {
    let (mut socket, _) = timeout(LIMIT, listener.accept()).await.unwrap()?;
    let value = read_request(&mut socket, method, target).await?;
    Ok((socket, value))
}

async fn respond(mut socket: impl AsyncWrite + Unpin, status: u16, value: &Value) -> Result<()> {
    let body = value.to_string();
    let response = format!("HTTP/1.1 {status} Mock\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len());
    socket.write_all(response.as_bytes()).await?;
    socket.flush().await?;
    Ok(())
}

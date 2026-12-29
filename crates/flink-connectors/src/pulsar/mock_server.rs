//! Bounded, length-prefixed JSON frames. Each TCP connection carries one RPC.

use super::{
    broker::{Reply, Request},
    PulsarBroker,
};
use crate::common::invalid;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::Serialize;
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    thread::{self, JoinHandle},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::oneshot,
};

type Response = std::result::Result<Reply, String>;

fn serialization(error: serde_json::Error) -> RhError {
    RhError::new(ErrorCode::Serialization, error.to_string())
}

fn frame_size(len: usize) -> Result<usize> {
    if len == 0 || len > 64 << 20 {
        return Err(invalid("invalid Pulsar frame length"));
    }
    Ok(len)
}

fn frame(value: &impl Serialize) -> Result<Vec<u8>> {
    let mut bytes = vec![0; 4];
    serde_json::to_writer(&mut bytes, value).map_err(serialization)?;
    let size = frame_size(bytes.len() - 4)? as u32;
    bytes[..4].copy_from_slice(&size.to_be_bytes());
    Ok(bytes)
}

pub(super) fn exchange(addr: &SocketAddr, request: &Request) -> Result<Reply> {
    let timeout = Duration::from_secs(10);
    let mut stream = TcpStream::connect_timeout(addr, timeout)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    stream.write_all(&frame(request)?)?;
    let mut header = [0; 4];
    stream.read_exact(&mut header)?;
    let mut bytes = vec![0; frame_size(u32::from_be_bytes(header) as usize)?];
    stream.read_exact(&mut bytes)?;
    serde_json::from_slice::<Response>(&bytes)
        .map_err(serialization)?
        .map_err(invalid)
}

async fn serve(mut stream: tokio::net::TcpStream, broker: PulsarBroker) -> Result<()> {
    let mut bytes = vec![0; frame_size(stream.read_u32().await? as usize)?];
    stream.read_exact(&mut bytes).await?;
    let request = serde_json::from_slice(&bytes).map_err(serialization)?;
    let response = broker.request(request).map_err(|e| e.message);
    stream.write_all(&frame(&response)?).await?;
    Ok(())
}

/// The server owns its runtime so synchronous readers can be used even from
/// tests that already run inside Tokio. Dropping it stops the listener.
pub struct PulsarMockServer {
    pub service_url: String,
    pub broker: PulsarBroker,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl PulsarMockServer {
    pub fn start() -> Result<Self> {
        let broker = PulsarBroker::new();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let service_url = format!("pulsar://{}", listener.local_addr()?);
        let listener = {
            let _guard = runtime.enter();
            TcpListener::from_std(listener)?
        };
        let (stop, mut shutdown) = oneshot::channel();
        let shared = broker.clone();
        let task = thread::Builder::new()
            .name("pulsar-mock".into())
            .spawn(move || {
                runtime.block_on(async move {
                    loop {
                        tokio::select! {
                            _ = &mut shutdown => break,
                            accepted = listener.accept() => {
                                let Ok((stream, _)) = accepted else { break };
                                tokio::spawn(serve(stream, shared.clone()));
                            }
                        }
                    }
                });
            })?;
        Ok(Self {
            service_url,
            broker,
            stop: Some(stop),
            task: Some(task),
        })
    }
}

impl Drop for PulsarMockServer {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.join();
        }
    }
}

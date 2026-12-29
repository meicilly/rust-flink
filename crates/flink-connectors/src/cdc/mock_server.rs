//! One bounded, length-prefixed JSON request and response per connection.

use super::{
    database::{Reply, Request},
    CdcDatabase,
};
use crate::common::invalid;
use rh_common_error::{ErrorCode, Result, RhError};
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

fn size(bytes: usize) -> Result<usize> {
    if bytes == 0 || bytes > 64 << 20 {
        return Err(invalid("invalid CDC frame length"));
    }
    Ok(bytes)
}

pub(super) fn exchange(addr: &SocketAddr, request: &Request) -> Result<Reply> {
    let timeout = Duration::from_secs(10);
    let mut stream = TcpStream::connect_timeout(addr, timeout)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    let bytes = serde_json::to_vec(request).map_err(serialization)?;
    stream.write_all(&(size(bytes.len())? as u32).to_be_bytes())?;
    stream.write_all(&bytes)?;
    let mut header = [0; 4];
    stream.read_exact(&mut header)?;
    let mut bytes = vec![0; size(u32::from_be_bytes(header) as usize)?];
    stream.read_exact(&mut bytes)?;
    serde_json::from_slice::<Response>(&bytes)
        .map_err(serialization)?
        .map_err(invalid)
}

async fn serve(mut stream: tokio::net::TcpStream, db: CdcDatabase) -> Result<()> {
    let mut bytes = vec![0; size(stream.read_u32().await? as usize)?];
    stream.read_exact(&mut bytes).await?;
    let request = serde_json::from_slice(&bytes).map_err(serialization)?;
    let response = db.request(request).map_err(|e| e.message);
    let bytes = serde_json::to_vec(&response).map_err(serialization)?;
    stream.write_u32(size(bytes.len())? as u32).await?;
    stream.write_all(&bytes).await?;
    Ok(())
}

/// Owns its Tokio runtime so synchronous connectors can run inside Tokio tests.
pub struct CdcMockServer {
    pub address: SocketAddr,
    pub database: CdcDatabase,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl CdcMockServer {
    pub fn start() -> Result<Self> {
        let database = CdcDatabase::new();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let address = listener.local_addr()?;
        let listener = {
            let _guard = runtime.enter();
            TcpListener::from_std(listener)?
        };
        let (stop, mut shutdown) = oneshot::channel();
        let shared = database.clone();
        let task = thread::Builder::new()
            .name("cdc-mock".into())
            .spawn(move || {
                runtime.block_on(async move {
                    loop {
                        tokio::select! {
                            _ = &mut shutdown => break,
                            connection = listener.accept() => {
                                let Ok((stream, _)) = connection else { break };
                                tokio::spawn(serve(stream, shared.clone()));
                            }
                        }
                    }
                });
            })?;
        Ok(Self {
            address,
            database,
            stop: Some(stop),
            task: Some(task),
        })
    }

    pub fn client(&self) -> Result<CdcDatabase> {
        CdcDatabase::connect("127.0.0.1", self.address.port())
    }
}

impl Drop for CdcMockServer {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.join();
        }
    }
}

//! Duplex byte streams. Both sides use WorkerChannel for identical framing,
//! including the in-memory worker (no typed-message shortcut).

use crate::{config_error, encode_frame, Frame, FrameDecoder, PythonConfigOptions};
use async_trait::async_trait;
use rh_common_error::Result;
use std::collections::VecDeque;
use tokio::io::{self, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream};

/// A zero-byte read indicates EOF. Writes must send all bytes in order.
#[async_trait]
pub trait PythonWorkerTransport: Send + 'static {
    async fn send_bytes(&mut self, bytes: &[u8]) -> Result<()>;
    async fn recv_bytes(&mut self, buffer: &mut [u8]) -> Result<usize>;
    async fn shutdown(&mut self) -> Result<()>;
}

pub struct StreamWorkerTransport<S>(S);

impl<S> StreamWorkerTransport<S> {
    pub fn new(stream: S) -> Self {
        Self(stream)
    }
}

#[async_trait]
impl<S: AsyncRead + AsyncWrite + Send + Unpin + 'static> PythonWorkerTransport
    for StreamWorkerTransport<S>
{
    async fn send_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        self.0.write_all(bytes).await?;
        self.0.flush().await?;
        Ok(())
    }

    async fn recv_bytes(&mut self, buffer: &mut [u8]) -> Result<usize> {
        Ok(self.0.read(buffer).await?)
    }

    async fn shutdown(&mut self) -> Result<()> {
        self.0.shutdown().await?;
        Ok(())
    }
}

pub type InMemoryWorkerTransport = StreamWorkerTransport<DuplexStream>;
pub type TcpWorkerTransport = StreamWorkerTransport<tokio::net::TcpStream>;
#[cfg(unix)]
pub type UnixWorkerTransport = StreamWorkerTransport<tokio::net::UnixStream>;

impl InMemoryWorkerTransport {
    pub fn pair(capacity: usize) -> Result<(Self, Self)> {
        if capacity == 0 {
            return Err(config_error("worker stream capacity must be positive"));
        }
        let (client, server) = io::duplex(capacity);
        Ok((Self(client), Self(server)))
    }
}

#[cfg(unix)]
impl UnixWorkerTransport {
    pub fn pair() -> Result<(Self, Self)> {
        let (client, server) = tokio::net::UnixStream::pair()?;
        Ok((Self(client), Self(server)))
    }
}

/// Framing and size checks are shared across all transport implementations.
pub struct WorkerChannel<T> {
    transport: T,
    max_frame_bytes: usize,
    decoder: FrameDecoder,
    ready: VecDeque<Frame>,
}

impl<T: PythonWorkerTransport> WorkerChannel<T> {
    pub fn new(transport: T, options: &PythonConfigOptions) -> Self {
        Self {
            transport,
            max_frame_bytes: options.max_frame_bytes,
            decoder: FrameDecoder::new(options.max_frame_bytes),
            ready: VecDeque::new(),
        }
    }

    pub async fn send(&mut self, frame: &Frame) -> Result<()> {
        let bytes = encode_frame(frame, self.max_frame_bytes)?;
        self.transport.send_bytes(&bytes).await
    }

    pub fn max_frame_bytes(&self) -> usize {
        self.max_frame_bytes
    }

    pub(crate) fn transport_mut(&mut self) -> &mut T {
        &mut self.transport
    }

    pub async fn recv(&mut self) -> Result<Option<Frame>> {
        let mut buffer = [0; 8192];
        loop {
            if let Some(frame) = self.ready.pop_front() {
                return Ok(Some(frame));
            }
            let n = self.transport.recv_bytes(&mut buffer).await?;
            if n == 0 {
                self.decoder.finish()?;
                return Ok(None);
            }
            self.ready.extend(self.decoder.push(&buffer[..n])?);
        }
    }

    pub async fn shutdown(&mut self) -> Result<()> {
        self.transport.shutdown().await
    }
}

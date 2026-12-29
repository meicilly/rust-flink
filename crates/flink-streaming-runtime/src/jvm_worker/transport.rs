//! Ordered UDS transport. After a failed or cancelled read/write the stream
//! may contain a partial frame and must be discarded.
use super::{protocol, JvmFrame, JvmRecord, JvmWorkerConfig};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    fs,
    future::Future,
    hash::{BuildHasher, RandomState},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    time::timeout,
};

pub(super) async fn with_timeout<T>(
    duration: Duration,
    operation: &str,
    future: impl Future<Output = Result<T>>,
) -> Result<T> {
    timeout(duration, future).await.map_err(|_| {
        RhError::new(
            ErrorCode::Network,
            format!("JVM worker {operation} timed out after {duration:?}"),
        )
    })?
}

pub struct UdsFrameListener {
    listener: UnixListener,
    path: PathBuf,
    max_frame_bytes: usize,
    request_timeout: Duration,
}

impl UdsFrameListener {
    pub fn bind(config: &JvmWorkerConfig) -> Result<Self> {
        fs::create_dir_all(&config.socket_dir)?;
        // Bind a fresh name. Never unlink a socket that belongs to another task.
        let nonce = RandomState::new().hash_one(std::process::id());
        let path = config
            .socket_dir
            .join(format!("flink-jvm-{nonce:016x}.sock"));
        let listener = Self {
            listener: UnixListener::bind(&path)?,
            path,
            max_frame_bytes: config.max_frame_bytes,
            request_timeout: config.request_timeout,
        };
        fs::set_permissions(listener.path(), fs::Permissions::from_mode(0o600))?;
        Ok(listener)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub async fn accept_with_timeout(&self, duration: Duration) -> Result<UdsFrameTransport> {
        with_timeout(duration, "connect", async {
            let (stream, _) = self.listener.accept().await?;
            Ok(UdsFrameTransport::new(
                stream,
                self.max_frame_bytes,
                self.request_timeout,
            ))
        })
        .await
    }
}

impl Drop for UdsFrameListener {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

pub struct UdsFrameTransport {
    stream: UnixStream,
    max_frame_bytes: usize,
    request_timeout: Duration,
}

impl UdsFrameTransport {
    pub fn new(stream: UnixStream, max_frame_bytes: usize, request_timeout: Duration) -> Self {
        Self {
            stream,
            max_frame_bytes,
            request_timeout,
        }
    }

    async fn send_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        with_timeout(self.request_timeout, "write", async {
            self.stream.write_all(bytes).await?;
            Ok(())
        })
        .await
    }

    pub async fn send_frame(&mut self, frame: &JvmFrame) -> Result<()> {
        self.send_bytes(&frame.encode(self.max_frame_bytes)?).await
    }

    pub(super) async fn send_batch(&mut self, batch: &[JvmRecord], broadcast: bool) -> Result<()> {
        self.send_bytes(&protocol::encode_batch(
            batch,
            broadcast,
            self.max_frame_bytes,
        )?)
        .await
    }

    pub(super) async fn send_restore(&mut self, id: i64, state: &[u8]) -> Result<()> {
        self.send_bytes(&protocol::encode_restore(id, state, self.max_frame_bytes)?)
            .await
    }

    pub async fn recv_frame(&mut self) -> Result<JvmFrame> {
        with_timeout(self.request_timeout, "read", async {
            let len = protocol::checked_len(self.stream.read_u32().await?, self.max_frame_bytes)?;
            let mut body = Vec::new();
            body.try_reserve_exact(len)
                .map_err(|e| RhError::new(ErrorCode::Serialization, e.to_string()))?;
            body.resize(len, 0);
            self.stream.read_exact(&mut body).await?;
            JvmFrame::decode_body(&body)
        })
        .await
    }
}

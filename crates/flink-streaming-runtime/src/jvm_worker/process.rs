//! The child is guarded from the moment spawn succeeds, including during
//! connection setup, cancellation and unwinding.
use super::{
    transport::with_timeout, JvmFrame, JvmWorkerConfig, UdsFrameListener, UdsFrameTransport,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::VecDeque,
    env,
    io::{self, Read},
    process::{Child, Command, ExitStatus, Stdio},
    thread,
    time::Duration,
};
use tokio::{
    sync::oneshot,
    time::{sleep, timeout},
};

const WORKER_MAIN: &str = "org.apache.flink.rustbridge.JvmOperatorWorkerMain";
const STDERR_LIMIT: usize = 8192;

struct ManagedChild {
    child: Child,
    stderr: Option<oneshot::Receiver<VecDeque<u8>>>,
}

impl ManagedChild {
    fn spawn(config: &JvmWorkerConfig, listener: &UdsFrameListener) -> Result<Self> {
        let classpath =
            env::join_paths([config.bridge_jar.clone(), config.flink_lib_dir.join("*")])
                .map_err(|e| RhError::new(ErrorCode::Config, e.to_string()))?;
        let child = Command::new(&config.java_bin)
            .args(&config.extra_jvm_args)
            // Keep the budget authoritative if an extra option sets the heap.
            .arg(format!("-Xms{}m", config.min_heap_mb))
            .arg(format!("-Xmx{}m", config.max_heap_mb))
            .arg("-cp")
            .arg(classpath)
            .arg(WORKER_MAIN)
            .arg("--socket")
            .arg(listener.path())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| {
                RhError::new(
                    ErrorCode::Io,
                    format!("spawn {}: {e}", config.java_bin.display()),
                )
            })?;
        let (done, stderr) = oneshot::channel();
        let mut guard = Self {
            child,
            stderr: Some(stderr),
        };
        let mut pipe = guard
            .child
            .stderr
            .take()
            .ok_or_else(|| RhError::new(ErrorCode::Io, "missing JVM stderr pipe"))?;
        // Drain even unterminated lines, retaining only the most recent bytes.
        thread::Builder::new()
            .name("flink-jvm-stderr".into())
            .spawn(move || {
                let mut bytes = VecDeque::with_capacity(STDERR_LIMIT);
                let mut buf = [0; 4096];
                loop {
                    match pipe.read(&mut buf) {
                        Ok(0) => break,
                        Ok(n) => {
                            let remove = (bytes.len() + n).saturating_sub(STDERR_LIMIT);
                            bytes.drain(..remove);
                            bytes.extend(&buf[..n]);
                        }
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(_) => break,
                    }
                }
                let _ = done.send(bytes);
            })?;
        Ok(guard)
    }

    async fn wait_for_exit(&mut self) -> Result<ExitStatus> {
        loop {
            if let Some(status) = self.child.try_wait()? {
                return Ok(status);
            }
            sleep(Duration::from_millis(10)).await;
        }
    }

    fn kill_and_reap(&mut self) -> io::Result<ExitStatus> {
        // wait() is still required if the process died just before kill().
        let _ = self.child.kill();
        self.child.wait()
    }

    async fn failure(&mut self, mut error: RhError) -> RhError {
        let pid = self.child.id();
        let status = match self.kill_and_reap() {
            Ok(status) => status.to_string(),
            Err(e) => format!("failed to reap child: {e}"),
        };
        error.message = format!("JVM worker {pid} ({status}): {}", error.message);
        // The reader can still be draining the pipe after wait(). Bound the
        // wait in case user code left a descendant holding the write end.
        if let Some(reader) = self.stderr.take() {
            if let Ok(Ok(mut tail)) = timeout(Duration::from_millis(100), reader).await {
                if !tail.is_empty() {
                    error.message.push_str("\nstderr: ");
                    error
                        .message
                        .push_str(String::from_utf8_lossy(tail.make_contiguous()).trim_end());
                }
            }
        }
        error
    }
}

impl Drop for ManagedChild {
    fn drop(&mut self) {
        let _ = self.kill_and_reap();
    }
}

pub struct JvmWorkerProcess {
    child: ManagedChild,
    transport: UdsFrameTransport,
    shutdown_timeout: Duration,
}

impl JvmWorkerProcess {
    /// Launch and accept the sole worker connection. Unlink the listening
    /// socket immediately after accept, retaining just the connected stream.
    pub async fn spawn(config: &JvmWorkerConfig) -> Result<Self> {
        config.validate_heap()?;
        let listener = UdsFrameListener::bind(config)?;
        let mut child = ManagedChild::spawn(config, &listener)?;
        let connected = tokio::select! {
            connection = listener.accept_with_timeout(config.connect_timeout) => connection,
            status = child.wait_for_exit() => {
                let status = status?;
                Err(RhError::new(ErrorCode::Io, format!("exited before UDS connect ({status})")))
            }
        };
        let transport = match connected {
            Ok(transport) => transport,
            Err(error) => return Err(child.failure(error).await),
        };
        Ok(Self {
            child,
            transport,
            shutdown_timeout: config.shutdown_timeout,
        })
    }

    pub fn pid(&self) -> u32 {
        self.child.child.id()
    }

    pub fn is_alive(&mut self) -> bool {
        matches!(self.child.child.try_wait(), Ok(None))
    }

    pub fn transport_mut(&mut self) -> &mut UdsFrameTransport {
        &mut self.transport
    }

    pub(super) async fn recv_reply(&mut self) -> Result<JvmFrame> {
        match self.transport.recv_frame().await? {
            JvmFrame::Error(error) => Err(RhError::new(
                ErrorCode::Rpc,
                format!(
                    "{} (recoverable={}): {}",
                    error.code, error.recoverable, error.message
                ),
            )),
            frame => Ok(frame),
        }
    }

    pub(super) async fn check_result<T>(&mut self, result: Result<T>) -> Result<T> {
        match result {
            Ok(value) => Ok(value),
            Err(error) => Err(self.child.failure(error).await),
        }
    }

    pub fn kill_and_reap(&mut self) -> Result<()> {
        self.child.kill_and_reap()?;
        Ok(())
    }

    /// The shutdown deadline includes the acknowledgement and the OS exit.
    pub async fn shutdown_graceful(&mut self) -> Result<()> {
        let result = with_timeout(self.shutdown_timeout, "shutdown", async {
            self.transport.send_frame(&JvmFrame::Shutdown).await?;
            if self.recv_reply().await? != JvmFrame::ShutdownAck {
                return Err(RhError::new(ErrorCode::Rpc, "expected JVM ShutdownAck"));
            }
            let status = self.child.wait_for_exit().await?;
            if !status.success() {
                return Err(RhError::new(
                    ErrorCode::Io,
                    format!("JVM shutdown failed ({status})"),
                ));
            }
            Ok(())
        })
        .await;
        self.check_result(result).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn real_worker_receives_heap_budget_after_extra_options() -> Result<()> {
        let config = JvmWorkerConfig {
            min_heap_mb: 32,
            max_heap_mb: 48,
            extra_jvm_args: vec!["-Xmx128m".into()],
            ..JvmWorkerConfig::default()
        };
        let mut worker = JvmWorkerProcess::spawn(&config).await?;
        let cmdline = std::fs::read(format!("/proc/{}/cmdline", worker.pid()))?;
        let args = String::from_utf8_lossy(&cmdline);
        let args: Vec<_> = args.split('\0').collect();
        assert_eq!(args[1..5], ["-Xmx128m", "-Xms32m", "-Xmx48m", "-cp"]);
        assert_eq!(args[6], WORKER_MAIN);
        worker.shutdown_graceful().await
    }

    #[tokio::test]
    async fn invalid_heap_fails_before_starting_java() {
        for (min_heap_mb, max_heap_mb) in [(64, 32), (0, 64), (0, 0)] {
            let config = JvmWorkerConfig {
                min_heap_mb,
                max_heap_mb,
                java_bin: "missing-java".into(),
                ..JvmWorkerConfig::default()
            };
            let error = JvmWorkerProcess::spawn(&config).await.err().unwrap();
            assert_eq!(error.code(), ErrorCode::Config);
        }
    }
}

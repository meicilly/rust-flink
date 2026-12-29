//! Real Python processes and the local allow-list of Rust handlers share the
//! same framing, registration, bundle and shutdown protocol.

use crate::{
    ControlRequest, ControlResponse, Frame, PythonConfigOptions, PythonEnvManager,
    PythonEnvironmentSpec, PythonUdfDescriptor, PythonWorkerTransport, WorkerChannel,
    FRAME_HEADER_LEN,
};
use async_trait::async_trait;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::BTreeMap,
    process::{Child, Command, ExitStatus, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{ChildStdin, ChildStdout},
    task::JoinHandle,
    time::sleep,
};

/// Async pipes with a synchronous last-resort reaper. Even if registration
/// fails, a request times out, or the runtime stops polling the driver, the
/// direct child is waited on before its working directory can be removed.
pub struct PythonProcessTransport {
    child: WorkerChild,
    stdin: Option<ChildStdin>,
    stdout: ChildStdout,
    eof: bool,
    environment: PythonEnvManager,
}

struct WorkerChild(Child);

impl Drop for WorkerChild {
    fn drop(&mut self) {
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

impl PythonProcessTransport {
    /// Start a worker for trusted Python functions. Serialized functions are
    /// unpickled by Python only. This process is not a sandbox.
    pub async fn spawn(options: &PythonConfigOptions) -> Result<Self> {
        let options = options.clone();
        let limit = options.max_frame_bytes;
        let environment = tokio::task::spawn_blocking(move || PythonEnvManager::prepare(&options))
            .await
            .map_err(|e| RhError::new(ErrorCode::Internal, e.to_string()))??;
        let spec = environment.spec();
        let mut child = WorkerChild(
            Command::new(&spec.executable)
                .args([
                    "-B",
                    "-u",
                    "-c",
                    concat!(
                        include_str!("fn_execution/arrow_ipc.py"),
                        "\n",
                        include_str!("fn_execution/worker.py")
                    ),
                ])
                .arg(limit.to_string())
                .current_dir(&spec.working_dir)
                .envs(&spec.env_vars)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .map_err(|e| {
                    RhError::new(
                        ErrorCode::Io,
                        format!(
                            "cannot launch Python executable {}: {e}",
                            spec.executable.display()
                        ),
                    )
                })?,
        );
        let stdin = ChildStdin::from_std(child.0.stdin.take().expect("piped stdin"))?;
        let stdout = ChildStdout::from_std(child.0.stdout.take().expect("piped stdout"))?;
        Ok(Self {
            child,
            stdin: Some(stdin),
            stdout,
            eof: false,
            environment,
        })
    }

    pub fn id(&self) -> u32 {
        self.child.0.id()
    }

    pub(crate) fn try_wait(&mut self) -> Result<Option<ExitStatus>> {
        Ok(self.child.0.try_wait()?)
    }

    // An EOF part way through a frame is reported as a decoding error by
    // WorkerChannel. Preserve the underlying disconnect for pool recovery.
    pub(crate) fn disconnected(&self) -> bool {
        self.eof
    }

    pub fn environment(&self) -> &PythonEnvironmentSpec {
        self.environment.spec()
    }
}

#[async_trait]
impl PythonWorkerTransport for PythonProcessTransport {
    async fn send_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        let stdin = self
            .stdin
            .as_mut()
            .ok_or_else(|| RhError::new(ErrorCode::State, "Python worker stdin closed"))?;
        stdin.write_all(bytes).await?;
        stdin.flush().await?;
        Ok(())
    }

    async fn recv_bytes(&mut self, buffer: &mut [u8]) -> Result<usize> {
        let n = self.stdout.read(buffer).await?;
        self.eof |= n == 0 && !buffer.is_empty();
        Ok(n)
    }

    async fn shutdown(&mut self) -> Result<()> {
        self.stdin.take();
        // Covered by the driver's exchange timeout, including Python atexit.
        loop {
            if let Some(status) = self.child.0.try_wait()? {
                if !status.success() {
                    return Err(RhError::new(
                        ErrorCode::Rpc,
                        format!("Python worker exited with {status}"),
                    ));
                }
                return self.environment.close();
            }
            sleep(Duration::from_millis(2)).await;
        }
    }
}

type Handler = Box<dyn Fn(&PythonUdfDescriptor, &[u8]) -> Result<Vec<Vec<u8>>> + Send + Sync>;

#[derive(Default)]
pub struct LocalMockPythonWorker {
    handlers: BTreeMap<String, Handler>,
    delay: Duration,
}

impl LocalMockPythonWorker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Handlers must be nonblocking. A table function can emit zero or many
    /// records for one input. The descriptor's name is its transform ID.
    pub fn register_handler<F>(&mut self, name: impl Into<String>, handler: F)
    where
        F: Fn(&PythonUdfDescriptor, &[u8]) -> Result<Vec<Vec<u8>>> + Send + Sync + 'static,
    {
        self.handlers.insert(name.into(), Box::new(handler));
    }

    /// Simulate slow execution without blocking the Tokio runtime.
    pub fn with_delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    pub fn spawn<T: PythonWorkerTransport>(
        self,
        transport: T,
        options: &PythonConfigOptions,
    ) -> JoinHandle<Result<()>> {
        tokio::spawn(self.run(WorkerChannel::new(transport, options)))
    }

    /// Each request, including a data element, gets one terminal response.
    /// Output elements precede that response, so neither peer has to buffer
    /// a whole bundle in the duplex stream.
    pub async fn run<T: PythonWorkerTransport>(self, mut channel: WorkerChannel<T>) -> Result<()> {
        let mut registered = BTreeMap::new();
        let mut active = None;
        let mut saw_last = false;
        while let Some(frame) = channel.recv().await? {
            let id = frame.id();
            let shutdown = matches!(
                frame,
                Frame::ControlRequest {
                    request: ControlRequest::Shutdown,
                    ..
                }
            );
            let mut response = match frame {
                Frame::ControlRequest { request, .. } => match request {
                    ControlRequest::RegisterUdf(udf) if active.is_none() => {
                        if self.handlers.contains_key(&udf.name) {
                            registered.insert(udf.name.clone(), udf);
                            ControlResponse::Ack
                        } else {
                            error(404, "no handler for registered UDF")
                        }
                    }
                    ControlRequest::StartBundle if active.is_none() && !registered.is_empty() => {
                        active = Some(id);
                        saw_last = false;
                        ControlResponse::Ack
                    }
                    ControlRequest::FinishBundle if active == Some(id) => {
                        active = None;
                        ControlResponse::BundleFinished
                    }
                    ControlRequest::Shutdown => ControlResponse::Ack,
                    _ => error(409, "invalid worker lifecycle transition"),
                },
                Frame::DataElement {
                    transform_id,
                    payload,
                    is_last_in_bundle,
                    ..
                } if active == Some(id) && !saw_last => {
                    saw_last = is_last_in_bundle;
                    if let Some(udf) = registered.get(&transform_id) {
                        if !self.delay.is_zero() {
                            // A timed-out runner drops its stream. Stop promptly even
                            // when the simulated delay is longer than the deadline.
                            tokio::select! {
                                _ = sleep(self.delay) => {}
                                next = channel.recv() => match next? {
                                    None => return Ok(()),
                                    Some(_) => return Err(RhError::new(ErrorCode::Rpc, "request before worker acknowledgement")),
                                }
                            }
                        }
                        let result = self.handlers[&transform_id](udf, &payload);
                        match result {
                            Ok(outputs) => {
                                emit(&mut channel, id, &transform_id, outputs, is_last_in_bundle)
                                    .await?
                            }
                            Err(e) => error(500, e.message),
                        }
                    } else {
                        error(404, "unregistered transform")
                    }
                }
                _ => error(400, "unexpected frame or bundle ID"),
            };
            // Preserve the worker code even when a traceback doesn't fit.
            // The error opcode and u32 code occupy five payload bytes.
            if let ControlResponse::Error { message, .. } = &mut response {
                let mut end = channel
                    .max_frame_bytes()
                    .saturating_sub(FRAME_HEADER_LEN + 5);
                if message.len() > end {
                    while !message.is_char_boundary(end) {
                        end -= 1;
                    }
                    message.truncate(end);
                }
            }
            channel
                .send(&Frame::ControlResponse {
                    instruction_id: id,
                    response,
                })
                .await?;
            if shutdown {
                channel.shutdown().await?;
                break;
            }
        }
        Ok(())
    }
}

fn error(code: u32, message: impl Into<String>) -> ControlResponse {
    ControlResponse::Error {
        code,
        message: message.into(),
    }
}

async fn emit<T: PythonWorkerTransport>(
    channel: &mut WorkerChannel<T>,
    bundle_id: u32,
    transform_id: &str,
    outputs: Vec<Vec<u8>>,
    last: bool,
) -> Result<ControlResponse> {
    let count = outputs.len();
    for (i, payload) in outputs.into_iter().enumerate() {
        let frame = Frame::DataElement {
            bundle_id,
            transform_id: transform_id.into(),
            payload,
            is_last_in_bundle: last && i + 1 == count,
        };
        if let Err(e) = channel.send(&frame).await {
            if e.code == ErrorCode::Serialization {
                return Ok(error(413, e.message));
            }
            return Err(e);
        }
    }
    Ok(ControlResponse::Ack)
}

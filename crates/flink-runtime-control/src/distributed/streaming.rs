//! A slot shares one source with one keyed consumer. All partitions, including
//! loopback, use the same framed, credit-limited TCP data path.
mod coordinator;
mod keyed;
mod shuffle;
mod transfer;

use super::{
    bounded, decode, encode, state_error, DistributedJobSpec, Leader, Server, TaskOutcome, Tasks,
};
pub(super) use coordinator::StreamingJob;
use flink_core::{AllocationID, ExecutionAttemptID, JavaHashCode};
use keyed::KeyedState;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::AbortHandle,
    time,
};
pub(super) use transfer::restore;
use transfer::Chunk;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamingWorkload {
    WordCount,
    KeyedState,
    KeyedWindow,
}

/// Sequence i is emitted by source i % parallelism. Its token ID is i % num_keys
/// and its event time is i, in units of one record per tick.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamingPipeline {
    pub workload: StreamingWorkload,
    pub record_count: u64,
    pub num_keys: u64,
    pub value_size_bytes: usize,
    pub checkpoint_interval_records: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shuffle_buffer_bytes: Option<usize>,
}

impl StreamingPipeline {
    pub fn validate(&self) -> Result<()> {
        if self.num_keys == 0
            || self.checkpoint_interval_records == 0
            || self.record_count > u64::MAX / 28
            || self.value_size_bytes > 16 * 1024 * 1024
            || self
                .shuffle_buffer_bytes
                .is_some_and(|n| !(28..=16 * 1024 * 1024).contains(&n))
        {
            return Err(RhError::new(ErrorCode::Config,
                "streaming_pipeline requires positive num_keys and checkpoint_interval_records, representable shuffle byte counts, value_size_bytes <= 16 MiB and a 28 B..16 MiB shuffle buffer"));
        }
        if self.sink_path.as_deref().is_some_and(|p| {
            p.trim().is_empty()
                || p.contains('\0')
                || (p.contains("://") && !p.starts_with("file:///"))
        }) {
            return Err(RhError::new(
                ErrorCode::Config,
                "expected a local streaming sink_path",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct StreamingStateConfig {
    pub local_dir: PathBuf,
    pub sync_wal: bool,
}

impl Default for StreamingStateConfig {
    fn default() -> Self {
        Self {
            local_dir: std::env::temp_dir().join("flink-state"),
            sync_wal: false,
        }
    }
}

/// Only data frames crossing a TaskManager boundary count towards shuffle bytes.
/// Credits, handshakes, barrier messages and local traffic are excluded.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamingSubtaskReport {
    pub subtask_index: u32,
    pub taskmanager_id: String,
    pub process_id: u32,
    pub records_in: u64,
    pub records_out: u64,
    pub shuffle_bytes_sent: u64,
    pub shuffle_bytes_received: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamingReport {
    pub records_in: u64,
    pub records_out: u64,
    pub shuffle_bytes_sent: u64,
    pub shuffle_bytes_received: u64,
    pub checkpoint_id: u64,
    pub checkpoint_state_bytes: u64,
    pub subtasks: Vec<StreamingSubtaskReport>,
}

fn partition(key: u64, width: u32) -> u32 {
    flink_core::murmur_hash((key as i64).java_hash_code()) as u32 % width
}

#[derive(Clone, Serialize, Deserialize)]
struct Route {
    address: SocketAddr,
    allocation: AllocationID,
    taskmanager_id: String,
}

struct Start {
    routes: Vec<Route>,
    limit: u64,
    restore: Vec<u8>,
}

enum Command {
    Barrier(u64),
    Advance(u64),
}

pub(super) struct StreamingTask {
    address: SocketAddr,
    start: Option<oneshot::Sender<Start>>,
    restore: Vec<u8>,
    commands: mpsc::Sender<Command>,
}

impl StreamingTask {
    pub(super) async fn deploy(
        tasks: &Tasks,
        spec: DistributedJobSpec,
        pipeline: StreamingPipeline,
        attempt: ExecutionAttemptID,
        master: Leader,
    ) -> Result<(Self, AbortHandle)> {
        pipeline.validate()?;
        let rpc = super::service(&tasks.rpc)?;
        let listener = TcpListener::bind((flink_rpc::RpcService::address(rpc.as_ref()), 0)).await?;
        let (start, ready) = oneshot::channel();
        let (commands, inbox) = mpsc::channel(4);
        let task = Self {
            address: listener.local_addr()?,
            start: Some(start),
            restore: Vec::new(),
            commands,
        };
        let job = spec.job_id;
        let mut source = Source {
            spec,
            pipeline,
            attempt,
            master,
            inbox,
            limit: 0,
            ready: false,
            metrics: StreamingSubtaskReport::default(),
        };
        let config = tasks.streaming_state.clone();
        let worker = tokio::spawn(async move {
            let Ok(start) = ready.await else { return };
            if let Err(error) = source.run(listener, start, config).await {
                source
                    .master
                    .notify(
                        "task_state_update",
                        &(job, attempt, TaskOutcome::Failed(error.to_string())),
                    )
                    .await;
            }
        });
        Ok((task, worker.abort_handle()))
    }

    fn command(&self, command: Command) -> Result<()> {
        self.commands
            .try_send(command)
            .map_err(|_| state_error("stream task unavailable"))
    }

    pub(super) fn trigger(&self, id: u64) -> Result<()> {
        self.command(Command::Barrier(id))
    }

    pub(super) fn register(server: &Server<'_, Tasks>) -> Result<()> {
        server.on("shuffle_address", |tasks, attempt| async move {
            tasks.with_stream(attempt, |stream| Ok(stream.address))
        })?;
        server.on_raw("restore_stream", |tasks, bytes| async move {
            let (chunk, data) = Chunk::parse(&bytes)?;
            tasks.with_stream(chunk.attempt, |stream| {
                if stream.start.is_none() {
                    return Err(state_error("stream already started"));
                }
                chunk.append(&mut stream.restore, data)
            })?;
            Ok(Vec::new())
        })?;
        server.on(
            "start_stream",
            |tasks, (attempt, routes, limit)| async move {
                tasks.with_stream(attempt, |stream| {
                    stream
                        .start
                        .take()
                        .ok_or_else(|| state_error("stream already started"))?
                        .send(Start {
                            routes,
                            limit,
                            restore: std::mem::take(&mut stream.restore),
                        })
                        .map_err(|_| state_error("stream deployment canceled"))
                })
            },
        )?;
        server.on("advance_stream", |tasks, (attempt, limit)| async move {
            tasks.with_stream(attempt, |stream| stream.command(Command::Advance(limit)))
        })
    }
}

impl Tasks {
    fn with_stream<T>(
        &self,
        attempt: ExecutionAttemptID,
        f: impl FnOnce(&mut StreamingTask) -> Result<T>,
    ) -> Result<T> {
        let mut running = self.running.lock().unwrap();
        let stream = running
            .get_mut(&attempt)
            .and_then(|t| t.stream.as_mut())
            .ok_or_else(|| state_error("unknown stream attempt"))?;
        f(stream)
    }
}

struct Source {
    spec: DistributedJobSpec,
    pipeline: StreamingPipeline,
    attempt: ExecutionAttemptID,
    master: Leader,
    inbox: mpsc::Receiver<Command>,
    limit: u64,
    ready: bool,
    metrics: StreamingSubtaskReport,
}

impl Source {
    async fn run(
        &mut self,
        listener: TcpListener,
        start: Start,
        config: StreamingStateConfig,
    ) -> Result<()> {
        let index = self.attempt.execution_vertex_id.subtask_index.0;
        let width = self.spec.parallelism;
        if start.routes.len() != width as usize || start.limit > self.pipeline.record_count {
            return Err(state_error("invalid stream deployment"));
        }
        let restored = if start.restore.is_empty() {
            None
        } else {
            let (metrics, image) = transfer::unpack(&start.restore)?;
            if metrics.subtask_index != index
                || metrics.records_out > quota(start.limit, index, width)
            {
                return Err(state_error("incompatible stream cursor"));
            }
            self.metrics = metrics;
            Some(image)
        };
        self.metrics.subtask_index = index;
        self.metrics
            .taskmanager_id
            .clone_from(&start.routes[index as usize].taskmanager_id);
        self.metrics.process_id = std::process::id();
        self.limit = start.limit;
        let state = Arc::new(Mutex::new(KeyedState::new(
            &self.pipeline,
            index,
            width,
            &config,
            self.spec.job_id,
            restored,
        )?));
        drop(start.restore);
        let buffer = self.pipeline.shuffle_buffer_bytes.unwrap_or(32 * 1024);
        let (mut outputs, mut inputs) =
            bounded(shuffle::connect(listener, start.routes, index, buffer)).await?;
        loop {
            // Source and consumer must drain concurrently, including when the
            // only available credit is on this slot's own loopback connection.
            let (id, (aligned, records, bytes)) =
                tokio::try_join!(self.produce(&mut outputs), inputs.receive(state.clone()))?;
            if aligned != id {
                return Err(state_error("stream barrier mismatch"));
            }
            self.metrics.records_in += records;
            self.metrics.shuffle_bytes_received += bytes;
            let final_output = self.ready && self.limit == self.pipeline.record_count;
            let snapshot = state.clone();
            let (image, output) = tokio::task::spawn_blocking(move || {
                let mut state = snapshot.lock().unwrap();
                let image = state.snapshot()?;
                let output = final_output.then(|| state.output()).transpose()?;
                Ok::<_, RhError>((image, output))
            })
            .await
            .map_err(|e| state_error(e.to_string()))??;
            transfer::acknowledge(self, id, image, output).await?;
        }
    }

    async fn produce(&mut self, outputs: &mut shuffle::Outputs) -> Result<u64> {
        let width = self.spec.parallelism;
        let index = self.metrics.subtask_index;
        let delay = Duration::from_millis(self.spec.step_delay_ms);
        loop {
            let command = if self.metrics.records_out == quota(self.limit, index, width) {
                if !self.ready {
                    self.ready = true;
                    self.master
                        .call::<()>(
                            "stream_ready",
                            &(self.spec.job_id, self.attempt, self.limit),
                        )
                        .await?;
                }
                self.inbox.recv().await
            } else if let Ok(command) = self.inbox.try_recv() {
                Some(command)
            } else {
                let seq = self.metrics.records_out * u64::from(width) + u64::from(index);
                let key = seq % self.pipeline.num_keys;
                self.metrics.shuffle_bytes_sent +=
                    outputs.send(partition(key, width), key, seq).await?;
                self.metrics.records_out += 1;
                if delay.is_zero() {
                    continue;
                }
                tokio::select! {
                    cmd = self.inbox.recv() => cmd,
                    _ = time::sleep(delay) => continue,
                }
            };
            match command {
                Some(Command::Barrier(id)) => {
                    outputs.barrier(id).await?;
                    return Ok(id);
                }
                Some(Command::Advance(limit)) if self.ready && limit > self.limit => {
                    self.ready = false;
                    self.limit = limit;
                }
                _ => return Err(state_error("unexpected stream command")),
            }
        }
    }
}

fn quota(limit: u64, index: u32, width: u32) -> u64 {
    limit
        .saturating_sub(u64::from(index))
        .div_ceil(u64::from(width))
}

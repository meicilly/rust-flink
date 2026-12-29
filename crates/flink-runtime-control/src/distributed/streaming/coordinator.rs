//! A record boundary is reached only after every source has emitted its
//! own strided prefix. Manual barriers can cut between those boundaries.
//! The coordinator publishes exactly the source offsets and keyed images
//! acknowledged after all input channels align at that barrier.
use super::{
    bounded, decode, encode, keyed::KeyedOutput, state_error, transfer, Chunk, Route,
    StreamingPipeline, StreamingReport,
};
use crate::{
    distributed::{Job, Jobs, Server, Snapshot},
    CompletedCheckpoint, DefaultCheckpointCoordinator, ExecutionGraph, ExecutionState, JobStatus,
};
use flink_core::{ExecutionAttemptID, JobID, SubtaskIndex};
use flink_state::StreamStateHandle;
use rh_common_error::{Result, RhError};
use rh_common_fs::{FsPath, LocalFileSystem};
use serde::Serialize;
use std::{
    collections::{HashMap, HashSet},
    io::{BufWriter, Write},
    path::PathBuf,
    sync::Arc,
};
use tokio::sync::{Mutex, OwnedMutexGuard};

pub(in crate::distributed) struct StreamingJob {
    pipeline: StreamingPipeline,
    limit: u64,
    pub(in crate::distributed) retrying: bool,
    ready: HashSet<ExecutionAttemptID>,
    // The automatic trigger runs outside the client mailbox, so it must
    // serialize with REST and timer triggers on the same job.
    gate: Arc<Mutex<()>>,
    chunks: HashMap<ExecutionAttemptID, (u64, Vec<u8>)>,
    results: HashMap<u32, KeyedOutput>,
}

impl StreamingJob {
    pub(in crate::distributed) fn new(pipeline: StreamingPipeline) -> Self {
        Self {
            pipeline,
            limit: 0,
            retrying: false,
            ready: HashSet::new(),
            gate: Arc::default(),
            chunks: HashMap::new(),
            results: HashMap::new(),
        }
    }

    pub(in crate::distributed) fn task_information(&self) -> Result<Vec<u8>> {
        // The final sink is merged and atomically published by the JobMaster.
        let mut pipeline = self.pipeline.clone();
        pipeline.sink_path = None;
        encode(&pipeline)
    }

    fn advance(&mut self, from: u64) {
        self.ready.clear();
        self.results.clear();
        self.chunks.clear();
        self.limit = from
            .saturating_add(self.pipeline.checkpoint_interval_records)
            .min(self.pipeline.record_count);
    }

    pub(in crate::distributed) fn register(server: &Server<'_, Jobs>) -> Result<()> {
        server.on_raw("stream_snapshot", |jobs, bytes| async move {
            let (chunk, data) = Chunk::parse(&bytes)?;
            jobs.lookup(chunk.job).await?.stream_ack(chunk, data)?;
            Ok(Vec::new())
        })?;
        server.on(
            "stream_ready",
            |jobs, (id, attempt, limit): (JobID, ExecutionAttemptID, u64)| async move {
                let mut job = jobs.lookup(id).await?;
                if !job.deployed.contains_key(&attempt) || job.graph.status() != JobStatus::Running
                {
                    return Ok(());
                }
                let width = job.spec.parallelism as usize;
                let stream = job
                    .stream
                    .as_mut()
                    .ok_or_else(|| state_error("unexpected stream ready"))?;
                if stream.limit == limit
                    && stream.ready.insert(attempt)
                    && stream.ready.len() == width
                {
                    let coordinator = job.coordinator()?;
                    let jobs = jobs.clone();
                    // This mailbox must remain available for all incoming ACKs.
                    tokio::spawn(async move {
                        jobs.automatic_checkpoint(id, coordinator).await;
                    });
                }
                Ok(())
            },
        )
    }

    fn merge(&mut self, report: &StreamingReport) -> Result<()> {
        let mut merged = KeyedOutput::default();
        for (_, mut result) in self.results.drain() {
            merged.counts.append(&mut result.counts);
            for (start, mut counts) in result.windows {
                merged.windows.entry(start).or_default().append(&mut counts);
            }
        }
        let total_count = merged
            .counts
            .values()
            .try_fold(0_u64, |a, &b| a.checked_add(b))
            .ok_or_else(|| state_error("stream count overflow"))?;
        let unique_keys = merged.counts.len() as u64;
        if report.records_out != self.pipeline.record_count
            || total_count != report.records_out
            || unique_keys != self.pipeline.record_count.min(self.pipeline.num_keys)
        {
            return Err(state_error("incomplete stream sink"));
        }
        if let Some(path) = &self.pipeline.sink_path {
            let mut target = PathBuf::from(path.strip_prefix("file://").unwrap_or(path));
            if target.is_dir() || path.ends_with('/') {
                target.push("sink.out");
            }
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let sink = Sink {
                workload: self.pipeline.workload,
                total_records: report.records_in,
                unique_keys,
                total_count,
                report,
                merged,
            };
            LocalFileSystem.write_atomically(&FsPath::new(target), |writer| {
                let mut writer = BufWriter::new(writer);
                serde_json::to_writer(&mut writer, &sink)
                    .map_err(crate::distributed::serialization)?;
                Ok(writer.flush()?)
            })?;
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct Sink<'a> {
    workload: super::StreamingWorkload,
    total_records: u64,
    unique_keys: u64,
    total_count: u64,
    #[serde(flatten)]
    report: &'a StreamingReport,
    #[serde(flatten)]
    merged: KeyedOutput,
}

impl Job {
    pub(in crate::distributed) fn archive_stream(&mut self) -> Result<()> {
        if self.stream.take().is_none() {
            return Ok(());
        }
        // Terminal jobs stay queryable for the lifetime of a session. Retain
        // the durable pointer and statistics without pinning the full images.
        self.initial_savepoint = None;
        if let Some(latest) = self.store.latest_checkpoint() {
            if matches!(latest.metadata_handle, StreamStateHandle::File { .. }) {
                self.archived_checkpoint = Some(latest.as_ref().into());
                self.store = Arc::new(crate::StandaloneCompletedCheckpointStore::new(1)?);
            }
        }
        Ok(())
    }

    pub(in crate::distributed) async fn recover_barrier(
        &mut self,
        coordinator: &Arc<DefaultCheckpointCoordinator>,
        error: &RhError,
    ) -> Result<()> {
        // Trigger RPCs can reach just a subset of the sources. Tear down the
        // whole epoch so no channel waits forever for a missing marker.
        if self.stream.is_some()
            && self
                .coordinator
                .as_ref()
                .is_some_and(|c| Arc::ptr_eq(c, coordinator))
        {
            if let Some(&attempt) = self.deployed.keys().next() {
                self.recover(
                    vec![attempt],
                    None,
                    RhError::new(error.code(), &error.message),
                )
                .await?;
            }
        }
        Ok(())
    }

    pub(in crate::distributed) fn stream_report(
        &self,
        saved: &CompletedCheckpoint,
    ) -> Result<StreamingReport> {
        let states = saved
            .operator_states
            .get(&self.operator)
            .filter(|states| states.len() == self.spec.parallelism as usize)
            .ok_or_else(|| state_error("incompatible stream checkpoint parallelism"))?;
        let mut report = StreamingReport {
            checkpoint_id: saved.checkpoint_id,
            ..Default::default()
        };
        for index in 0..self.spec.parallelism {
            let Some(StreamStateHandle::Inline(bytes)) = states
                .get(&SubtaskIndex(index))
                .and_then(|s| s.managed_operator_state.first())
                .map(|s| &s.delegate)
            else {
                return Err(state_error("missing stream checkpoint"));
            };
            let (metrics, _) = transfer::unpack(bytes)?;
            if metrics.subtask_index != index {
                return Err(state_error("wrong checkpoint subtask"));
            }
            report.records_in += metrics.records_in;
            report.records_out += metrics.records_out;
            report.shuffle_bytes_sent += metrics.shuffle_bytes_sent;
            report.shuffle_bytes_received += metrics.shuffle_bytes_received;
            report.checkpoint_state_bytes += bytes.len() as u64;
            report.subtasks.push(metrics);
        }
        if report.records_in != report.records_out
            || report.shuffle_bytes_sent != report.shuffle_bytes_received
        {
            return Err(state_error("unaligned stream checkpoint"));
        }
        Ok(report)
    }

    pub(in crate::distributed) async fn start_stream(
        &mut self,
        latest: Option<&CompletedCheckpoint>,
    ) -> Result<()> {
        let restored = latest
            .map(|c| self.stream_report(c))
            .transpose()?
            .unwrap_or_default();
        let mut deployed: Vec<_> = self.deployed.iter().collect();
        deployed.sort_by_key(|(a, _)| a.execution_vertex_id.subtask_index.0);
        let mut routes = Vec::with_capacity(deployed.len());
        for (attempt, gateway) in &deployed {
            let address =
                decode(&bounded(gateway.inner.call("shuffle_address", encode(attempt)?)).await?)?;
            routes.push(Route {
                address,
                allocation: gateway.slot.allocation_id,
                taskmanager_id: gateway.slot.resource_id.resource_id.clone(),
            });
        }
        let stream = self.stream.as_mut().unwrap();
        if restored.records_out > stream.pipeline.record_count {
            return Err(state_error("checkpoint exceeds requested record_count"));
        }
        // A manual cut may have uneven source offsets. Use the largest
        // emitted sequence to avoid moving any source behind its cursor.
        let prefix = restored
            .subtasks
            .iter()
            .filter_map(|s| {
                s.records_out
                    .checked_sub(1)
                    .map(|n| n * u64::from(self.spec.parallelism) + u64::from(s.subtask_index) + 1)
            })
            .max()
            .unwrap_or_default();
        if prefix > stream.pipeline.record_count {
            return Err(state_error("checkpoint exceeds requested source range"));
        }
        stream.advance(prefix);
        self.report.streaming = Some(restored);
        for (attempt, gateway) in deployed {
            gateway
                .send("start_stream", &(attempt, &routes, stream.limit))
                .await?;
        }
        Ok(())
    }

    fn stream_ack(&mut self, chunk: Chunk, data: &[u8]) -> Result<()> {
        if self.graph.status() != JobStatus::Running || !self.deployed.contains_key(&chunk.attempt)
        {
            return Ok(());
        }
        let stream = self
            .stream
            .as_mut()
            .ok_or_else(|| state_error("unexpected stream snapshot"))?;
        let (id, buffer) = stream.chunks.entry(chunk.attempt).or_default();
        if chunk.offset == 0 {
            *id = chunk.checkpoint_id;
            buffer.clear();
        }
        if *id != chunk.checkpoint_id {
            return Err(state_error("stale stream checkpoint chunk"));
        }
        chunk.append(buffer, data)?;
        if !chunk.last {
            return Ok(());
        }
        let mut state = std::mem::take(buffer);
        let index = chunk.attempt.execution_vertex_id.subtask_index.0;
        if chunk.output_len > 0 {
            let end = state
                .len()
                .checked_sub(chunk.output_len)
                .ok_or_else(|| state_error("invalid stream output length"))?;
            stream.results.insert(index, decode(&state[end..])?);
            state.truncate(end);
        }
        self.acknowledge(Snapshot {
            job_id: chunk.job,
            attempt: chunk.attempt,
            checkpoint_id: chunk.checkpoint_id,
            state,
        })
    }

    async fn advance_stream(&mut self) -> Result<()> {
        let stream = self.stream.as_mut().unwrap();
        let report = self.report.streaming.as_ref().unwrap();
        if report.records_out != stream.limit {
            return Err(state_error("stream boundary mismatch"));
        }
        if stream.limit < stream.pipeline.record_count {
            stream.advance(stream.limit);
            for (attempt, gateway) in &self.deployed {
                gateway
                    .send("advance_stream", &(attempt, stream.limit))
                    .await?;
            }
            return Ok(());
        }
        stream.merge(report)?;
        for &attempt in self.deployed.keys() {
            let index = attempt.execution_vertex_id.subtask_index.0;
            self.report
                .outputs
                .insert(index, report.subtasks[index as usize].records_in);
            self.graph.update_state(attempt, ExecutionState::Finished)?;
        }
        self.finish().await
    }
}

impl Jobs {
    pub(in crate::distributed) async fn stream_guard(
        &self,
        id: JobID,
    ) -> Result<Option<OwnedMutexGuard<()>>> {
        let gate = self
            .lookup(id)
            .await?
            .stream
            .as_ref()
            .map(|s| s.gate.clone());
        Ok(match gate {
            Some(gate) => Some(gate.lock_owned().await),
            None => None,
        })
    }

    async fn automatic_checkpoint(&self, id: JobID, expected: Arc<DefaultCheckpointCoordinator>) {
        let Ok(_guard) = self.stream_guard(id).await else {
            return;
        };
        let current = |job: &Job| {
            job.coordinator
                .as_ref()
                .is_some_and(|c| Arc::ptr_eq(c, &expected))
        };
        if !self.lookup(id).await.is_ok_and(|job| current(&job)) {
            return;
        }
        let completed = self.checkpoint(id).await;
        let Ok(mut job) = self.lookup(id).await else {
            return;
        };
        if !current(&job) {
            return;
        }
        let result = match completed {
            Ok(_) => job.advance_stream().await,
            Err(error) => Err(error),
        };
        if let Err(error) = result {
            job.graph.fail_job(error, 0);
            let _ = job.finish().await;
        }
    }
}

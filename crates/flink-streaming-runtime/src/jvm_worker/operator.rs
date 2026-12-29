//! Worker-local checkpoints and Rust keyed state have separate owners. A task
//! snapshots its state store alongside the opaque bytes returned by the JVM.
use super::{
    transport::with_timeout, JvmFrame, JvmOperatorMetadata, JvmRecord, JvmWorkerConfig,
    JvmWorkerProcess,
};
use bytes::Bytes;
use flink_core::{BytesSerializer, ValueState, ValueStateDescriptor};
use flink_state::KeyedStateBackend;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{collections::BTreeMap, sync::Arc};

pub trait JvmStateStore {
    fn get(&mut self, state_name: &str, key: &[u8]) -> Result<Option<Vec<u8>>>;
    fn put(&mut self, state_name: &str, key: &[u8], value: &[u8]) -> Result<()>;
    fn clear(&mut self, state_name: &str, key: &[u8]) -> Result<()>;
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InMemoryJvmStateStore {
    entries: BTreeMap<(String, Vec<u8>), Vec<u8>>,
}

impl InMemoryJvmStateStore {
    pub fn snapshot(&self) -> Result<Vec<u8>> {
        // A sequence preserves binary keys and deterministic BTreeMap order.
        serde_json::to_vec(&self.entries.iter().collect::<Vec<_>>())
            .map_err(|e| RhError::new(ErrorCode::Checkpoint, e.to_string()))
    }

    pub fn restore(&mut self, snapshot: &[u8]) -> Result<()> {
        let entries: Vec<_> = serde_json::from_slice(snapshot)
            .map_err(|e| RhError::new(ErrorCode::Checkpoint, e.to_string()))?;
        self.entries = entries.into_iter().collect();
        Ok(())
    }
}

impl JvmStateStore for InMemoryJvmStateStore {
    fn get(&mut self, state_name: &str, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self
            .entries
            .get(&(state_name.into(), key.to_vec()))
            .cloned())
    }

    fn put(&mut self, state_name: &str, key: &[u8], value: &[u8]) -> Result<()> {
        self.entries
            .insert((state_name.into(), key.to_vec()), value.to_vec());
        Ok(())
    }

    fn clear(&mut self, state_name: &str, key: &[u8]) -> Result<()> {
        self.entries.remove(&(state_name.into(), key.to_vec()));
        Ok(())
    }
}

/// Bind a task's existing keyed backend. The task supplies its wire key decoder.
/// WorkerRuntimeContext already serialized the values, so keep them opaque.
pub struct FlinkJvmStateStore<'a, B, K> {
    backend: &'a mut B,
    decode_key: fn(&[u8]) -> Result<K>,
    handles: BTreeMap<String, Arc<dyn ValueState<Bytes>>>,
}

impl<'a, B: KeyedStateBackend<K>, K> FlinkJvmStateStore<'a, B, K> {
    pub fn new(backend: &'a mut B, decode_key: fn(&[u8]) -> Result<K>) -> Self {
        Self {
            backend,
            decode_key,
            handles: BTreeMap::new(),
        }
    }

    fn state(&mut self, name: &str, key: &[u8]) -> Result<&dyn ValueState<Bytes>> {
        self.backend.set_current_key((self.decode_key)(key)?)?;
        let handle: &Arc<dyn ValueState<Bytes>> = match self.handles.entry(name.into()) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let descriptor = ValueStateDescriptor::new(name, Arc::new(BytesSerializer));
                let state = self.backend.get_value_state(
                    Bytes::new(),
                    Arc::new(BytesSerializer),
                    &descriptor,
                )?;
                entry.insert(state)
            }
        };
        Ok(handle.as_ref())
    }
}

impl<B: KeyedStateBackend<K>, K> JvmStateStore for FlinkJvmStateStore<'_, B, K> {
    fn get(&mut self, name: &str, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.state(name, key)?.value()?.map(|value| value.to_vec()))
    }

    fn put(&mut self, name: &str, key: &[u8], value: &[u8]) -> Result<()> {
        self.state(name, key)?.update(Bytes::copy_from_slice(value))
    }

    fn clear(&mut self, name: &str, key: &[u8]) -> Result<()> {
        self.state(name, key)?.clear()
    }
}

pub struct JvmWorkerOperator {
    config: JvmWorkerConfig,
    metadata: JvmOperatorMetadata,
    process: Option<JvmWorkerProcess>,
}

impl JvmWorkerOperator {
    pub fn new(config: JvmWorkerConfig, metadata: JvmOperatorMetadata) -> Self {
        Self {
            config,
            metadata,
            process: None,
        }
    }

    pub fn is_started(&self) -> bool {
        self.process.is_some()
    }

    pub fn worker_pid(&self) -> Option<u32> {
        self.process.as_ref().map(JvmWorkerProcess::pid)
    }

    pub async fn start(&mut self) -> Result<()> {
        self.process = Some(self.take_or_start().await?);
        Ok(())
    }

    async fn take_or_start(&mut self) -> Result<JvmWorkerProcess> {
        if let Some(mut process) = self.process.take() {
            if process.is_alive() {
                return Ok(process);
            }
            return process
                .check_result(Err(RhError::new(
                    ErrorCode::Io,
                    "worker exited between requests",
                )))
                .await;
        }
        let mut process = JvmWorkerProcess::spawn(&self.config).await?;
        let init = JvmFrame::InitOperator(self.metadata.clone());
        let result = with_timeout(self.config.request_timeout, "initialization", async {
            process.transport_mut().send_frame(&init).await?;
            match process.recv_reply().await? {
                JvmFrame::InitAck(ack) if ack.ok => Ok(()),
                _ => Err(RhError::new(
                    ErrorCode::Rpc,
                    "expected successful JVM InitAck",
                )),
            }
        })
        .await;
        process.check_result(result).await?;
        Ok(process)
    }

    // Only put a process back after the complete reply. Cancellation, a backend
    // failure or a partial frame must never leave a reusable half-finished RPC.
    async fn request<T>(
        &mut self,
        operation: &'static str,
        exchange: impl AsyncFnOnce(&mut JvmWorkerProcess) -> Result<T>,
    ) -> Result<T> {
        let mut process = self.take_or_start().await?;
        let result = with_timeout(
            self.config.request_timeout,
            operation,
            exchange(&mut process),
        )
        .await;
        let output = process.check_result(result).await?;
        self.process = Some(process);
        Ok(output)
    }

    pub async fn process_batch<S: JvmStateStore + ?Sized>(
        &mut self,
        batch: &[JvmRecord],
        state_store: &mut S,
    ) -> Result<Vec<JvmRecord>> {
        self.batch(batch, false, state_store).await
    }

    pub async fn process_broadcast_batch<S: JvmStateStore + ?Sized>(
        &mut self,
        batch: &[JvmRecord],
        state_store: &mut S,
    ) -> Result<Vec<JvmRecord>> {
        self.batch(batch, true, state_store).await
    }

    async fn batch<S: JvmStateStore + ?Sized>(
        &mut self,
        batch: &[JvmRecord],
        broadcast: bool,
        state_store: &mut S,
    ) -> Result<Vec<JvmRecord>> {
        self.request("batch", async |process| {
            process.transport_mut().send_batch(batch, broadcast).await?;
            batch_result(process, state_store).await
        })
        .await
    }

    /// Both frontiers are inclusive. Timer callbacks can read and update the
    /// same keyed store as processElement, and collect main and side outputs.
    pub async fn advance_time<S: JvmStateStore + ?Sized>(
        &mut self,
        watermark_ms: i64,
        processing_time_ms: i64,
        state_store: &mut S,
    ) -> Result<Vec<JvmRecord>> {
        self.request("advance time", async |process| {
            process
                .transport_mut()
                .send_frame(&JvmFrame::AdvanceTime {
                    current_watermark: watermark_ms,
                    current_processing_time: processing_time_ms,
                })
                .await?;
            batch_result(process, state_store).await
        })
        .await
    }

    pub async fn checkpoint_barrier(
        &mut self,
        checkpoint_id: i64,
        timestamp: i64,
    ) -> Result<Vec<u8>> {
        self.snapshot(checkpoint_id, timestamp, None::<&mut InMemoryJvmStateStore>)
            .await
    }

    /// Snapshot the caller's keyed store after this completes so it includes
    /// all callbacks made while the worker was taking its opaque snapshot.
    pub async fn snapshot_checkpoint<S: JvmStateStore + ?Sized>(
        &mut self,
        checkpoint_id: i64,
        timestamp: i64,
        state_store: &mut S,
    ) -> Result<Vec<u8>> {
        self.snapshot(checkpoint_id, timestamp, Some(state_store))
            .await
    }

    async fn snapshot<S: JvmStateStore + ?Sized>(
        &mut self,
        checkpoint_id: i64,
        timestamp: i64,
        state_store: Option<&mut S>,
    ) -> Result<Vec<u8>> {
        self.request("checkpoint", async |process| {
            process
                .transport_mut()
                .send_frame(&JvmFrame::CheckpointBarrier {
                    checkpoint_id,
                    timestamp,
                })
                .await?;
            match reply(process, state_store).await? {
                JvmFrame::CheckpointAck {
                    checkpoint_id: id,
                    state_bytes,
                } if id == checkpoint_id => Ok(state_bytes),
                _ => Err(RhError::new(
                    ErrorCode::Checkpoint,
                    format!("expected CheckpointAck for {checkpoint_id}"),
                )),
            }
        })
        .await
    }

    pub async fn restore_checkpoint(
        &mut self,
        checkpoint_id: i64,
        state_bytes: &[u8],
    ) -> Result<()> {
        self.restore(
            checkpoint_id,
            state_bytes,
            None::<&mut InMemoryJvmStateStore>,
        )
        .await
    }

    pub async fn restore_checkpoint_with_state<S: JvmStateStore + ?Sized>(
        &mut self,
        checkpoint_id: i64,
        state_bytes: &[u8],
        state_store: &mut S,
    ) -> Result<()> {
        self.restore(checkpoint_id, state_bytes, Some(state_store))
            .await
    }

    async fn restore<S: JvmStateStore + ?Sized>(
        &mut self,
        checkpoint_id: i64,
        state_bytes: &[u8],
        state_store: Option<&mut S>,
    ) -> Result<()> {
        self.request("restore", async |process| {
            process
                .transport_mut()
                .send_restore(checkpoint_id, state_bytes)
                .await?;
            match reply(process, state_store).await? {
                JvmFrame::RestoreAck { checkpoint_id: id } if id == checkpoint_id => Ok(()),
                _ => Err(RhError::new(
                    ErrorCode::Checkpoint,
                    format!("expected RestoreAck for {checkpoint_id}"),
                )),
            }
        })
        .await
    }

    pub async fn shutdown(&mut self) -> Result<()> {
        if let Some(mut process) = self.process.take() {
            process.shutdown_graceful().await?;
        }
        Ok(())
    }
}

async fn batch_result<S: JvmStateStore + ?Sized>(
    process: &mut JvmWorkerProcess,
    state_store: &mut S,
) -> Result<Vec<JvmRecord>> {
    match reply(process, Some(state_store)).await? {
        JvmFrame::BatchResult(records) => Ok(records),
        _ => Err(RhError::new(ErrorCode::Rpc, "unexpected JVM batch reply")),
    }
}

// Every nested exchange runs under the outer request deadline. Never consume
// another frame until the corresponding state response has been written.
async fn reply<S: JvmStateStore + ?Sized>(
    process: &mut JvmWorkerProcess,
    store: Option<&mut S>,
) -> Result<JvmFrame> {
    let Some(store) = store else {
        return process.recv_reply().await;
    };
    loop {
        let response = match process.recv_reply().await? {
            JvmFrame::StateGet { state_name, key } => {
                JvmFrame::StateValue(store.get(&state_name, &key)?)
            }
            JvmFrame::StatePut {
                state_name,
                key,
                value,
            } => {
                store.put(&state_name, &key, &value)?;
                JvmFrame::StateAck
            }
            JvmFrame::StateClear { state_name, key } => {
                store.clear(&state_name, &key)?;
                JvmFrame::StateAck
            }
            frame => return Ok(frame),
        };
        process.transport_mut().send_frame(&response).await?;
    }
}

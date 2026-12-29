//! Each local subtask owns a managed MapState. Its entries are addressed by
//! complete ordered SQL keys (including the window when applicable). The plan
//! and progress are checkpointed with the map in the same backend image.

use bytes::Bytes;
use flink_core::{
    BytesSerializer, IntSerializer, KeyGroupRange, MapState, MapStateDescriptor, OperatorID,
    Serializer, StateFuture, ValueState, ValueStateDescriptor,
};
use flink_state::{
    storage::KeyedStore, CheckpointBarrier, CheckpointListener, CheckpointStreamFactory,
    CheckpointedStateScope, HashMapKeyedStateBackend, HashMapStateBackend, KeyGroupsStateHandle,
    KeyedBackendParameters, KeyedStateBackend, MemoryManager, OperatorSubtaskState,
    SnapshotStrategy, StateBackend,
};
use flink_streaming_runtime::{MemoryCheckpointStreamFactory, Output, StreamOperator};
use flink_table_common::RowData;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::Serialize;
use std::{io::Write, sync::Arc};

pub(crate) struct TableState<T> {
    backend: HashMapKeyedStateBackend<i32>,
    plan: Bytes,
    serializer: Serializer<T>,
    pub entries: Arc<dyn MapState<Bytes, T>>,
    pub progress: Arc<dyn ValueState<Bytes>>,
}

impl<T: Send + Sync + 'static> TableState<T> {
    pub fn new(id: OperatorID, plan: impl Serialize, serializer: Serializer<T>) -> Result<Self> {
        let plan = serde_json::to_vec(&plan)
            .map_err(|e| RhError::new(ErrorCode::Config, e.to_string()))?;
        Self::open(id, plan.into(), serializer, None)
    }

    pub fn restored(&self, id: OperatorID, state: Option<OperatorSubtaskState>) -> Result<Self> {
        Self::open(id, self.plan.clone(), self.serializer.clone(), state)
    }

    fn open(
        id: OperatorID,
        plan: Bytes,
        serializer: Serializer<T>,
        state: Option<OperatorSubtaskState>,
    ) -> Result<Self> {
        let handles = state.unwrap_or_default().managed_keyed_state;
        let restoring = !handles.is_empty();
        let mut backend =
            HashMapStateBackend::default().create_keyed_state_backend(KeyedBackendParameters {
                operator_id: id,
                key_group_range: KeyGroupRange::new(0, 0)?,
                max_parallelism: 1,
                key_serializer: Arc::new(IntSerializer),
                memory_manager: Arc::new(MemoryManager::new(0)),
                restore_handles: handles,
            })?;
        backend.set_current_key(0)?;
        let namespace = Arc::new(IntSerializer);
        let bytes = Arc::new(BytesSerializer);
        let config = backend.get_value_state(
            0,
            namespace.clone(),
            &ValueStateDescriptor::new("table.plan", bytes.clone()),
        )?;
        if restoring {
            if config.value()?.as_ref() != Some(&plan) {
                return Err(RhError::new(
                    ErrorCode::Checkpoint,
                    "incompatible table operator or plan",
                ));
            }
        } else {
            config.update(plan.clone())?;
        }
        let progress = backend.get_value_state(
            0,
            namespace.clone(),
            &ValueStateDescriptor::new("table.progress", bytes.clone()),
        )?;
        let entries = backend.get_map_state(
            0,
            namespace,
            &MapStateDescriptor::new("table.rows", bytes, serializer.clone()),
        )?;
        Ok(Self {
            backend,
            plan,
            serializer,
            entries,
            progress,
        })
    }

    pub(crate) fn freeze(&mut self, checkpoint_id: u64) -> Result<KeyedStore> {
        self.backend.sync_prepare_resources(checkpoint_id)
    }

    /// Keep large per-group collections in independent backend cells. The
    /// namespace is the same composite key used to address the accumulator.
    pub fn scoped_map<V: Send + Sync + 'static>(
        &mut self,
        key: &Bytes,
        descriptor: &MapStateDescriptor<Bytes, V>,
    ) -> Result<Arc<dyn MapState<Bytes, V>>> {
        self.backend
            .get_map_state(key.clone(), Arc::new(BytesSerializer), descriptor)
    }
}

// Use the backend's own indexed, checksummed representation for both inline
// checkpoints and runtime-provided storage. Only the frozen store crosses the
// barrier, so subsequent records cannot affect an in-flight checkpoint.
fn write_snapshot(
    store: KeyedStore,
    storage: &dyn CheckpointStreamFactory,
) -> Result<OperatorSubtaskState> {
    let (data, offsets) = store.encode()?;
    let mut stream =
        storage.create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)?;
    stream.write_all(&data)?;
    let delegate = stream
        .close_and_get_handle()?
        .ok_or_else(|| RhError::new(ErrorCode::Checkpoint, "missing table checkpoint"))?;
    let handle = KeyGroupsStateHandle {
        range: KeyGroupRange::new(0, 0)?,
        offsets,
        delegate,
    };
    Ok(OperatorSubtaskState {
        managed_keyed_state: vec![Arc::new(handle)],
        ..Default::default()
    })
}

macro_rules! stream_operator {
    ($ty:ty $(, time = $time:ident)? $(, finish = $finish:ident)?) => {
        impl $ty {
            /// Assign a stable job-graph operator ID before opening the operator.
            pub fn with_operator_id(mut self, id: OperatorID) -> Self {
                self.id = id;
                self
            }
        }

        // Full heap snapshots have no pending files to commit or abort.
        impl CheckpointListener for $ty {
            fn notify_checkpoint_complete(&mut self, _: u64) -> Result<()> {
                Ok(())
            }
            fn notify_checkpoint_aborted(&mut self, _: u64) -> Result<()> {
                Ok(())
            }
        }

        impl StreamOperator for $ty {
            type Output = RowData;
            fn operator_id(&self) -> OperatorID {
                self.id
            }
            fn initialize_state(&mut self, state: Option<OperatorSubtaskState>) -> Result<()> {
                self.reset(state)
            }
            fn open(&mut self) -> Result<()> {
                Ok(())
            }
            fn prepare_snapshot_pre_barrier(&mut self, _: u64) -> Result<()> {
                Ok(())
            }
            fn snapshot_state(
                &mut self,
                barrier: CheckpointBarrier,
                storage: Arc<dyn CheckpointStreamFactory>,
            ) -> StateFuture<OperatorSubtaskState> {
                let frozen = self.freeze(barrier.id);
                Box::pin(async move {
                    match frozen? {
                        Some(store) => write_snapshot(store, storage.as_ref()),
                        None => Ok(OperatorSubtaskState::default()),
                    }
                })
            }
            $(
                fn advance_processing_time(
                    &mut self,
                    time: i64,
                    output: &mut dyn Output<RowData>,
                ) -> Result<()> {
                    self.$time(time, output)
                }
            )?
            fn finish(&mut self, _output: &mut dyn Output<RowData>) -> Result<()> {
                $(self.$finish(_output)?;)?
                Ok(())
            }
            fn close(&mut self) -> Result<()> {
                Ok(())
            }
        }
    };
}

macro_rules! stateful_operator {
    ($ty:ty $(, $hook:ident = $method:ident)*) => {
        stream_operator!($ty $(, $hook = $method)*);
        impl $ty {
            fn freeze(&mut self, checkpoint_id: u64) -> Result<Option<KeyedStore>> {
                self.state.freeze(checkpoint_id).map(Some)
            }

            /// Create an in-memory checkpoint compatible with the streaming harness.
            pub fn snapshot(&mut self) -> Result<OperatorSubtaskState> {
                write_snapshot(self.state.freeze(0)?, &MemoryCheckpointStreamFactory)
            }

            /// Replace this operator's state, checking plan compatibility first.
            pub fn restore(&mut self, state: OperatorSubtaskState) -> Result<()> {
                self.reset(Some(state))
            }
        }
    };
}

impl crate::CalcOperator {
    fn reset(&mut self, _: Option<OperatorSubtaskState>) -> Result<()> {
        Ok(())
    }
    fn freeze(&mut self, _: u64) -> Result<Option<KeyedStore>> {
        Ok(None)
    }
}

stream_operator!(crate::CalcOperator);
stateful_operator!(crate::GroupAggregateOperator);
stateful_operator!(crate::TumbleWindowAggregateOperator);
stateful_operator!(crate::ChangelogSinkMaterializer);
stateful_operator!(crate::StreamingJoinOperator, time = process_timer);
stateful_operator!(crate::TemporalRowTimeJoinOperator, finish = flush);
stateful_operator!(
    crate::IntervalJoinOperator,
    time = process_timer,
    finish = flush
);

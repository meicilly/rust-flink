//! Serialize materializations on one worker. Freeze the delegate and sequence
//! boundary under the same lock as mutations, then release it during upload.
use crate::{invalid, lock, Handle, Journal};
use flink_core::{IntSerializer, KeyGroupRange};
use flink_state::{
    storage::KeyedStore, BarrierOptions, CheckpointBarrier, CheckpointListener,
    CheckpointStorageAccess, CheckpointStreamFactory, HashMapStateBackend, KeyGroupsStateHandle,
    KeyedBackendParameters, SnapshotResult, SnapshotStrategy, StateBackend, StreamStateHandle,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    any::Any,
    sync::{mpsc, Arc, Mutex},
    thread,
    time::Duration,
};

#[derive(Debug, Default, Clone, Copy)]
pub struct MaterializationConfig {
    /// None disables this trigger. The first threshold reached wins.
    pub max_changes: Option<u64>,
    pub interval: Option<Duration>,
}

impl MaterializationConfig {
    pub(crate) fn validate(self) -> Result<()> {
        if self.max_changes == Some(0) || self.interval == Some(Duration::ZERO) {
            return Err(RhError::new(
                ErrorCode::Config,
                "materialization thresholds must be positive",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Default)]
pub(crate) enum Destination {
    #[default]
    InlineHeap,
    Factory(Arc<dyn CheckpointStreamFactory>),
    Storage(Arc<dyn CheckpointStorageAccess>),
}

pub(crate) enum Command {
    Threshold,
    Trigger(mpsc::Sender<Result<()>>),
    Stop,
}

pub(crate) struct Worker {
    sender: mpsc::SyncSender<Command>,
    join: Option<thread::JoinHandle<()>>,
}

impl Worker {
    pub fn start<B>(
        delegate: Arc<Mutex<B>>,
        journal: Arc<Mutex<Journal>>,
        config: MaterializationConfig,
        destination: Destination,
    ) -> Result<Self>
    where
        B: SnapshotStrategy<Handle = Handle> + CheckpointListener + Send + 'static,
    {
        let (sender, receiver) = mpsc::sync_channel(1);
        if let Some(limit) = config.max_changes {
            lock(&journal)?.threshold = Some((limit, sender.clone()));
        }
        // Incremental backends remember confirmed cuts across a restore.
        // Their next cut must be newer than every imported manifest.
        let mut id = lock(&journal)?
            .materialized_handles
            .iter()
            .filter_map(|h| h.as_incremental_remote().map(|base| base.checkpoint_id))
            .max()
            .unwrap_or(0);
        let join = thread::Builder::new()
            .name("flink-materialization".into())
            .spawn(move || loop {
                let command = match config.interval {
                    Some(interval) => receiver.recv_timeout(interval),
                    None => receiver
                        .recv()
                        .map_err(|_| mpsc::RecvTimeoutError::Disconnected),
                };
                let (reply, threshold) = match command {
                    Ok(Command::Stop) | Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    Ok(Command::Trigger(reply)) => (Some(reply), None),
                    Ok(Command::Threshold) => (None, config.max_changes),
                    Err(mpsc::RecvTimeoutError::Timeout) => (None, None),
                };
                let result = materialize(&delegate, &journal, &destination, &mut id, threshold);
                if let Ok(mut log) = journal.lock() {
                    log.materialization_error = result.as_ref().err().map(ToString::to_string);
                }
                if let Some(reply) = reply {
                    let _ = reply.send(result);
                }
            })?;
        Ok(Self {
            sender,
            join: Some(join),
        })
    }

    pub fn trigger(&self) -> Result<()> {
        let (sender, receiver) = mpsc::channel();
        self.sender
            .send(Command::Trigger(sender))
            .map_err(|_| invalid("materializer stopped"))?;
        receiver
            .recv()
            .map_err(|_| invalid("materializer stopped"))?
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.sender.send(Command::Stop);
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

fn materialize<B>(
    delegate: &Mutex<B>,
    journal: &Mutex<Journal>,
    destination: &Destination,
    id: &mut u64,
    threshold: Option<u64>,
) -> Result<()>
where
    B: SnapshotStrategy<Handle = Handle> + CheckpointListener,
{
    let (cut, resources, range) = {
        let mut log = lock(journal)?;
        log.check_open()?;
        if log.changes() < threshold.unwrap_or(1) {
            return Ok(());
        }
        *id = id
            .checked_add(1)
            .ok_or_else(|| invalid("materialization ID overflow"))?;
        let cut = log.writer.next_sequence_number();
        // Roll the file before allowing later updates into the next segment.
        log.writer.persist(cut)?;
        let resources = lock(delegate)?.sync_prepare_resources(*id)?;
        (cut, resources, log.range)
    };
    let outcome = snapshot(delegate, resources, destination, *id, range);
    let mut log = lock(journal)?;
    let handles = match outcome {
        Ok(handles) => handles,
        Err(error) => {
            lock(delegate)?.notify_checkpoint_aborted(*id)?;
            return Err(error);
        }
    };
    log.check_open()?;
    log.materialized_handles = handles;
    log.materialized_sqn = cut;
    log.materialization_id = Some(*id);
    log.restored.clear();
    log.replayed = 0;
    log.reclaim()
}

fn inline_base(store: &KeyedStore, range: KeyGroupRange) -> Result<Handle> {
    let (bytes, offsets) = store.encode()?;
    Ok(Arc::new(KeyGroupsStateHandle {
        range,
        offsets,
        delegate: StreamStateHandle::Inline(bytes.into()),
    }))
}

/// Produce the delegate's canonical empty FKGS image without serializing a
/// single key. This works for every key type and keeps the codec in flink-state.
pub(crate) fn empty_base<K>(parameters: &KeyedBackendParameters<K>) -> Result<Handle> {
    let mut heap =
        HashMapStateBackend::default().create_keyed_state_backend(KeyedBackendParameters {
            operator_id: parameters.operator_id,
            key_group_range: parameters.key_group_range,
            max_parallelism: parameters.max_parallelism,
            key_serializer: Arc::new(IntSerializer),
            memory_manager: parameters.memory_manager.clone(),
            restore_handles: vec![],
        })?;
    inline_base(&heap.sync_prepare_resources(0)?, parameters.key_group_range)
}

fn snapshot<B: SnapshotStrategy<Handle = Handle>>(
    delegate: &Mutex<B>,
    resources: B::Resources,
    destination: &Destination,
    id: u64,
    range: KeyGroupRange,
) -> Result<Vec<Handle>> {
    let factory = match destination {
        Destination::Factory(factory) => factory.clone(),
        Destination::Storage(storage) => {
            let location = storage.initialize_location_for_checkpoint(id)?;
            storage.resolve_checkpoint_storage_location(id, &location)?
        }
        Destination::InlineHeap => {
            // HashMap's frozen resource already exposes the exact FKGS codec
            // used by its async snapshot. Inline it in the checkpoint manifest.
            let store = (&resources as &dyn Any)
                .downcast_ref::<KeyedStore>()
                .ok_or_else(|| invalid("this backend requires a materialization stream factory"))?;
            return Ok(vec![inline_base(store, range)?]);
        }
    };
    let barrier = CheckpointBarrier {
        id,
        timestamp: 0,
        options: BarrierOptions::Aligned,
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    let future = lock(delegate)?.async_snapshot(resources, barrier, factory);
    Ok(match runtime.block_on(future)? {
        SnapshotResult::Empty => Vec::new(),
        SnapshotResult::Snapshot {
            job_manager_owned_snapshot,
            ..
        } => vec![job_manager_owned_snapshot],
    })
}

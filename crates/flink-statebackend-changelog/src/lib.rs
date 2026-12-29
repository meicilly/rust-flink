//! Changelog checkpoints over a synchronous keyed state backend.
//!
//! Mutations, key switches and snapshot cuts share a journal lock. Log segments
//! are immutable after persist. A materialization can reclaim a segment only
//! after all snapshots referring to it have been aborted or subsumed.
//! Use the embedded RocksDB factory directly, or wrap ForSt in
//! [`AsyncStateBackendAdapter`]. Configure [`ChangelogStateBackend::with_stream_factory`]
//! or [`ChangelogStateBackend::with_checkpoint_storage`] for durable snapshots.
mod adapter;
mod handle;
mod materialization;
mod states;

pub use adapter::{AsyncKeyedStateBackendAdapter, AsyncStateBackendAdapter};
pub use handle::ChangelogStateBackendHandle;
pub use materialization::MaterializationConfig;

use flink_core::{
    state::v1, AppendingState, JavaHashCode, KeyGroupRange, KeyGroupRangeAssignment, ListState,
    MapState, Serializer, StateDescriptor, StateFuture, ValueState,
};
use flink_dstl::{
    FsStateChangelogStorage, GcStats, SequenceNumber, StateChange, StateChangelogHandle,
    StateChangelogWriter,
};
use flink_state::{
    storage::{serialize, Accumulator},
    Bytes, CheckpointBarrier, CheckpointListener, CheckpointStorageAccess, CheckpointStreamFactory,
    HashMapStateBackend, KeyedBackendParameters, KeyedStateBackend, KeyedStateHandle,
    SnapshotResult, SnapshotStrategy, StateBackend,
};
use materialization::{Command, Destination, Worker};
use rh_common_error::{ErrorCode, Result, RhError};
use states::Logged;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{mpsc, Arc, Mutex, MutexGuard},
};

type Handle = Arc<dyn KeyedStateHandle>;

fn invalid(reason: &str) -> RhError {
    RhError::new(ErrorCode::Checkpoint, reason)
}

fn state_error(reason: &str) -> RhError {
    RhError::new(ErrorCode::State, reason)
}

fn lock<T>(mutex: &Mutex<T>) -> Result<MutexGuard<'_, T>> {
    mutex
        .lock()
        .map_err(|_| state_error("changelog lock poisoned"))
}

#[derive(Clone)]
pub struct ChangelogStateBackend<S = HashMapStateBackend> {
    delegate: S,
    storage: FsStateChangelogStorage,
    config: MaterializationConfig,
    destination: Destination,
}

impl<S> ChangelogStateBackend<S> {
    /// The default materialization destination embeds a frozen heap snapshot
    /// in the checkpoint. Other delegates can supply their normal stream factory.
    pub fn new(
        delegate: S,
        storage: FsStateChangelogStorage,
        config: MaterializationConfig,
    ) -> Self {
        Self {
            delegate,
            storage,
            config,
            destination: Destination::InlineHeap,
        }
    }

    pub fn with_stream_factory(mut self, factory: Arc<dyn CheckpointStreamFactory>) -> Self {
        self.destination = Destination::Factory(factory);
        self
    }

    pub fn with_checkpoint_storage(mut self, storage: Arc<dyn CheckpointStorageAccess>) -> Self {
        self.destination = Destination::Storage(storage);
        self
    }

    pub fn restore<K>(
        &self,
        mut parameters: KeyedBackendParameters<K>,
        handles: impl IntoIterator<Item = ChangelogStateBackendHandle>,
    ) -> Result<ChangelogKeyedStateBackend<S::Keyed, K>>
    where
        S: StateBackend<K>,
        S::Keyed: Send + 'static,
        K: JavaHashCode + Clone,
    {
        parameters
            .restore_handles
            .extend(handles.into_iter().map(|h| Arc::new(h) as Handle));
        self.create_keyed_state_backend(parameters)
    }
}

impl<S, K> StateBackend<K> for ChangelogStateBackend<S>
where
    S: StateBackend<K>,
    S::Keyed: Send + 'static,
    K: JavaHashCode + Clone,
{
    type Keyed = ChangelogKeyedStateBackend<S::Keyed, K>;

    fn create_keyed_state_backend(
        &self,
        mut parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Keyed> {
        self.config.validate()?;
        parameters.validate()?;
        if !parameters.restore_handles.is_empty() {
            // A coordinator can reuse the same storage instance after failure.
            self.storage.cleanup_temp_files()?;
        }
        let range = parameters.key_group_range;
        let max = parameters.max_parallelism;
        let mut occupied = BTreeSet::new();
        let mut incremental_groups = HashMap::new();
        let mut restored = Vec::new();
        let mut materialized_sqn = SequenceNumber::initial();
        for handle in std::mem::take(&mut parameters.restore_handles) {
            let selected = range.intersection(handle.key_group_range());
            if selected.is_empty() {
                continue;
            }
            if selected.iter().any(|group| !occupied.insert(group)) {
                return Err(invalid("overlapping changelog source ranges"));
            }
            if ChangelogStateBackendHandle::is_changelog(handle.as_ref()) {
                let source = ChangelogStateBackendHandle::from_keyed(handle.as_ref())?;
                if source.max_parallelism != max {
                    return Err(invalid("changelog max parallelism mismatch"));
                }
                materialized_sqn = materialized_sqn.max(source.materialized_sqn);
                for base in source
                    .materialized_handles
                    .into_iter()
                    .filter_map(|h| h.intersection(selected))
                {
                    if let Some(remote) = base.as_incremental_remote() {
                        // Incremental manifests are indivisible. After a split
                        // and a subsequent merge several disjoint shards may
                        // refer to the very same physical base.
                        let id = (
                            remote.backend_identifier,
                            remote.checkpoint_id,
                            remote.range,
                        );
                        let covered = incremental_groups.entry(id).or_insert(0);
                        let first = *covered == 0;
                        *covered += remote.range.intersection(selected).number_of_key_groups();
                        if !first {
                            continue;
                        }
                    }
                    parameters.restore_handles.push(base);
                }
                restored.extend(
                    source
                        .non_materialized
                        .iter()
                        .filter_map(|h| h.select(selected)),
                );
            } else if let Some(base) = handle.intersection(selected) {
                parameters.restore_handles.push(base);
            }
        }
        for ((_, _, physical), covered) in incremental_groups {
            if covered != physical.intersection(range).number_of_key_groups() {
                return Err(invalid(
                    "incomplete or overlapping incremental base assignment",
                ));
            }
        }

        // Restore all base images first. Different rescaled source logs may
        // legitimately reuse the same sequence numbers for disjoint groups.
        let bases = parameters.restore_handles.clone();
        if !occupied.is_empty() && bases.is_empty() {
            // Empty restore_handles means "reopen local state" to persistent
            // delegates. A log-only rollback must instead replay onto a clean
            // image, even when reopening the same working directory.
            parameters
                .restore_handles
                .push(materialization::empty_base(&parameters)?);
        }
        let mut delegate = self.delegate.create_keyed_state_backend(parameters)?;
        restored.sort_by_key(|h| h.from_sqn);
        // A second checkpoint after restore may contain several successive
        // writer logs. A torn frame in a predecessor must never be skipped.
        let mut later = vec![None; max as usize];
        let mut terminal = vec![true; restored.len()];
        for (delta, last) in restored.iter().zip(&mut terminal).rev() {
            for group in delta.key_group_range.iter() {
                if let Some(start) = later[group as usize].replace(delta.from_sqn) {
                    if start < delta.to_sqn {
                        return Err(invalid("overlapping DSTL sequence intervals"));
                    }
                    *last = false;
                }
            }
        }
        let reader = self.storage.create_reader();
        let mut next = materialized_sqn;
        let mut replayed = 0;
        for (delta, last) in restored.iter_mut().zip(terminal) {
            let records = if last {
                reader.read_recovered(delta)?
            } else {
                reader.read_strict(delta)?
            };
            for (_, change) in records {
                states::replay(&mut delegate, max, change)?;
                replayed += 1;
            }
            next = next.max(delta.to_sqn);
            delta.persisted_size = 0;
        }
        restored.retain(|delta| delta.from_sqn < delta.to_sqn);
        let writer = self.storage.create_writer_from(range, next)?;
        let mut journal = Journal::new(Box::new(writer), range, max);
        journal.materialized_handles = bases;
        journal.materialized_sqn = materialized_sqn;
        journal.restored = restored;
        journal.replayed = replayed;
        ChangelogKeyedStateBackend::start(delegate, journal, self.config, self.destination.clone())
    }
}

struct Checkpoint {
    from: SequenceNumber,
    to: SequenceNumber,
    materialization_id: Option<u64>,
    confirmed: bool,
}

struct Journal {
    writer: Box<dyn StateChangelogWriter>,
    range: KeyGroupRange,
    max_parallelism: i32,
    current: Option<(i32, Bytes)>,
    disposed: bool,
    failed: bool,
    materialized_handles: Vec<Handle>,
    materialized_sqn: SequenceNumber,
    materialization_id: Option<u64>,
    confirmed_materialization: Option<u64>,
    materialization_error: Option<String>,
    restored: Vec<StateChangelogHandle>,
    replayed: u64,
    checkpoints: BTreeMap<u64, Checkpoint>,
    threshold: Option<(u64, mpsc::SyncSender<Command>)>,
}

impl Journal {
    fn new(
        writer: Box<dyn StateChangelogWriter>,
        range: KeyGroupRange,
        max_parallelism: i32,
    ) -> Self {
        Self {
            materialized_sqn: writer.initial_sequence_number(),
            writer,
            range,
            max_parallelism,
            current: None,
            disposed: false,
            failed: false,
            materialized_handles: vec![],
            materialization_id: None,
            confirmed_materialization: None,
            materialization_error: None,
            restored: vec![],
            replayed: 0,
            checkpoints: BTreeMap::new(),
            threshold: None,
        }
    }

    fn check_open(&self) -> Result<()> {
        if self.disposed {
            return Err(state_error("changelog backend disposed"));
        }
        if self.failed {
            return Err(state_error(
                "failed DSTL append, restore the last checkpoint",
            ));
        }
        Ok(())
    }

    fn current_key(&self) -> Result<&(i32, Bytes)> {
        self.check_open()?;
        self.current
            .as_ref()
            .ok_or_else(|| state_error("no current key"))
    }

    fn from(&self) -> SequenceNumber {
        self.writer
            .initial_sequence_number()
            .max(self.materialized_sqn)
    }

    fn changes(&self) -> u64 {
        self.replayed
            .saturating_add(self.writer.next_sequence_number().0 - self.from().0)
    }

    fn append(&mut self, change: StateChange) -> Result<()> {
        // The delegate has already accepted the mutation. Never allow a
        // checkpoint (or another operation) through an unlogged mutation.
        self.failed = true;
        self.writer.append(change)?;
        self.failed = false;
        if let Some((limit, sender)) = &self.threshold {
            if self.changes() >= *limit {
                // One outstanding notification suffices. The worker rechecks
                // the count with the journal locked before taking its cut.
                let _ = sender.try_send(Command::Threshold);
            }
        }
        Ok(())
    }

    fn snapshot(&mut self, id: u64) -> Result<ChangelogStateBackendHandle> {
        self.check_open()?;
        if self.checkpoints.contains_key(&id) {
            return Err(invalid("duplicate changelog checkpoint ID"));
        }
        let from = self.from();
        let delta = self.writer.persist(from)?;
        let to = delta.to_sqn;
        let mut deltas = self.restored.clone();
        if from < to {
            deltas.push(delta);
        }
        let result = ChangelogStateBackendHandle::new(
            id,
            self.range,
            self.max_parallelism,
            self.materialized_sqn,
            self.materialized_handles.clone(),
            deltas,
        );
        if result.is_err() {
            self.writer.reset(from, to)?;
        } else {
            self.checkpoints.insert(
                id,
                Checkpoint {
                    from,
                    to,
                    materialization_id: self.materialization_id,
                    confirmed: false,
                },
            );
        }
        result
    }

    fn reclaim(&mut self) -> Result<()> {
        let cut = self.from();
        let retained: Vec<_> = self
            .checkpoints
            .values()
            .filter(|cp| cp.from < cp.to && cp.from < cut)
            .map(|cp| (cp.from, cp.to))
            .collect();
        self.writer.truncate_retaining(cut, &retained)
    }
}

/// The delegate is shared only with the materializer. The cached typed key
/// lets the SPI return a stable reference while snapshots are being uploaded.
pub struct ChangelogKeyedStateBackend<B, K = i32> {
    delegate: Arc<Mutex<B>>,
    journal: Arc<Mutex<Journal>>,
    worker: Option<Worker>,
    serializer: Serializer<K>,
    current: Option<K>,
    range: KeyGroupRange,
}

impl<B: KeyedStateBackend<K> + Send + 'static, K> ChangelogKeyedStateBackend<B, K> {
    /// Wrap a fresh delegate and an empty writer. Use the factory to restore
    /// existing checkpoints or select an external materialization destination.
    pub fn new(
        delegate: B,
        max_parallelism: i32,
        writer: impl StateChangelogWriter + 'static,
        config: MaterializationConfig,
    ) -> Result<Self> {
        Self::with_destination(
            delegate,
            max_parallelism,
            writer,
            config,
            Destination::InlineHeap,
        )
    }

    /// Wrap an already opened persistent delegate. For recovery use the
    /// factory so the delegate sees the checkpoint's materialized handles.
    pub fn new_with_stream_factory(
        delegate: B,
        max_parallelism: i32,
        writer: impl StateChangelogWriter + 'static,
        config: MaterializationConfig,
        factory: Arc<dyn CheckpointStreamFactory>,
    ) -> Result<Self> {
        Self::with_destination(
            delegate,
            max_parallelism,
            writer,
            config,
            Destination::Factory(factory),
        )
    }

    fn with_destination(
        delegate: B,
        max_parallelism: i32,
        writer: impl StateChangelogWriter + 'static,
        config: MaterializationConfig,
        destination: Destination,
    ) -> Result<Self> {
        config.validate()?;
        KeyGroupRangeAssignment::check_parallelism_preconditions(max_parallelism)?;
        let range = delegate.key_group_range();
        if range.is_empty()
            || range.end() >= max_parallelism
            || writer.next_sequence_number() != writer.initial_sequence_number()
        {
            return Err(invalid("invalid initial changelog backend layout"));
        }
        let journal = Journal::new(Box::new(writer), range, max_parallelism);
        Self::start(delegate, journal, config, destination)
    }

    fn start(
        delegate: B,
        journal: Journal,
        config: MaterializationConfig,
        destination: Destination,
    ) -> Result<Self> {
        let serializer = delegate.key_serializer().clone();
        let range = journal.range;
        let delegate = Arc::new(Mutex::new(delegate));
        let journal = Arc::new(Mutex::new(journal));
        let worker = Worker::start(delegate.clone(), journal.clone(), config, destination)?;
        Ok(Self {
            delegate,
            journal,
            worker: Some(worker),
            serializer,
            current: None,
            range,
        })
    }

    fn state<N, D: StateDescriptor, C>(
        &self,
        namespace: N,
        serializer: Serializer<N>,
        descriptor: &D,
        codec: C,
    ) -> Result<Arc<Logged<C>>> {
        let namespace = serialize(&serializer, &namespace)?;
        let log = lock(&self.journal)?;
        log.check_open()?;
        let mut delegate = lock(&self.delegate)?;
        Ok(Arc::new(Logged::new(
            self.journal.clone(),
            &mut *delegate,
            namespace,
            descriptor,
            codec,
        )?))
    }
}

impl<B, K> ChangelogKeyedStateBackend<B, K> {
    pub fn snapshot(&mut self, checkpoint_id: u64) -> Result<ChangelogStateBackendHandle> {
        lock(&self.journal)?.snapshot(checkpoint_id)
    }

    /// Wait for a successful materialization, including publication of its cut.
    pub fn trigger_materialization(&self) -> Result<()> {
        self.worker
            .as_ref()
            .ok_or_else(|| state_error("backend disposed"))?
            .trigger()
    }

    pub fn materialized_sqn(&self) -> Result<SequenceNumber> {
        Ok(lock(&self.journal)?.materialized_sqn)
    }

    pub fn materialized_handles(&self) -> Result<Vec<Handle>> {
        Ok(lock(&self.journal)?.materialized_handles.clone())
    }

    pub fn next_sequence_number(&self) -> Result<SequenceNumber> {
        Ok(lock(&self.journal)?.writer.next_sequence_number())
    }

    /// Total DSTL reclaim counters since this backend was opened. Imported
    /// segments remain owned by their source checkpoints, including on rescale.
    pub fn gc_stats(&self) -> Result<GcStats> {
        Ok(lock(&self.journal)?.writer.gc_stats())
    }

    pub fn last_materialization_error(&self) -> Result<Option<String>> {
        Ok(lock(&self.journal)?.materialization_error.clone())
    }

    /// Release a completed checkpoint only when the coordinator retires it.
    pub fn notify_checkpoint_subsumed(&mut self, id: u64) -> Result<()> {
        let mut log = lock(&self.journal)?;
        log.check_open()?;
        log.checkpoints
            .retain(|&checkpoint, cp| checkpoint > id || !cp.confirmed);
        log.reclaim()
    }
}

impl<B, K> SnapshotStrategy for ChangelogKeyedStateBackend<B, K> {
    type Resources = ChangelogStateBackendHandle;
    type Handle = Handle;

    fn sync_prepare_resources(&mut self, checkpoint_id: u64) -> Result<Self::Resources> {
        self.snapshot(checkpoint_id)
    }

    fn async_snapshot(
        &self,
        resources: Self::Resources,
        barrier: CheckpointBarrier,
        _factory: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<SnapshotResult<Handle>> {
        Box::pin(async move {
            if resources.checkpoint_id() != barrier.id {
                return Err(invalid("changelog barrier ID mismatch"));
            }
            Ok(SnapshotResult::Snapshot {
                job_manager_owned_snapshot: Arc::new(resources) as Handle,
                task_local_snapshot: None,
            })
        })
    }
}

impl<B: CheckpointListener, K> CheckpointListener for ChangelogKeyedStateBackend<B, K> {
    fn notify_checkpoint_complete(&mut self, id: u64) -> Result<()> {
        let mut log = lock(&self.journal)?;
        log.check_open()?;
        let Some(cp) = log.checkpoints.get(&id) else {
            return Ok(());
        };
        let (from, to, materialization_id) = (cp.from, cp.to, cp.materialization_id);
        if !cp.confirmed {
            log.writer.confirm(from, to)?;
            log.checkpoints.get_mut(&id).unwrap().confirmed = true;
        }
        if let Some(materialization_id) = materialization_id {
            if Some(materialization_id) > log.confirmed_materialization {
                lock(&self.delegate)?.notify_checkpoint_complete(materialization_id)?;
                log.confirmed_materialization = Some(materialization_id);
            }
        }
        log.reclaim()
    }

    fn notify_checkpoint_aborted(&mut self, id: u64) -> Result<()> {
        let mut log = lock(&self.journal)?;
        log.check_open()?;
        if let Some(cp) = log.checkpoints.get(&id) {
            if !cp.confirmed {
                let (from, to) = (cp.from, cp.to);
                log.writer.reset(from, to)?;
                log.checkpoints.remove(&id);
            }
        }
        log.reclaim()
    }
}

impl<B, K> KeyedStateBackend<K> for ChangelogKeyedStateBackend<B, K>
where
    B: KeyedStateBackend<K> + Send + 'static,
    K: JavaHashCode + Clone,
{
    fn set_current_key(&mut self, key: K) -> Result<()> {
        let mut log = lock(&self.journal)?;
        log.check_open()?;
        let group = KeyGroupRangeAssignment::assign_to_key_group(&key, log.max_parallelism)?;
        if !self.range.contains(group) {
            return Err(state_error("key group outside changelog backend range"));
        }
        let bytes = serialize(&self.serializer, &key)?;
        lock(&self.delegate)?.set_current_key(key.clone())?;
        log.current = Some((group, bytes));
        self.current = Some(key);
        Ok(())
    }

    fn current_key(&self) -> Option<&K> {
        self.current.as_ref()
    }

    fn key_serializer(&self) -> &Serializer<K> {
        &self.serializer
    }

    fn key_group_range(&self) -> KeyGroupRange {
        self.range
    }

    fn get_value_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        namespace: N,
        serializer: Serializer<N>,
        d: &v1::ValueStateDescriptor<T>,
    ) -> Result<Arc<dyn ValueState<T>>> {
        Ok(self.state(namespace, serializer, d, d.serializer.clone())?)
    }

    fn get_list_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        namespace: N,
        serializer: Serializer<N>,
        d: &v1::ListStateDescriptor<T>,
    ) -> Result<Arc<dyn ListState<T>>> {
        Ok(self.state(namespace, serializer, d, d.element_serializer.clone())?)
    }

    fn get_map_state<
        N: 'static + Send + Sync,
        MK: 'static + Send + Sync,
        MV: 'static + Send + Sync,
    >(
        &mut self,
        namespace: N,
        serializer: Serializer<N>,
        d: &v1::MapStateDescriptor<MK, MV>,
    ) -> Result<Arc<dyn MapState<MK, MV>>> {
        Ok(self.state(
            namespace,
            serializer,
            d,
            (d.key_serializer.clone(), d.value_serializer.clone()),
        )?)
    }

    fn get_reducing_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        namespace: N,
        serializer: Serializer<N>,
        d: &v1::ReducingStateDescriptor<T>,
    ) -> Result<Arc<dyn AppendingState<T, T>>> {
        let codec = Accumulator::reducing(d.serializer.clone(), d.reduce.clone());
        Ok(self.state(namespace, serializer, d, codec)?)
    }

    fn get_aggregating_state<
        N: 'static + Send + Sync,
        I: 'static + Send + Sync,
        A: 'static + Send + Sync,
        O: 'static + Send + Sync,
    >(
        &mut self,
        namespace: N,
        serializer: Serializer<N>,
        d: &v1::AggregatingStateDescriptor<I, A, O>,
    ) -> Result<Arc<dyn AppendingState<I, O>>> {
        let codec = Accumulator::aggregating(d.serializer.clone(), d.aggregate.clone());
        Ok(self.state(namespace, serializer, d, codec)?)
    }

    fn dispose(&mut self) -> Result<()> {
        self.worker.take();
        let mut log = lock(&self.journal)?;
        log.disposed = true;
        log.current = None;
        self.current = None;
        lock(&self.delegate)?.dispose()
    }
}

impl<B, K> Drop for ChangelogKeyedStateBackend<B, K> {
    fn drop(&mut self) {
        self.worker.take();
        if let Ok(mut log) = self.journal.lock() {
            log.disposed = true;
        }
    }
}

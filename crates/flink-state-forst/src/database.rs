//! Each mutating batch commits its image or journal before sending completions.
mod dispatch;

use crate::{
    format::{cell_key, cell_value, Changes},
    incremental::Segments,
    ForStConfigurableOptions, ForStDatabase, ForStOptions, ForStStateRequestClassifier, ForStStats,
    ForStStorage, ForStTuning,
};
use dispatch::Dispatch;
use flink_core::{JavaHashCode, KeyGroupRangeAssignment, Serializer, StateFuture, StateKind};
use flink_state::{
    storage::{
        blocking_io, pack_entries, pack_list, serialize, unpack_entries, unpack_list, KeyedStore,
        StateData, StateKey,
    },
    Bytes, CheckpointStreamFactory, CheckpointType, KeyedBackendParameters, KeyedStateHandle,
    SnapshotResult, StateRequest, StateRequestType,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsPath, LocalFileSystem};
use std::{
    hash::Hash,
    io::Read,
    path::Path,
    sync::{Arc, Mutex},
};

type Reply = Option<Bytes>;

pub struct LocalForStDatabase<K> {
    inner: Arc<Database<K>>,
    dispatch: Option<Dispatch>,
}

struct Database<K> {
    store: Mutex<Option<KeyedStore>>,
    key_serializer: Serializer<K>,
    max_parallelism: i32,
    path: FsPath,
    segments: Option<Segments>,
    incremental: bool,
}

fn state_error(reason: &str) -> RhError {
    RhError::new(ErrorCode::State, reason)
}

fn copy_error(error: &RhError) -> RhError {
    RhError::new(error.code, &error.message)
}

impl<K> LocalForStDatabase<K> {
    pub fn open(storage: &ForStStorage, parameters: KeyedBackendParameters<K>) -> Result<Self> {
        Self::open_with_options(storage, parameters, ForStOptions::default())
    }

    pub fn open_with_options(
        storage: &ForStStorage,
        parameters: KeyedBackendParameters<K>,
        options: ForStOptions,
    ) -> Result<Self> {
        Self::open_local(storage, parameters, options, None, None)
    }

    pub fn open_with_tuning(
        storage: &ForStStorage,
        parameters: KeyedBackendParameters<K>,
        options: ForStOptions,
        tuning: ForStTuning,
    ) -> Result<Self> {
        tuning.validate()?;
        Self::open_local(storage, parameters, options, Some(tuning), None)
    }

    /// Apply Flink byte limits and async executor settings to the segment store.
    pub fn open_with_configurable_options(
        storage: &ForStStorage,
        parameters: KeyedBackendParameters<K>,
        config: ForStConfigurableOptions,
    ) -> Result<Self> {
        let tuning = config.to_tuning()?;
        let options =
            ForStOptions::default().with_incremental_checkpoints(config.incremental_checkpoints);
        Self::open_local(storage, parameters, options, Some(tuning), Some(config))
    }

    fn open_local(
        storage: &ForStStorage,
        mut parameters: KeyedBackendParameters<K>,
        options: ForStOptions,
        tuning: Option<ForStTuning>,
        config: Option<ForStConfigurableOptions>,
    ) -> Result<Self> {
        parameters.validate()?;
        let range = parameters.key_group_range;
        let name = format!(
            "{}-{}-{}-{}",
            parameters.operator_id,
            parameters.max_parallelism,
            range.start(),
            range.end()
        );
        let path = storage.local_base_path.join(format!("{name}.state"));
        let dir = storage.local_base_path.join(name);
        LocalFileSystem.mkdirs(&storage.local_base_path)?;
        // Snapshot mode can change independently of the format already on disk.
        let (store, segments) = if tuning.is_some()
            || options.incremental_checkpoints
            || LocalFileSystem.exists(&dir.join("MANIFEST"))?
            || parameters
                .restore_handles
                .iter()
                .any(|h| h.as_incremental_remote().is_some())
        {
            let (store, segments) = Segments::open(
                dir,
                &path,
                storage.remote_fs.clone(),
                &mut parameters,
                tuning.unwrap_or_default(),
                config.map_or(u64::MAX, |c| c.target_file_size_base),
            )?;
            (store, Some(segments))
        } else {
            let mut store = KeyedStore::restore(storage.remote_fs.as_ref(), &parameters)?;
            if parameters.restore_handles.is_empty() && LocalFileSystem.exists(&path)? {
                let mut data = Vec::new();
                LocalFileSystem.open(&path)?.read_to_end(&mut data)?;
                store.load_local(&data)?;
            } else {
                LocalFileSystem.atomic_write(&path, &store.encode()?.0)?;
            }
            (store, None)
        };
        Ok(Self {
            dispatch: config.map(Dispatch::new),
            inner: Arc::new(Database {
                store: Mutex::new(Some(store)),
                key_serializer: parameters.key_serializer,
                max_parallelism: parameters.max_parallelism,
                path,
                segments,
                incremental: options.incremental_checkpoints,
            }),
        })
    }

    pub fn local_db_path(&self) -> &Path {
        match &self.inner.segments {
            Some(segments) => segments.dir.as_path(),
            None => self.inner.path.as_path().parent().unwrap_or(Path::new("")),
        }
    }

    pub fn stats(&self) -> Result<ForStStats> {
        self.inner
            .segments
            .as_ref()
            .map_or_else(|| Ok(ForStStats::default()), Segments::stats)
    }

    /// Wait for any scheduled merge to finish and surface background errors.
    pub fn wait_for_compaction(&self) -> Result<()> {
        self.inner
            .segments
            .as_ref()
            .map_or(Ok(()), Segments::wait_for_compaction)
    }

    pub(crate) fn freeze(&self, id: u64, kind: CheckpointType) -> Result<KeyedStore> {
        self.inner.with_store(|store| {
            if let Some(segments) = self.checkpoints().filter(|_| !kind.is_savepoint()) {
                segments.prepare(id)?;
            }
            Ok(store.clone())
        })
    }

    fn checkpoints(&self) -> Option<&Segments> {
        self.inner
            .segments
            .as_ref()
            .filter(|_| self.inner.incremental)
    }

    pub(crate) fn snapshot(
        &self,
        resources: KeyedStore,
        id: u64,
        factory: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<SnapshotResult<Arc<dyn KeyedStateHandle>>> {
        match self.checkpoints() {
            Some(segments) => segments.snapshot(id, factory),
            None => resources.snapshot(factory),
        }
    }

    pub(crate) fn complete(&self, id: u64) -> Result<()> {
        self.checkpoints().map_or(Ok(()), |s| s.complete(id))
    }

    pub(crate) fn abort(&self, id: u64) -> Result<()> {
        self.checkpoints().map_or(Ok(()), |s| s.abort(id))
    }

    pub fn subsume_checkpoint(&self, id: u64) -> Result<()> {
        self.inner
            .segments
            .as_ref()
            .map_or(Ok(()), |s| s.subsume(id))
    }

    pub fn cleanup_expired_files(&self) -> Result<usize> {
        self.inner
            .segments
            .as_ref()
            .map_or(Ok(0), Segments::cleanup)
    }

    pub(crate) fn register(&self, name: &str, kind: StateKind) -> Result<()> {
        self.inner
            .with_store(|store| store.register(name.into(), kind))
    }
}

impl<K> Database<K> {
    fn with_store<T>(&self, action: impl FnOnce(&mut KeyedStore) -> Result<T>) -> Result<T> {
        let mut guard = self
            .store
            .lock()
            .map_err(|_| state_error("ForSt database lock poisoned"))?;
        action(
            guard
                .as_mut()
                .ok_or_else(|| state_error("ForSt database shut down"))?,
        )
    }
}

fn is_write(request: StateRequestType) -> bool {
    use StateRequestType::*;
    matches!(
        request,
        Clear
            | ValueUpdate
            | ListAdd
            | ListUpdate
            | ListAddAll
            | MapPut
            | MapPutAll
            | MapRemove
            | ReducingAdd
            | AggregatingAdd
    )
}

impl<K: JavaHashCode> Database<K> {
    fn apply(
        &self,
        store: &mut KeyedStore,
        request: &StateRequest<K>,
        changes: Option<&mut Changes>,
    ) -> Result<Reply> {
        use StateRequestType::*;
        let group = KeyGroupRangeAssignment::assign_to_key_group(
            &request.context.key,
            self.max_parallelism,
        )?;
        if group != request.context.key_group {
            return Err(state_error("record key does not match its key group"));
        }
        store.check_group(group)?;
        let key = StateKey {
            name: request
                .state_id
                .as_deref()
                .ok_or_else(|| state_error("missing state name"))?
                .into(),
            key: serialize(&self.key_serializer, &request.context.key)?,
            namespace: request.namespace.clone().unwrap_or_default(),
        };
        let mutation = changes
            .filter(|_| is_write(request.request_type))
            .map(|batch| cell_key(group, &key).map(|key| (batch, key)))
            .transpose()?;
        let kind = match request.request_type {
            ValueGet | ValueUpdate => StateKind::Value,
            ListGet | ListAdd | ListUpdate | ListAddAll => StateKind::List,
            MapGet | MapContains | MapPut | MapPutAll | MapRemove | MapIsEmpty | MapIter
            | MapIterKey | MapIterValue => StateKind::Map,
            ReducingGet | ReducingAdd => StateKind::Reducing,
            AggregatingGet | AggregatingAdd => StateKind::Aggregating,
            Clear => {
                store.clear(group, &key)?;
                if let Some((batch, key)) = mutation {
                    batch.insert(key, Bytes::new());
                }
                return Ok(None);
            }
            _ => return Err(state_error("unsupported local ForSt request")),
        };
        store.register(key.name.clone(), kind)?;
        store.with_cell(group, key, |data| {
            let reply = execute_cell(data, request.request_type, request.payload.as_ref())?;
            if let Some((batch, key)) = mutation {
                batch.insert(key, cell_value(kind, data)?);
            }
            Ok(reply)
        })
    }

    fn execute(&self, requests: Vec<StateRequest<K>>) -> Result<()> {
        let writes = requests.iter().any(|r| is_write(r.request_type));
        let result = self.with_store(|store| {
            // A failed disk write leaves the previous in-memory version intact.
            let mut pending = writes.then(|| store.clone());
            let mut changes = self.segments.as_ref().map(|_| Changes::new());
            let working = pending.as_mut().unwrap_or(store);
            let replies: Vec<_> = requests
                .iter()
                .map(|request| self.apply(working, request, changes.as_mut()))
                .collect();
            if let Some(next) = pending {
                if let (Some(segments), Some(changes)) = (&self.segments, changes) {
                    let writes = requests
                        .iter()
                        .zip(&replies)
                        .filter(|(r, reply)| is_write(r.request_type) && reply.is_ok())
                        .count();
                    segments.commit(changes, writes)?;
                } else {
                    LocalFileSystem.atomic_write(&self.path, &next.encode()?.0)?;
                }
                *store = next;
            }
            Ok(replies)
        });
        match result {
            Err(error) => {
                for request in requests {
                    let _ = request.completion.send(Err(copy_error(&error)));
                }
                Err(error)
            }
            Ok(replies) => {
                let mut status = Ok(());
                for (request, reply) in requests.into_iter().zip(replies) {
                    if let Err(error) = &reply {
                        status = Err(copy_error(error));
                    }
                    let _ = request.completion.send(reply);
                }
                status
            }
        }
    }
}

impl<K> Drop for Database<K> {
    fn drop(&mut self) {
        if let Some(segments) = &self.segments {
            let _ = segments.wait_for_compaction();
        }
    }
}

// MapPut uses the same framing as MapPutAll, with exactly one pair. Booleans
// are a single 0/1 byte. Missing scalar and map reads return None.
fn execute_cell(
    data: &mut StateData,
    op: StateRequestType,
    payload: Option<&Bytes>,
) -> Result<Reply> {
    use StateRequestType::*;
    let required = || payload.ok_or_else(|| state_error("missing state request payload"));
    let boolean = |value| Some(Bytes::from_static(if value { &[1] } else { &[0] }));
    match op {
        ValueGet | ReducingGet | AggregatingGet => return Ok(data.scalar()?.clone()),
        ValueUpdate | ReducingAdd | AggregatingAdd => *data.scalar()? = payload.cloned(),
        ListGet => return Ok(Some(pack_list(data.list()?.iter())?)),
        ListAdd => data.list()?.push(required()?.clone()),
        ListUpdate => *data.list()? = unpack_list(required()?)?,
        ListAddAll => data.list()?.extend(unpack_list(required()?)?),
        MapGet => return Ok(data.map()?.get(required()?).cloned()),
        MapContains => return Ok(boolean(data.map()?.contains_key(required()?))),
        MapPut | MapPutAll => {
            let entries = unpack_entries(required()?)?;
            if op == MapPut && entries.len() != 1 {
                return Err(state_error("MapPut requires one entry"));
            }
            data.map()?.extend(entries);
        }
        MapRemove => {
            data.map()?.remove(required()?);
        }
        MapIsEmpty => return Ok(boolean(data.map()?.is_empty())),
        MapIter => return Ok(Some(pack_entries(data.map()?.iter())?)),
        MapIterKey => return Ok(Some(pack_list(data.map()?.keys())?)),
        MapIterValue => return Ok(Some(pack_list(data.map()?.values())?)),
        _ => return Err(state_error("unsupported ForSt operation")),
    }
    Ok(None)
}

impl<K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static> ForStDatabase<K>
    for LocalForStDatabase<K>
{
    fn execute(&self, batch: ForStStateRequestClassifier<K>) -> StateFuture<()> {
        let db = self.inner.clone();
        let Some(dispatch) = &self.dispatch else {
            return blocking_io(move || db.execute(batch.into_requests()));
        };
        // Keep mixed batches atomic and in offer order. Inline coordination
        // moves ordering to the caller, never disk I/O or the store lock.
        let lane = if batch.puts.is_empty() {
            &dispatch.reads
        } else {
            &dispatch.writes
        };
        if dispatch.inline {
            let requests = batch.into_requests();
            lane.run(move || db.execute(requests))
        } else {
            lane.run(move || db.execute(batch.into_requests()))
        }
    }

    fn execute_sync(&self, request: StateRequest<K>) -> Result<()> {
        self.inner.execute(vec![request])
    }

    fn fully_loaded(&self) -> bool {
        // Flink's ForStStateExecutor signals saturation on read work.
        self.dispatch.as_ref().map_or_else(
            || self.inner.store.try_lock().is_err(),
            |dispatch| dispatch.reads.fully_loaded(),
        )
    }

    fn shutdown(&self) -> Result<()> {
        let previous = self
            .inner
            .store
            .lock()
            .map_err(|_| state_error("ForSt database lock poisoned"))?
            .take();
        if let (Some(_), Some(segments)) = (previous, &self.inner.segments) {
            segments.close()?;
        }
        Ok(())
    }
}

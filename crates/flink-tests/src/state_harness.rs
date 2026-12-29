//! Three-backend (`HashMapStateBackend`, `RocksDBStateBackend`, `ForSt`) checkpoint,
//! savepoint, rescaling, and cross-backend migration harness.

use crate::fixtures::file_uri;
use flink_core::{
    state::{v1, v2},
    AppendingState, AppendingStateV2, IntSerializer, JavaHashCode, JobID, KeyGroupRange,
    KeyGroupRangeAssignment, ListState, ListStateV2, MapState, MapStateV2, OperatorID, Serializer,
    State, StateDescriptor, StateFuture, StateItems, StateIterator, StateKind, StateV2,
    SubtaskIndex, ValueState, ValueStateV2,
};
use flink_runtime_control::{CompletedCheckpointStore, StandaloneCompletedCheckpointStore};
use flink_state::{
    decode_checkpoint_metadata_with_type, oneshot, rescale_operator_state,
    storage::{
        deserialize, pack_entries, pack_list, serialize, unpack_entries, unpack_list, Accumulator,
        KeyedStore, StateData, StateKey,
    },
    AsyncKeyedStateBackend, AsyncStateBackend, BarrierOptions, Bytes, CheckpointBarrier,
    CheckpointListener, CheckpointStreamFactory, CheckpointType, CompletedCheckpointPayload,
    FsCheckpointStorage, HashMapKeyedStateBackend, HashMapStateBackend, KeyedBackendParameters,
    KeyedStateBackend, KeyedStateHandle, MemoryManager, OperatorSubtaskState, RecordContext,
    SnapshotResult, SnapshotStrategy, StateBackend, StateRequest, StateRequestHandler,
    StateRequestType, StoredCompletedCheckpoint,
};
use flink_state_forst::{
    ForStConfigurableOptions, ForStDatabase, ForStMemoryConfiguration, ForStOptions,
    ForStStateExecutor, ForStStateRequestClassifier, ForStTuning,
};
use flink_state_rocksdb::{
    LocalRocksDBKeyedStateBackend, RocksDBConfigurableOptions, RocksDBOptions, RocksDBStateBackend,
};
use flink_streaming_runtime::AsyncExecutionController;
use flink_test_utils::TempDirGuard;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    hash::Hash,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

/// Supported keyed state backend engines in the integration matrix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendKind {
    HashMap,
    RocksDb,
    ForSt,
}

impl BackendKind {
    pub const ALL: [BackendKind; 3] = [
        BackendKind::HashMap,
        BackendKind::RocksDb,
        BackendKind::ForSt,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Self::HashMap => "hashmap",
            Self::RocksDb => "rocksdb",
            Self::ForSt => "forst",
        }
    }
}

/// Deterministic per-round delta applied to each key so missing, duplicated,
/// or out-of-order updates across checkpoints/savepoints are immediately visible.
pub fn round_delta(key: i32, round: i32) -> i32 {
    round * 1_000 + key * 3 + 7
}

/// Expected cumulative value, ordered history list, and round->delta ledger map for `key`
/// after `rounds` applied rounds (`1..=rounds`).
pub fn expected_ledger_for_key(key: i32, rounds: i32) -> (Option<i32>, Vec<i32>, Vec<(i32, i32)>) {
    if rounds <= 0 {
        return (None, Vec::new(), Vec::new());
    }
    let history: Vec<i32> = (1..=rounds).map(|r| round_delta(key, r)).collect();
    let total = history.iter().copied().sum::<i32>();
    let entries: Vec<(i32, i32)> = (1..=rounds).zip(history.iter().copied()).collect();
    (Some(total), history, entries)
}

/// Local & canonical FKGS-backed [`ForStDatabase`] driving [`ForStStateExecutor`]
/// and [`ForStStateRequestClassifier`] with durable local segment files.
pub struct EmbeddedForStDatabase<K> {
    store: Mutex<Option<KeyedStore>>,
    key_serializer: Serializer<K>,
    max_parallelism: i32,
    image_path: PathBuf,
    confirmed_checkpoints: Mutex<Vec<u64>>,
    options: ForStOptions,
    tuning: ForStTuning,
}

impl<K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static> EmbeddedForStDatabase<K> {
    pub fn open(
        local_dir: PathBuf,
        parameters: KeyedBackendParameters<K>,
        options: ForStOptions,
        tuning: ForStTuning,
    ) -> Result<Self> {
        tuning.validate()?;
        parameters.validate()?;
        fs::create_dir_all(&local_dir)?;
        let range = parameters.key_group_range;
        let max_parallelism = parameters.max_parallelism;
        let key_serializer = parameters.key_serializer.clone();
        let image_path =
            Self::image_file(&local_dir, parameters.operator_id, max_parallelism, range);

        // HashMapStateBackend restores canonical FKGS handles (both inline and on-disk)
        // into a validated KeyedStore without requiring direct rh_common_fs imports.
        let has_restore = !parameters.restore_handles.is_empty();
        let mut loader = HashMapStateBackend::default().create_keyed_state_backend(parameters)?;
        let mut store = loader.sync_prepare_resources(0)?;
        loader.dispose()?;

        if !has_restore && image_path.is_file() {
            let raw = fs::read(&image_path)?;
            store.load_local(&raw)?;
        } else {
            fs::write(&image_path, store.encode()?.0)?;
        }

        Ok(Self {
            store: Mutex::new(Some(store)),
            key_serializer,
            max_parallelism,
            image_path,
            confirmed_checkpoints: Mutex::new(Vec::new()),
            options,
            tuning,
        })
    }

    fn image_file(
        base: &Path,
        operator_id: OperatorID,
        max_parallelism: i32,
        range: KeyGroupRange,
    ) -> PathBuf {
        base.join(format!(
            "forst-{operator_id}-{max_parallelism}-{}-{}.fkgs",
            range.start(),
            range.end()
        ))
    }

    pub fn options(&self) -> ForStOptions {
        self.options
    }

    pub fn tuning(&self) -> ForStTuning {
        self.tuning
    }

    pub fn confirmed_checkpoints(&self) -> Vec<u64> {
        self.confirmed_checkpoints.lock().unwrap().clone()
    }

    fn with_store<T>(&self, f: impl FnOnce(&mut KeyedStore) -> Result<T>) -> Result<T> {
        let mut guard = self
            .store
            .lock()
            .map_err(|_| RhError::new(ErrorCode::State, "ForSt store mutex poisoned"))?;
        let store = guard
            .as_mut()
            .ok_or_else(|| RhError::new(ErrorCode::State, "ForSt database already shut down"))?;
        f(store)
    }

    pub fn register_state(&self, name: &str, kind: StateKind) -> Result<()> {
        self.with_store(|store| store.register(Arc::<str>::from(name), kind))
    }

    pub fn freeze(&self) -> Result<KeyedStore> {
        self.with_store(|store| Ok(store.clone()))
    }

    fn persist_checkpoint_marker(&self, checkpoint_id: u64) -> Result<()> {
        let bytes = self.with_store(|store| Ok(store.encode()?.0))?;
        let marker = self
            .image_path
            .with_extension(format!("chk_{checkpoint_id}.seg"));
        fs::write(marker, &bytes)?;
        fs::write(&self.image_path, bytes)?;
        self.confirmed_checkpoints
            .lock()
            .unwrap()
            .push(checkpoint_id);
        Ok(())
    }

    fn abort_checkpoint_marker(&self, checkpoint_id: u64) -> Result<()> {
        let marker = self
            .image_path
            .with_extension(format!("chk_{checkpoint_id}.seg"));
        if marker.exists() {
            fs::remove_file(marker)?;
        }
        Ok(())
    }

    fn apply_one(
        &self,
        store: &mut KeyedStore,
        request: &StateRequest<K>,
    ) -> Result<Option<Bytes>> {
        use StateRequestType::*;
        let group = KeyGroupRangeAssignment::assign_to_key_group(
            &request.context.key,
            self.max_parallelism,
        )?;
        if group != request.context.key_group {
            return Err(RhError::new(
                ErrorCode::State,
                "record context key_group mismatch",
            ));
        }
        store.check_group(group)?;
        let state_name = request
            .state_id
            .as_deref()
            .ok_or_else(|| RhError::new(ErrorCode::State, "missing ForSt state name"))?;
        let state_key = StateKey {
            name: Arc::<str>::from(state_name),
            key: serialize(&self.key_serializer, &request.context.key)?,
            namespace: request.namespace.clone().unwrap_or_default(),
        };
        let kind = match request.request_type {
            ValueGet | ValueUpdate => StateKind::Value,
            ListGet | ListAdd | ListUpdate | ListAddAll => StateKind::List,
            MapGet | MapContains | MapPut | MapPutAll | MapRemove | MapIsEmpty | MapIter
            | MapIterKey | MapIterValue => StateKind::Map,
            ReducingGet | ReducingAdd => StateKind::Reducing,
            AggregatingGet | AggregatingAdd => StateKind::Aggregating,
            Clear => {
                store.clear(group, &state_key)?;
                return Ok(None);
            }
            _ => {
                return Err(RhError::new(
                    ErrorCode::State,
                    "unsupported ForSt state request type",
                ))
            }
        };
        store.register(state_key.name.clone(), kind)?;
        store.with_cell(group, state_key, |cell| {
            apply_cell(cell, request.request_type, request.payload.as_ref())
        })
    }

    fn execute_requests(&self, requests: Vec<StateRequest<K>>) -> Result<()> {
        let mut status = Ok(());
        let outcomes = self.with_store(|store| {
            let mut replies = Vec::with_capacity(requests.len());
            for req in &requests {
                replies.push(self.apply_one(store, req));
            }
            Ok(replies)
        })?;
        for (req, outcome) in requests.into_iter().zip(outcomes) {
            if let Err(err) = &outcome {
                status = Err(RhError::new(err.code(), &err.message));
            }
            let _ = req.completion.send(outcome);
        }
        status
    }
}

fn apply_cell(
    data: &mut StateData,
    op: StateRequestType,
    payload: Option<&Bytes>,
) -> Result<Option<Bytes>> {
    use StateRequestType::*;
    let need_payload =
        || payload.ok_or_else(|| RhError::new(ErrorCode::State, "missing ForSt mutation payload"));
    let bool_bytes = |flag: bool| Some(Bytes::from_static(if flag { &[1] } else { &[0] }));
    match op {
        ValueGet | ReducingGet | AggregatingGet => return Ok(data.scalar()?.clone()),
        ValueUpdate | ReducingAdd | AggregatingAdd => *data.scalar()? = payload.cloned(),
        ListGet => return Ok(Some(pack_list(data.list()?.iter())?)),
        ListAdd => data.list()?.push(need_payload()?.clone()),
        ListUpdate => *data.list()? = unpack_list(need_payload()?)?,
        ListAddAll => data.list()?.extend(unpack_list(need_payload()?)?),
        MapGet => return Ok(data.map()?.get(need_payload()?).cloned()),
        MapContains => return Ok(bool_bytes(data.map()?.contains_key(need_payload()?))),
        MapPut | MapPutAll => {
            let pairs = unpack_entries(need_payload()?)?;
            data.map()?.extend(pairs);
        }
        MapRemove => {
            data.map()?.remove(need_payload()?);
        }
        MapIsEmpty => return Ok(bool_bytes(data.map()?.is_empty())),
        MapIter => return Ok(Some(pack_entries(data.map()?.iter())?)),
        MapIterKey => return Ok(Some(pack_list(data.map()?.keys())?)),
        MapIterValue => return Ok(Some(pack_list(data.map()?.values())?)),
        _ => {
            return Err(RhError::new(
                ErrorCode::State,
                "unsupported ForSt cell request",
            ))
        }
    }
    Ok(None)
}

impl<K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static> ForStDatabase<K>
    for EmbeddedForStDatabase<K>
{
    fn execute(&self, batch: ForStStateRequestClassifier<K>) -> StateFuture<()> {
        // Execute gets, puts, and iterators classified by ForStStateRequestClassifier.
        let mut ordered =
            Vec::with_capacity(batch.gets.len() + batch.puts.len() + batch.iterators.len());
        ordered.extend(batch.gets);
        ordered.extend(batch.puts);
        ordered.extend(batch.iterators);
        let result = self.execute_requests(ordered);
        Box::pin(async move { result })
    }

    fn execute_sync(&self, request: StateRequest<K>) -> Result<()> {
        self.execute_requests(vec![request])
    }

    fn fully_loaded(&self) -> bool {
        false
    }

    fn shutdown(&self) -> Result<()> {
        let mut guard = self
            .store
            .lock()
            .map_err(|_| RhError::new(ErrorCode::State, "ForSt store lock poisoned"))?;
        guard.take();
        Ok(())
    }
}

struct ForStBinding<K> {
    handler: Option<Arc<dyn StateRequestHandler<K>>>,
    context: Option<Arc<RecordContext<K>>>,
}

struct ForStView<K> {
    binding: Arc<Mutex<ForStBinding<K>>>,
    name: String,
    namespace: Bytes,
}

// Retain the record and namespace across both requests of an async reduction.
struct ForStTarget<K> {
    handler: Arc<dyn StateRequestHandler<K>>,
    context: Arc<RecordContext<K>>,
    namespace: Bytes,
    name: String,
}

impl<K> ForStView<K> {
    fn target(&self) -> Result<ForStTarget<K>> {
        let guard = self.binding.lock().unwrap();
        let handler = guard
            .handler
            .clone()
            .ok_or_else(|| RhError::new(ErrorCode::State, "missing StateRequestHandler"))?;
        let ctx = guard
            .context
            .clone()
            .ok_or_else(|| RhError::new(ErrorCode::State, "missing current RecordContext"))?;
        let ns = ctx
            .namespace(&self.name)
            .unwrap_or_else(|| self.namespace.clone());
        Ok(ForStTarget {
            handler,
            context: ctx,
            namespace: ns,
            name: self.name.clone(),
        })
    }

    fn submit(
        &self,
        op: StateRequestType,
        payload: Option<Bytes>,
    ) -> Result<StateFuture<Option<Bytes>>> {
        self.target()?.submit(op, payload)
    }

    fn sync(&self, op: StateRequestType, payload: Option<Bytes>) -> Result<Option<Bytes>> {
        let target = self.target()?;
        let (tx, mut rx) = oneshot::channel();
        target.handler.handle_request_sync(StateRequest {
            state_id: Some(self.name.clone()),
            request_type: op,
            sync: true,
            payload,
            context: target.context,
            namespace: Some(target.namespace),
            completion: tx,
        })?;
        rx.try_recv()
            .map_err(|_| RhError::new(ErrorCode::State, "sync ForSt request did not complete"))?
    }
}

impl<K> ForStTarget<K> {
    fn submit(
        &self,
        op: StateRequestType,
        payload: Option<Bytes>,
    ) -> Result<StateFuture<Option<Bytes>>> {
        let (mut req, response) =
            StateRequest::new(self.context.clone(), Some(self.name.clone()), op, payload);
        req.namespace = Some(self.namespace.clone());
        self.handler.handle_request(req)?;
        Ok(response)
    }
}

struct TypedForStState<K, C>(ForStView<K>, C);

impl<K: Send + Sync, C: Send + Sync> State for TypedForStState<K, C> {
    fn clear(&self) -> Result<()> {
        self.0.sync(StateRequestType::Clear, None).map(drop)
    }
}

impl<K: Send + Sync, C: Send + Sync> StateV2 for TypedForStState<K, C> {
    fn async_clear(&self) -> StateFuture<()> {
        let pending = self.0.submit(StateRequestType::Clear, None);
        Box::pin(async move {
            pending?.await?;
            Ok(())
        })
    }
}

impl<K: Send + Sync, T: Send + 'static> ValueState<T> for TypedForStState<K, Serializer<T>> {
    fn value(&self) -> Result<Option<T>> {
        self.0
            .sync(StateRequestType::ValueGet, None)?
            .map(|b| deserialize(&self.1, &b))
            .transpose()
    }

    fn update(&self, value: T) -> Result<()> {
        let encoded = serialize(&self.1, &value)?;
        self.0
            .sync(StateRequestType::ValueUpdate, Some(encoded))
            .map(drop)
    }
}

impl<K: Send + Sync, T: Send + 'static> ValueStateV2<T> for TypedForStState<K, Serializer<T>> {
    fn async_value(&self) -> StateFuture<Option<T>> {
        let ser = self.1.clone();
        let pending = self.0.submit(StateRequestType::ValueGet, None);
        Box::pin(async move { pending?.await?.map(|b| deserialize(&ser, &b)).transpose() })
    }

    fn async_update(&self, value: T) -> StateFuture<()> {
        let pending = serialize(&self.1, &value)
            .and_then(|bytes| self.0.submit(StateRequestType::ValueUpdate, Some(bytes)));
        Box::pin(async move {
            pending?.await?;
            Ok(())
        })
    }
}

struct VecStateItems<T>(Vec<T>);

impl<T: Send + 'static> StateIterator<T> for VecStateItems<T> {
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn on_next(
        self: Box<Self>,
        mut action: Box<dyn FnMut(T) -> StateFuture<()> + Send>,
    ) -> StateFuture<()> {
        Box::pin(async move {
            for item in self.0 {
                action(item).await?;
            }
            Ok(())
        })
    }
}

fn encode_items<T>(ser: &Serializer<T>, items: &[T]) -> Result<Bytes> {
    let parts = items
        .iter()
        .map(|v| serialize(ser, v))
        .collect::<Result<Vec<_>>>()?;
    pack_list(parts.iter())
}

fn decode_items<T>(ser: &Serializer<T>, raw: Option<Bytes>) -> Result<Vec<T>> {
    let Some(bytes) = raw else {
        return Ok(Vec::new());
    };
    unpack_list(&bytes)?
        .iter()
        .map(|b| deserialize(ser, b))
        .collect()
}

impl<K: Send + Sync, T: Send + 'static> ListState<T> for TypedForStState<K, Serializer<T>> {
    fn get(&self) -> Result<Vec<T>> {
        decode_items(&self.1, self.0.sync(StateRequestType::ListGet, None)?)
    }

    fn add(&self, value: T) -> Result<()> {
        let bytes = serialize(&self.1, &value)?;
        self.0
            .sync(StateRequestType::ListAdd, Some(bytes))
            .map(drop)
    }

    fn update(&self, values: Vec<T>) -> Result<()> {
        let bytes = encode_items(&self.1, &values)?;
        self.0
            .sync(StateRequestType::ListUpdate, Some(bytes))
            .map(drop)
    }

    fn add_all(&self, values: Vec<T>) -> Result<()> {
        let bytes = encode_items(&self.1, &values)?;
        self.0
            .sync(StateRequestType::ListAddAll, Some(bytes))
            .map(drop)
    }
}

impl<K: Send + Sync, T: Send + 'static> ListStateV2<T> for TypedForStState<K, Serializer<T>> {
    fn async_get(&self) -> StateFuture<StateItems<T>> {
        let ser = self.1.clone();
        let pending = self.0.submit(StateRequestType::ListGet, None);
        Box::pin(async move {
            let decoded = decode_items(&ser, pending?.await?)?;
            Ok(Box::new(VecStateItems(decoded)) as StateItems<T>)
        })
    }

    fn async_add(&self, value: T) -> StateFuture<()> {
        let pending = serialize(&self.1, &value)
            .and_then(|b| self.0.submit(StateRequestType::ListAdd, Some(b)));
        Box::pin(async move {
            pending?.await?;
            Ok(())
        })
    }

    fn async_update(&self, values: Vec<T>) -> StateFuture<()> {
        let pending = encode_items(&self.1, &values)
            .and_then(|b| self.0.submit(StateRequestType::ListUpdate, Some(b)));
        Box::pin(async move {
            pending?.await?;
            Ok(())
        })
    }

    fn async_add_all(&self, values: Vec<T>) -> StateFuture<()> {
        let pending = encode_items(&self.1, &values)
            .and_then(|b| self.0.submit(StateRequestType::ListAddAll, Some(b)));
        Box::pin(async move {
            pending?.await?;
            Ok(())
        })
    }
}

struct PairCodec<MK, MV> {
    key: Serializer<MK>,
    val: Serializer<MV>,
}

impl<MK, MV> PairCodec<MK, MV> {
    fn encode(&self, entries: &[(MK, MV)]) -> Result<Bytes> {
        let pairs = entries
            .iter()
            .map(|(k, v)| Ok((serialize(&self.key, k)?, serialize(&self.val, v)?)))
            .collect::<Result<Vec<_>>>()?;
        pack_entries(pairs.iter().map(|(k, v)| (k, v)))
    }

    fn decode(&self, reply: Option<Bytes>) -> Result<Vec<(MK, MV)>> {
        let Some(bytes) = reply else {
            return Ok(Vec::new());
        };
        unpack_entries(&bytes)?
            .iter()
            .map(|(k, v)| Ok((deserialize(&self.key, k)?, deserialize(&self.val, v)?)))
            .collect()
    }
}

fn decode_bool(reply: Option<Bytes>) -> Result<bool> {
    match reply.as_deref() {
        Some([0]) => Ok(false),
        Some([1]) => Ok(true),
        _ => Err(RhError::new(ErrorCode::State, "invalid ForSt bool reply")),
    }
}

impl<K: Send + Sync, MK: Send + 'static, MV: Send + 'static> MapState<MK, MV>
    for TypedForStState<K, PairCodec<MK, MV>>
{
    fn get(&self, key: &MK) -> Result<Option<MV>> {
        let kb = serialize(&self.1.key, key)?;
        self.0
            .sync(StateRequestType::MapGet, Some(kb))?
            .map(|b| deserialize(&self.1.val, &b))
            .transpose()
    }

    fn put(&self, key: MK, value: MV) -> Result<()> {
        let bytes = self.1.encode(&[(key, value)])?;
        self.0.sync(StateRequestType::MapPut, Some(bytes)).map(drop)
    }

    fn put_all(&self, entries: Vec<(MK, MV)>) -> Result<()> {
        let bytes = self.1.encode(&entries)?;
        self.0
            .sync(StateRequestType::MapPutAll, Some(bytes))
            .map(drop)
    }

    fn remove(&self, key: &MK) -> Result<()> {
        let kb = serialize(&self.1.key, key)?;
        self.0.sync(StateRequestType::MapRemove, Some(kb)).map(drop)
    }

    fn contains(&self, key: &MK) -> Result<bool> {
        let kb = serialize(&self.1.key, key)?;
        decode_bool(self.0.sync(StateRequestType::MapContains, Some(kb))?)
    }

    fn entries(&self) -> Result<Vec<(MK, MV)>> {
        self.1.decode(self.0.sync(StateRequestType::MapIter, None)?)
    }

    fn keys(&self) -> Result<Vec<MK>> {
        decode_items(
            &self.1.key,
            self.0.sync(StateRequestType::MapIterKey, None)?,
        )
    }

    fn values(&self) -> Result<Vec<MV>> {
        decode_items(
            &self.1.val,
            self.0.sync(StateRequestType::MapIterValue, None)?,
        )
    }

    fn is_empty(&self) -> Result<bool> {
        decode_bool(self.0.sync(StateRequestType::MapIsEmpty, None)?)
    }
}

impl<K: Send + Sync, MK: Send + 'static, MV: Send + 'static> MapStateV2<MK, MV>
    for TypedForStState<K, PairCodec<MK, MV>>
{
    fn async_get(&self, key: MK) -> StateFuture<Option<MV>> {
        let val_ser = self.1.val.clone();
        let pending = serialize(&self.1.key, &key)
            .and_then(|kb| self.0.submit(StateRequestType::MapGet, Some(kb)));
        Box::pin(async move {
            pending?
                .await?
                .map(|b| deserialize(&val_ser, &b))
                .transpose()
        })
    }

    fn async_put(&self, key: MK, value: MV) -> StateFuture<()> {
        let pending = self
            .1
            .encode(&[(key, value)])
            .and_then(|b| self.0.submit(StateRequestType::MapPut, Some(b)));
        Box::pin(async move {
            pending?.await?;
            Ok(())
        })
    }

    fn async_put_all(&self, entries: Vec<(MK, MV)>) -> StateFuture<()> {
        let pending = self
            .1
            .encode(&entries)
            .and_then(|b| self.0.submit(StateRequestType::MapPutAll, Some(b)));
        Box::pin(async move {
            pending?.await?;
            Ok(())
        })
    }

    fn async_remove(&self, key: MK) -> StateFuture<()> {
        let pending = serialize(&self.1.key, &key)
            .and_then(|kb| self.0.submit(StateRequestType::MapRemove, Some(kb)));
        Box::pin(async move {
            pending?.await?;
            Ok(())
        })
    }

    fn async_contains(&self, key: MK) -> StateFuture<bool> {
        let pending = serialize(&self.1.key, &key)
            .and_then(|kb| self.0.submit(StateRequestType::MapContains, Some(kb)));
        Box::pin(async move { decode_bool(pending?.await?) })
    }

    fn async_entries(&self) -> StateFuture<StateItems<(MK, MV)>> {
        let codec = PairCodec {
            key: self.1.key.clone(),
            val: self.1.val.clone(),
        };
        let pending = self.0.submit(StateRequestType::MapIter, None);
        Box::pin(async move {
            let entries = codec.decode(pending?.await?)?;
            Ok(Box::new(VecStateItems(entries)) as StateItems<(MK, MV)>)
        })
    }

    fn async_keys(&self) -> StateFuture<StateItems<MK>> {
        let key_ser = self.1.key.clone();
        let pending = self.0.submit(StateRequestType::MapIterKey, None);
        Box::pin(async move {
            let keys = decode_items(&key_ser, pending?.await?)?;
            Ok(Box::new(VecStateItems(keys)) as StateItems<MK>)
        })
    }

    fn async_values(&self) -> StateFuture<StateItems<MV>> {
        let val_ser = self.1.val.clone();
        let pending = self.0.submit(StateRequestType::MapIterValue, None);
        Box::pin(async move {
            let vals = decode_items(&val_ser, pending?.await?)?;
            Ok(Box::new(VecStateItems(vals)) as StateItems<MV>)
        })
    }

    fn async_is_empty(&self) -> StateFuture<bool> {
        let pending = self.0.submit(StateRequestType::MapIsEmpty, None);
        Box::pin(async move { decode_bool(pending?.await?) })
    }
}

struct AppendForStCodec<I, O> {
    acc: Accumulator<I, O>,
    get_op: StateRequestType,
    add_op: StateRequestType,
}

impl<K: Send + Sync, I, O> AppendingState<I, O> for TypedForStState<K, AppendForStCodec<I, O>> {
    fn get(&self) -> Result<Option<O>> {
        self.0
            .sync(self.1.get_op, None)?
            .map(|b| (self.1.acc.result)(&b))
            .transpose()
    }

    fn add(&self, value: I) -> Result<()> {
        let cur = self.0.sync(self.1.get_op, None)?;
        let next = (self.1.acc.add)(cur.as_deref(), value)?;
        self.0.sync(self.1.add_op, Some(next)).map(drop)
    }
}

impl<K: Send + Sync + 'static, I: Send + 'static, O: Send + 'static> AppendingStateV2<I, O>
    for TypedForStState<K, AppendForStCodec<I, O>>
{
    fn async_get(&self) -> StateFuture<Option<O>> {
        let result_fn = self.1.acc.result.clone();
        let pending = self.0.submit(self.1.get_op, None);
        Box::pin(async move { pending?.await?.map(|b| result_fn(&b)).transpose() })
    }

    fn async_add(&self, value: I) -> StateFuture<()> {
        let pending = self.0.target().and_then(|target| {
            let read = target.submit(self.1.get_op, None)?;
            Ok((target, read))
        });
        let add_fn = self.1.acc.add.clone();
        let add_op = self.1.add_op;
        Box::pin(async move {
            let (target, read) = pending?;
            let current = read.await?;
            let updated = add_fn(current.as_deref(), value)?;
            target.submit(add_op, Some(updated))?.await?;
            Ok(())
        })
    }
}

/// Asynchronous ForSt keyed state backend driving [`ForStStateExecutor`] +
/// [`ForStStateRequestClassifier`] and emitting canonical FKGS snapshots/savepoints.
pub struct EmbeddedForStKeyedBackend<K> {
    database: Arc<EmbeddedForStDatabase<K>>,
    range: KeyGroupRange,
    binding: Arc<Mutex<ForStBinding<K>>>,
}

impl<K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static> EmbeddedForStKeyedBackend<K> {
    pub fn database(&self) -> &Arc<EmbeddedForStDatabase<K>> {
        &self.database
    }

    pub fn snapshot_with_type(
        &mut self,
        barrier: CheckpointBarrier,
        _kind: CheckpointType,
        factory: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<SnapshotResult<Arc<dyn KeyedStateHandle>>> {
        match self.sync_prepare_resources(barrier.id) {
            Ok(frozen) => self.async_snapshot(frozen, barrier, factory),
            Err(err) => Box::pin(async move { Err(err) }),
        }
    }

    fn make_view<N, D: StateDescriptor>(
        &self,
        namespace: N,
        ns_ser: Serializer<N>,
        descriptor: &D,
    ) -> Result<ForStView<K>> {
        let ns = serialize(&ns_ser, &namespace)?;
        self.database.register_state(descriptor.name(), D::KIND)?;
        Ok(ForStView {
            binding: self.binding.clone(),
            name: descriptor.name().to_owned(),
            namespace: ns,
        })
    }
}

impl<K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static> AsyncKeyedStateBackend<K>
    for EmbeddedForStKeyedBackend<K>
{
    type Executor = ForStStateExecutor<K>;

    fn setup(&mut self, handler: Arc<dyn StateRequestHandler<K>>) -> Result<()> {
        self.binding.lock().unwrap().handler = Some(handler);
        Ok(())
    }

    fn create_state_executor(&self) -> Result<Self::Executor> {
        Ok(ForStStateExecutor {
            database: self.database.clone(),
        })
    }

    fn key_group_range(&self) -> KeyGroupRange {
        self.range
    }

    fn switch_context(&mut self, context: Option<Arc<RecordContext<K>>>) {
        self.binding.lock().unwrap().context = context;
    }

    fn dispose(&mut self) -> Result<()> {
        {
            let mut guard = self.binding.lock().unwrap();
            guard.handler = None;
            guard.context = None;
        }
        self.database.shutdown()
    }

    fn get_value_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v2::ValueStateDescriptor<T>,
    ) -> Result<Arc<dyn ValueStateV2<T>>> {
        Ok(Arc::new(TypedForStState(
            self.make_view(namespace, namespace_serializer, descriptor)?,
            descriptor.serializer.clone(),
        )))
    }

    fn get_list_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v2::ListStateDescriptor<T>,
    ) -> Result<Arc<dyn ListStateV2<T>>> {
        Ok(Arc::new(TypedForStState(
            self.make_view(namespace, namespace_serializer, descriptor)?,
            descriptor.element_serializer.clone(),
        )))
    }

    fn get_map_state<
        N: 'static + Send + Sync,
        MK: 'static + Send + Sync,
        MV: 'static + Send + Sync,
    >(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v2::MapStateDescriptor<MK, MV>,
    ) -> Result<Arc<dyn MapStateV2<MK, MV>>> {
        Ok(Arc::new(TypedForStState(
            self.make_view(namespace, namespace_serializer, descriptor)?,
            PairCodec {
                key: descriptor.key_serializer.clone(),
                val: descriptor.value_serializer.clone(),
            },
        )))
    }

    fn get_reducing_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v2::ReducingStateDescriptor<T>,
    ) -> Result<Arc<dyn AppendingStateV2<T, T>>> {
        Ok(Arc::new(TypedForStState(
            self.make_view(namespace, namespace_serializer, descriptor)?,
            AppendForStCodec {
                acc: Accumulator::reducing(
                    descriptor.serializer.clone(),
                    descriptor.reduce.clone(),
                ),
                get_op: StateRequestType::ReducingGet,
                add_op: StateRequestType::ReducingAdd,
            },
        )))
    }

    fn get_aggregating_state<
        N: 'static + Send + Sync,
        I: 'static + Send + Sync,
        A: 'static + Send + Sync,
        O: 'static + Send + Sync,
    >(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v2::AggregatingStateDescriptor<I, A, O>,
    ) -> Result<Arc<dyn AppendingStateV2<I, O>>> {
        Ok(Arc::new(TypedForStState(
            self.make_view(namespace, namespace_serializer, descriptor)?,
            AppendForStCodec {
                acc: Accumulator::aggregating(
                    descriptor.serializer.clone(),
                    descriptor.aggregate.clone(),
                ),
                get_op: StateRequestType::AggregatingGet,
                add_op: StateRequestType::AggregatingAdd,
            },
        )))
    }
}

impl<K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static> SnapshotStrategy
    for EmbeddedForStKeyedBackend<K>
{
    type Resources = KeyedStore;
    type Handle = Arc<dyn KeyedStateHandle>;

    fn sync_prepare_resources(&mut self, _checkpoint_id: u64) -> Result<Self::Resources> {
        self.database.freeze()
    }

    fn async_snapshot(
        &self,
        resources: Self::Resources,
        _barrier: CheckpointBarrier,
        stream_factory: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<SnapshotResult<Self::Handle>> {
        resources.snapshot(stream_factory)
    }
}

impl<K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static> CheckpointListener
    for EmbeddedForStKeyedBackend<K>
{
    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) -> Result<()> {
        self.database.persist_checkpoint_marker(checkpoint_id)
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) -> Result<()> {
        self.database.abort_checkpoint_marker(checkpoint_id)
    }
}

/// Factory implementing [`AsyncStateBackend`] with [`ForStMemoryConfiguration`]
/// and [`ForStConfigurableOptions`] / [`ForStTuning`] validation.
#[derive(Debug, Clone)]
pub struct EmbeddedForStStateBackend {
    pub local_base_dir: PathBuf,
    pub memory: ForStMemoryConfiguration,
    pub options: ForStOptions,
    pub tuning: ForStTuning,
}

impl EmbeddedForStStateBackend {
    pub fn new(local_base_dir: PathBuf, incremental_checkpoints: bool) -> Self {
        Self {
            local_base_dir,
            memory: ForStMemoryConfiguration::default(),
            options: ForStOptions::default().with_incremental_checkpoints(incremental_checkpoints),
            tuning: ForStTuning::default(),
        }
    }

    pub fn with_configurable_options(
        mut self,
        configurable: ForStConfigurableOptions,
    ) -> Result<Self> {
        self.tuning = configurable.to_tuning()?;
        self.options = ForStOptions::default()
            .with_incremental_checkpoints(configurable.incremental_checkpoints);
        Ok(self)
    }

    pub fn restore_savepoint_shard<K>(
        &self,
        mut parameters: KeyedBackendParameters<K>,
    ) -> Result<EmbeddedForStKeyedBackend<K>>
    where
        K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static,
    {
        parameters.validate()?;
        let target = parameters.key_group_range;
        let mut selected = Vec::new();
        for handle in parameters.restore_handles {
            if handle.as_key_groups().is_none() {
                return Err(RhError::new(
                    ErrorCode::Checkpoint,
                    "expected canonical FKGS savepoint handle",
                ));
            }
            if let Some(part) = handle.intersection(target) {
                selected.push(part);
            }
        }
        selected.sort_unstable_by_key(|part| part.key_group_range().start());
        if !selected
            .iter()
            .flat_map(|part| part.key_group_range().iter())
            .eq(target.iter())
        {
            return Err(RhError::new(
                ErrorCode::Checkpoint,
                "missing or overlapping savepoint key groups for ForSt shard",
            ));
        }
        parameters.restore_handles = selected;
        self.create_async_keyed_state_backend(parameters)
    }
}

impl<K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static> AsyncStateBackend<K>
    for EmbeddedForStStateBackend
{
    type Keyed = EmbeddedForStKeyedBackend<K>;

    fn create_async_keyed_state_backend(
        &self,
        parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Keyed> {
        self.memory.validate()?;
        self.tuning.validate()?;
        let range = parameters.key_group_range;
        let database = Arc::new(EmbeddedForStDatabase::open(
            self.local_base_dir.clone(),
            parameters,
            self.options,
            self.tuning,
        )?);
        Ok(EmbeddedForStKeyedBackend {
            database,
            range,
            binding: Arc::new(Mutex::new(ForStBinding {
                handler: None,
                context: None,
            })),
        })
    }
}

/// Polymorphic subtask shard across the 3 state backends.
pub enum ManagedShard {
    HashMap(HashMapKeyedStateBackend<i32>),
    RocksDb(LocalRocksDBKeyedStateBackend<i32>),
    ForSt(EmbeddedForStKeyedBackend<i32>),
}

impl ManagedShard {
    pub fn kind(&self) -> BackendKind {
        match self {
            Self::HashMap(_) => BackendKind::HashMap,
            Self::RocksDb(_) => BackendKind::RocksDb,
            Self::ForSt(_) => BackendKind::ForSt,
        }
    }

    pub fn key_group_range(&self) -> KeyGroupRange {
        match self {
            Self::HashMap(b) => b.key_group_range(),
            Self::RocksDb(b) => b.key_group_range(),
            Self::ForSt(b) => b.key_group_range(),
        }
    }

    pub fn notify_complete(&mut self, checkpoint_id: u64) -> Result<()> {
        match self {
            Self::HashMap(b) => b.notify_checkpoint_complete(checkpoint_id),
            Self::RocksDb(b) => b.notify_checkpoint_complete(checkpoint_id),
            Self::ForSt(b) => b.notify_checkpoint_complete(checkpoint_id),
        }
    }

    pub fn notify_aborted(&mut self, checkpoint_id: u64) -> Result<()> {
        match self {
            Self::HashMap(b) => b.notify_checkpoint_aborted(checkpoint_id),
            Self::RocksDb(b) => b.notify_checkpoint_aborted(checkpoint_id),
            Self::ForSt(b) => b.notify_checkpoint_aborted(checkpoint_id),
        }
    }

    pub fn dispose(&mut self) -> Result<()> {
        match self {
            Self::HashMap(b) => b.dispose(),
            Self::RocksDb(b) => b.dispose(),
            Self::ForSt(b) => b.dispose(),
        }
    }
}

/// Summary of state verified and mutated across a parallel shard set for one round.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerRoundSummary {
    pub parallelism: u16,
    pub round: i32,
    pub keys_updated: usize,
    pub balances_by_key: BTreeMap<i32, i32>,
}

/// End-to-end state backend test matrix harness rooted in a [`TempDirGuard`].
pub struct StateMatrixHarness {
    temp_dir: TempDirGuard,
    pub job_id: JobID,
    pub operator_id: OperatorID,
    pub max_parallelism: u16,
}

impl StateMatrixHarness {
    pub fn new(prefix: &str, max_parallelism: u16) -> Result<Self> {
        KeyGroupRangeAssignment::check_parallelism_preconditions(max_parallelism.into())?;
        let temp_dir = TempDirGuard::new(prefix)?;
        Ok(Self {
            temp_dir,
            job_id: JobID::from_bytes([0x11; 16]),
            operator_id: OperatorID::from_bytes([0x22; 16]),
            max_parallelism,
        })
    }

    pub fn root(&self) -> &Path {
        self.temp_dir.path()
    }

    pub fn storage(&self, subdir: &str) -> Result<FsCheckpointStorage> {
        let chk = self.temp_dir.child(format!("{subdir}/checkpoints"))?;
        let sp = self.temp_dir.child(format!("{subdir}/savepoints"))?;
        fs::create_dir_all(chk.as_path())?;
        fs::create_dir_all(sp.as_path())?;
        FsCheckpointStorage::new(
            Default::default(),
            &file_uri(chk.as_path())?,
            Some(&file_uri(sp.as_path())?),
            0, // Force on-disk state files so file handles and sizes are always exercised.
            4096,
        )
    }

    /// Open `parallelism` shards for `backend`, optionally restoring & rescaling from a
    /// persisted checkpoint or canonical FKGS savepoint on disk.
    pub fn open_shards(
        &self,
        backend: BackendKind,
        work_subdir: &str,
        parallelism: u16,
        restored: Option<(&StoredCompletedCheckpoint, CheckpointType)>,
    ) -> Result<Vec<ManagedShard>> {
        if !(1..=self.max_parallelism).contains(&parallelism) {
            return Err(RhError::new(ErrorCode::Config, "invalid shard parallelism"));
        }
        let work_dir = self.temp_dir.child(work_subdir)?.as_path().to_owned();
        fs::create_dir_all(&work_dir)?;

        let mut rescaled = match restored {
            Some((checkpoint, _)) => {
                let source_states = checkpoint
                    .operator_states
                    .get(&self.operator_id)
                    .ok_or_else(|| {
                        RhError::new(ErrorCode::Checkpoint, "missing operator state in metadata")
                    })?;
                if source_states
                    .values()
                    .all(|s| s.managed_keyed_state.is_empty())
                {
                    return Err(RhError::new(
                        ErrorCode::Checkpoint,
                        "missing managed keyed state",
                    ));
                }
                Some(rescale_operator_state(
                    source_states,
                    self.max_parallelism,
                    parallelism,
                )?)
            }
            None => None,
        };

        let is_savepoint = restored.is_some_and(|(_, kind)| kind == CheckpointType::Savepoint);
        let mut shards = Vec::with_capacity(usize::from(parallelism));
        for subtask in 0..parallelism {
            let range = KeyGroupRangeAssignment::compute_key_group_range_for_operator_index(
                i32::from(self.max_parallelism),
                i32::from(parallelism),
                i32::from(subtask),
            )?;
            let restore_handles = match &mut rescaled {
                Some(map) => map
                    .remove(&SubtaskIndex(u32::from(subtask)))
                    .map(|s| s.managed_keyed_state)
                    .unwrap_or_default(),
                None => Vec::new(),
            };
            let params = KeyedBackendParameters {
                operator_id: self.operator_id,
                key_group_range: range,
                max_parallelism: i32::from(self.max_parallelism),
                key_serializer: Arc::new(IntSerializer),
                memory_manager: Arc::new(MemoryManager::new(1 << 20)),
                restore_handles,
            };
            let shard = match backend {
                BackendKind::HashMap => ManagedShard::HashMap(
                    HashMapStateBackend::default().create_keyed_state_backend(params)?,
                ),
                BackendKind::RocksDb => {
                    let configurable = RocksDBConfigurableOptions::from_config([
                        ("execution.checkpointing.incremental", "true"),
                        ("state.backend.rocksdb.writebuffer.size", "64kb"),
                        ("state.backend.rocksdb.thread.num", "2"),
                    ])?;
                    let rocks = RocksDBStateBackend::embedded(RocksDBOptions {
                        incremental_checkpoints: true,
                        local_db_paths: vec![work_dir.join("rocks_local")],
                        ..Default::default()
                    })
                    .with_configurable_options(configurable);
                    let db = if is_savepoint {
                        rocks.restore_savepoint_shard(params)?
                    } else {
                        rocks.create_keyed_state_backend(params)?
                    };
                    ManagedShard::RocksDb(db)
                }
                BackendKind::ForSt => {
                    let configurable = ForStConfigurableOptions::from_config([
                        ("execution.checkpointing.incremental", "true"),
                        ("state.backend.forst.write-batch-size", "64kb"),
                        ("state.backend.forst.executor.read-io-parallelism", "2"),
                    ])?;
                    let forst = EmbeddedForStStateBackend::new(work_dir.join("forst_local"), true)
                        .with_configurable_options(configurable)?;
                    let db = if is_savepoint {
                        forst.restore_savepoint_shard(params)?
                    } else {
                        forst.create_async_keyed_state_backend(params)?
                    };
                    ManagedShard::ForSt(db)
                }
            };
            shards.push(shard);
        }
        Ok(shards)
    }

    /// Verify all keys carry exact `round - 1` state (`ValueState`, `ListState`, `MapState`,
    /// `ReducingState`), apply `round`, and re-verify `round`.
    pub async fn apply_and_verify_round(
        &self,
        shards: &mut [ManagedShard],
        keys: std::ops::Range<i32>,
        round: i32,
    ) -> Result<LedgerRoundSummary> {
        let parallelism = shards.len() as i32;
        let max_p = i32::from(self.max_parallelism);
        let int_ser = || Arc::new(IntSerializer);
        let mut balances_by_key = BTreeMap::new();
        let mut keys_updated = 0usize;

        for (subtask_idx, shard) in shards.iter_mut().enumerate() {
            match shard {
                ManagedShard::HashMap(db) => {
                    verify_and_apply_sync_backend(
                        db,
                        subtask_idx as i32,
                        parallelism,
                        max_p,
                        keys.clone(),
                        round,
                        &mut keys_updated,
                        &mut balances_by_key,
                    )?;
                }
                ManagedShard::RocksDb(db) => {
                    verify_and_apply_sync_backend(
                        db,
                        subtask_idx as i32,
                        parallelism,
                        max_p,
                        keys.clone(),
                        round,
                        &mut keys_updated,
                        &mut balances_by_key,
                    )?;
                }
                ManagedShard::ForSt(db) => {
                    let aec = Arc::new(AsyncExecutionController::new(
                        db.create_state_executor()?,
                        max_p,
                        NonZeroUsize::new(4).unwrap(),
                    )?);
                    db.setup(aec.clone())?;
                    let balance = db.get_value_state(
                        0,
                        int_ser(),
                        &v2::ValueStateDescriptor::new("balance", int_ser()),
                    )?;
                    let history = db.get_list_state(
                        0,
                        int_ser(),
                        &v2::ListStateDescriptor::new("history", int_ser()),
                    )?;
                    let ledger = db.get_map_state(
                        0,
                        int_ser(),
                        &v2::MapStateDescriptor::new("ledger", int_ser(), int_ser()),
                    )?;
                    let running_sum = db.get_reducing_state(
                        0,
                        int_ser(),
                        &v2::ReducingStateDescriptor::new(
                            "running_sum",
                            int_ser(),
                            Arc::new(|a, b| Ok(a + b)),
                        ),
                    )?;

                    for key in keys.clone() {
                        let owner = KeyGroupRangeAssignment::assign_key_to_parallel_operator(
                            &key,
                            max_p,
                            parallelism,
                        )?;
                        if owner != subtask_idx as i32 {
                            continue;
                        }
                        let ctx = aec.build_context(Arc::new(key), key, 0)?;
                        db.switch_context(Some(ctx.clone()));

                        assert_key_v1_view(
                            key,
                            round - 1,
                            balance.as_ref(),
                            history.as_ref(),
                            ledger.as_ref(),
                            running_sum.as_ref(),
                        )?;

                        let change = round_delta(key, round);
                        let prev = balance.value()?.unwrap_or_default();
                        let next_total = prev + change;
                        let f_val = balance.async_update(next_total);
                        let f_list = history.async_add(change);
                        let f_map = ledger.async_put(round, change);
                        let f_red = running_sum.async_add(change);
                        // The first batch includes the accumulator read. Polling the
                        // reduction queues its dependent write in a partial batch.
                        let updates = async { tokio::try_join!(f_val, f_list, f_map, f_red) };
                        tokio::pin!(updates);
                        loop {
                            while let Some(batch) = aec.trigger_if_needed(true)? {
                                batch.await?;
                            }
                            tokio::select! {
                                biased;
                                result = &mut updates => { result?; break; }
                                _ = tokio::task::yield_now() => {}
                            }
                        }

                        assert_key_v1_view(
                            key,
                            round,
                            balance.as_ref(),
                            history.as_ref(),
                            ledger.as_ref(),
                            running_sum.as_ref(),
                        )?;
                        aec.dispose_context(&ctx)?;
                        keys_updated += 1;
                        balances_by_key.insert(key, next_total);
                    }
                    db.switch_context(None);
                    if aec.in_flight_record_count() != 0 {
                        return Err(RhError::new(
                            ErrorCode::State,
                            "ForSt AEC retained in-flight contexts after round",
                        ));
                    }
                }
            }
        }

        Ok(LedgerRoundSummary {
            parallelism: shards.len() as u16,
            round,
            keys_updated,
            balances_by_key,
        })
    }

    pub async fn snapshot_to_disk(
        &self,
        shards: &mut [ManagedShard],
        storage: &FsCheckpointStorage,
        checkpoint_id: u64,
        kind: CheckpointType,
        savepoint_subdir: Option<&str>,
    ) -> Result<(PathBuf, StoredCompletedCheckpoint)> {
        use flink_state::CheckpointStorageAccess;

        let access = storage.create_access();
        let barrier = CheckpointBarrier {
            id: checkpoint_id,
            timestamp: checkpoint_id as i64 * 1_000,
            options: BarrierOptions::Aligned,
        };

        let explicit_savepoint_target = match (kind, savepoint_subdir) {
            (CheckpointType::Savepoint, Some(sub)) => {
                let p = self.temp_dir.child(sub)?;
                if let Some(parent) = p.as_path().parent() {
                    fs::create_dir_all(parent)?;
                }
                Some(p)
            }
            _ => None,
        };

        let loc_ref = match kind {
            CheckpointType::Checkpoint => {
                access.initialize_location_for_checkpoint(checkpoint_id)?
            }
            CheckpointType::Savepoint => {
                access.initialize_location_for_savepoint(checkpoint_id, None)?
            }
        };
        let location = access.storage_location(checkpoint_id, &loc_ref)?;
        let factory: Arc<dyn CheckpointStreamFactory> = Arc::new(location.clone());

        let mut subtasks = HashMap::with_capacity(shards.len());
        for (idx, shard) in shards.iter_mut().enumerate() {
            let snap_future = match shard {
                ManagedShard::HashMap(db) => {
                    let frozen = db.sync_prepare_resources(checkpoint_id)?;
                    db.async_snapshot(frozen, barrier, factory.clone())
                }
                ManagedShard::RocksDb(db) => db.snapshot_with_type(barrier, kind, factory.clone()),
                ManagedShard::ForSt(db) => db.snapshot_with_type(barrier, kind, factory.clone()),
            };
            let SnapshotResult::Snapshot {
                job_manager_owned_snapshot: handle,
                ..
            } = snap_future.await?
            else {
                return Err(RhError::new(
                    ErrorCode::Checkpoint,
                    "expected non-empty keyed snapshot",
                ));
            };
            subtasks.insert(
                SubtaskIndex(idx as u32),
                OperatorSubtaskState {
                    managed_keyed_state: vec![handle],
                    ..Default::default()
                },
            );
        }

        let payload = CompletedCheckpointPayload {
            job_id: self.job_id,
            checkpoint_id,
            timestamp: barrier.timestamp,
            completion_timestamp: barrier.timestamp + 5,
            operator_states: HashMap::from([(self.operator_id, subtasks)]),
        };

        let stored = match explicit_savepoint_target {
            Some(target_fs_path) => {
                let store = StandaloneCompletedCheckpointStore::new(2)?;
                store.save_savepoint(payload, &target_fs_path)?
            }
            None => location.finalize_checkpoint(payload, kind)?,
        };

        for shard in shards.iter_mut() {
            shard.notify_complete(checkpoint_id)?;
        }

        let local_dir = strip_file_scheme(&stored.external_pointer);
        let raw_meta = fs::read(local_dir.join("_metadata"))?;
        let (decoded_kind, decoded) = decode_checkpoint_metadata_with_type(&raw_meta)?;
        if decoded_kind != kind {
            return Err(RhError::new(
                ErrorCode::Checkpoint,
                "persisted metadata kind mismatch",
            ));
        }
        if decoded.metadata_handle.state_size() != raw_meta.len() as u64 {
            return Err(RhError::new(
                ErrorCode::Checkpoint,
                "metadata length mismatch",
            ));
        }
        Ok((local_dir, decoded))
    }
}

fn strip_file_scheme(uri_or_path: &str) -> PathBuf {
    PathBuf::from(uri_or_path.strip_prefix("file://").unwrap_or(uri_or_path))
}

#[allow(clippy::too_many_arguments)]
fn verify_and_apply_sync_backend<B: KeyedStateBackend<i32>>(
    db: &mut B,
    subtask_idx: i32,
    parallelism: i32,
    max_parallelism: i32,
    keys: std::ops::Range<i32>,
    round: i32,
    keys_updated: &mut usize,
    balances_by_key: &mut BTreeMap<i32, i32>,
) -> Result<()> {
    let int_ser = || Arc::new(IntSerializer);
    let balance = db.get_value_state(
        0,
        int_ser(),
        &v1::ValueStateDescriptor::new("balance", int_ser()),
    )?;
    let history = db.get_list_state(
        0,
        int_ser(),
        &v1::ListStateDescriptor::new("history", int_ser()),
    )?;
    let ledger = db.get_map_state(
        0,
        int_ser(),
        &v1::MapStateDescriptor::new("ledger", int_ser(), int_ser()),
    )?;
    let running_sum = db.get_reducing_state(
        0,
        int_ser(),
        &v1::ReducingStateDescriptor::new("running_sum", int_ser(), Arc::new(|a, b| Ok(a + b))),
    )?;

    for key in keys {
        let owner = KeyGroupRangeAssignment::assign_key_to_parallel_operator(
            &key,
            max_parallelism,
            parallelism,
        )?;
        if owner != subtask_idx {
            if db.set_current_key(key).is_ok() {
                return Err(RhError::new(
                    ErrorCode::State,
                    "out-of-range key must be rejected by set_current_key",
                ));
            }
            continue;
        }
        db.set_current_key(key)?;
        assert_key_v1_view(
            key,
            round - 1,
            balance.as_ref(),
            history.as_ref(),
            ledger.as_ref(),
            running_sum.as_ref(),
        )?;

        let change = round_delta(key, round);
        let next_total = balance.value()?.unwrap_or_default() + change;
        balance.update(next_total)?;
        history.add(change)?;
        ledger.put(round, change)?;
        running_sum.add(change)?;

        assert_key_v1_view(
            key,
            round,
            balance.as_ref(),
            history.as_ref(),
            ledger.as_ref(),
            running_sum.as_ref(),
        )?;
        *keys_updated += 1;
        balances_by_key.insert(key, next_total);
    }
    Ok(())
}

fn assert_key_v1_view(
    key: i32,
    rounds: i32,
    balance: &(impl ValueState<i32> + ?Sized),
    history: &(impl ListState<i32> + ?Sized),
    ledger: &(impl MapState<i32, i32> + ?Sized),
    running_sum: &(impl AppendingState<i32, i32> + ?Sized),
) -> Result<()> {
    let (exp_total, exp_hist, exp_map) = expected_ledger_for_key(key, rounds);
    if balance.value()? != exp_total {
        return Err(RhError::new(
            ErrorCode::State,
            format!("ValueState mismatch for key {key} at round {rounds}"),
        ));
    }
    if running_sum.get()? != exp_total {
        return Err(RhError::new(
            ErrorCode::State,
            format!("ReducingState mismatch for key {key} at round {rounds}"),
        ));
    }
    if history.get()? != exp_hist {
        return Err(RhError::new(
            ErrorCode::State,
            format!("ListState mismatch for key {key} at round {rounds}"),
        ));
    }
    let mut actual_entries = ledger.entries()?;
    actual_entries.sort_unstable();
    if actual_entries != exp_map {
        return Err(RhError::new(
            ErrorCode::State,
            format!("MapState mismatch for key {key} at round {rounds}"),
        ));
    }
    Ok(())
}

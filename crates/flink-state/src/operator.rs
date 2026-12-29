//! Operator lists are partitioned by element. A broadcast map is one partition.
use crate::{
    storage::{
        blocking_io, header, invalid, put_bytes, put_entries, put_len, read_stream, seal,
        write_stream, Reader, StateData,
    },
    typed::{Access, MapSerializers, Typed},
    CheckpointBarrier, CheckpointStreamFactory, DistributionMode, OperatorStateBackend,
    OperatorStateHandle, SnapshotResult, SnapshotStrategy, StateMetaInfo,
};
use bytes::Bytes;
use flink_core::{state::v1, ListState, MapState, StateFuture};
use parking_lot::Mutex;
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::FileSystem;
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

const MAGIC: &[u8; 4] = b"FOPS";

#[derive(Default, Clone)]
pub struct OperatorSnapshot {
    states: BTreeMap<String, (DistributionMode, StateData)>,
}

impl OperatorSnapshot {
    fn register(&mut self, name: &str, mode: DistributionMode) -> Result<&mut StateData> {
        let (existing, data) = self.states.entry(name.into()).or_insert_with(|| {
            let data = match mode {
                DistributionMode::Broadcast => StateData::Map(BTreeMap::new()),
                _ => StateData::List(Vec::new()),
            };
            (mode, data)
        });
        if *existing != mode {
            return Err(RhError::new(
                ErrorCode::State,
                "operator state distribution mode mismatch",
            ));
        }
        Ok(data)
    }

    fn write(
        self,
        factory: &dyn CheckpointStreamFactory,
    ) -> Result<SnapshotResult<OperatorStateHandle>> {
        if self.states.is_empty() {
            return Ok(SnapshotResult::Empty);
        }
        let mut out = header(MAGIC);
        let mut metadata = HashMap::new();
        put_len(&mut out, self.states.len())?;
        for (name, (mode, data)) in self.states {
            put_bytes(&mut out, name.as_bytes())?;
            out.push(match mode {
                DistributionMode::SplitDistribute => 0,
                DistributionMode::Union => 1,
                DistributionMode::Broadcast => 2,
            });
            let mut offsets = Vec::new();
            match data {
                StateData::List(values) => {
                    put_len(&mut out, values.len())?;
                    for value in values {
                        offsets.push(out.len() as u64);
                        put_bytes(&mut out, &value)?;
                    }
                }
                StateData::Map(entries) => {
                    offsets.push(out.len() as u64);
                    put_entries(&mut out, entries.iter())?;
                }
                StateData::Scalar(_) => return Err(invalid("unexpected scalar operator state")),
            }
            metadata.insert(
                name,
                StateMetaInfo {
                    offsets,
                    distribution_mode: mode,
                },
            );
        }
        seal(&mut out);
        let delegate = write_stream(factory, &out)?;
        Ok(SnapshotResult::Snapshot {
            job_manager_owned_snapshot: OperatorStateHandle {
                state_name_to_partition_offsets: metadata,
                delegate,
            },
            task_local_snapshot: None,
        })
    }

    fn restore(&mut self, fs: &dyn FileSystem, handle: OperatorStateHandle) -> Result<()> {
        let data = read_stream(fs, &handle.delegate)?;
        let mut input = Reader::checked(&data, MAGIC)?;
        let body_len = data.len() - 4;
        let mut requested = handle.state_name_to_partition_offsets;
        for _ in 0..input.u32()? {
            let name = input.name()?;
            let mode = match input.byte()? {
                0 => DistributionMode::SplitDistribute,
                1 => DistributionMode::Union,
                2 => DistributionMode::Broadcast,
                _ => return Err(invalid("unknown operator distribution mode")),
            };
            let selection = requested.remove(name);
            if selection
                .as_ref()
                .is_some_and(|meta| meta.distribution_mode != mode)
            {
                return Err(invalid("operator state mode does not match handle"));
            }
            if mode == DistributionMode::Broadcast {
                let offset = (body_len - input.0.len()) as u64;
                let entries = input.entries()?;
                if let Some(meta) = selection {
                    if meta.offsets != [offset] {
                        return Err(invalid("invalid broadcast partition offset"));
                    }
                    self.register(name, mode)?.map()?.extend(entries);
                }
            } else {
                // Repartitioned handles may name only a subset of the original
                // list. Check each offset against an actual element boundary.
                let mut partitions = HashMap::new();
                for _ in 0..input.u32()? {
                    let offset = (body_len - input.0.len()) as u64;
                    let value = input.bytes()?;
                    if selection.is_some() {
                        partitions.insert(offset, value);
                    }
                }
                if let Some(meta) = selection {
                    let list = self.register(name, mode)?.list()?;
                    for offset in meta.offsets {
                        let value = partitions
                            .remove(&offset)
                            .ok_or_else(|| invalid("invalid list partition offset"))?;
                        list.push(Bytes::copy_from_slice(value));
                    }
                }
            }
        }
        if !requested.is_empty() {
            return Err(invalid("operator state missing from snapshot"));
        }
        input.finish()
    }
}

struct OperatorCell {
    backend: Arc<Mutex<Option<OperatorSnapshot>>>,
    name: String,
}

fn disposed() -> RhError {
    RhError::new(ErrorCode::State, "operator backend disposed")
}

impl Access for OperatorCell {
    fn with<R>(&self, action: impl FnOnce(&mut StateData) -> Result<R>) -> Result<R> {
        let mut backend = self.backend.lock();
        let state = backend
            .as_mut()
            .ok_or_else(disposed)?
            .states
            .get_mut(&self.name)
            .ok_or_else(disposed)?;
        action(&mut state.1)
    }
}

pub struct DefaultOperatorStateBackend {
    backend: Arc<Mutex<Option<OperatorSnapshot>>>,
}

impl Default for DefaultOperatorStateBackend {
    fn default() -> Self {
        Self {
            backend: Arc::new(Mutex::new(Some(OperatorSnapshot::default()))),
        }
    }
}

impl DefaultOperatorStateBackend {
    pub fn new(fs: Arc<dyn FileSystem>, restore_handles: Vec<OperatorStateHandle>) -> Result<Self> {
        let mut snapshot = OperatorSnapshot::default();
        for handle in restore_handles {
            snapshot.restore(fs.as_ref(), handle)?;
        }
        Ok(Self {
            backend: Arc::new(Mutex::new(Some(snapshot))),
        })
    }

    fn cell(&self, name: &str, mode: DistributionMode) -> Result<OperatorCell> {
        self.backend
            .lock()
            .as_mut()
            .ok_or_else(disposed)?
            .register(name, mode)?;
        Ok(OperatorCell {
            backend: self.backend.clone(),
            name: name.into(),
        })
    }
}

impl OperatorStateBackend for DefaultOperatorStateBackend {
    fn get_list_state<T: 'static + Send + Sync>(
        &mut self,
        descriptor: &v1::ListStateDescriptor<T>,
    ) -> Result<Arc<dyn ListState<T>>> {
        Ok(Arc::new(Typed(
            self.cell(&descriptor.name, DistributionMode::SplitDistribute)?,
            descriptor.element_serializer.clone(),
        )))
    }

    fn get_union_list_state<T: 'static + Send + Sync>(
        &mut self,
        descriptor: &v1::ListStateDescriptor<T>,
    ) -> Result<Arc<dyn ListState<T>>> {
        Ok(Arc::new(Typed(
            self.cell(&descriptor.name, DistributionMode::Union)?,
            descriptor.element_serializer.clone(),
        )))
    }

    fn get_broadcast_state<K: 'static + Send + Sync, V: 'static + Send + Sync>(
        &mut self,
        descriptor: &v1::MapStateDescriptor<K, V>,
    ) -> Result<Arc<dyn MapState<K, V>>> {
        Ok(Arc::new(Typed(
            self.cell(&descriptor.name, DistributionMode::Broadcast)?,
            MapSerializers {
                key: descriptor.key_serializer.clone(),
                value: descriptor.value_serializer.clone(),
            },
        )))
    }

    fn dispose(&mut self) -> Result<()> {
        self.backend.lock().take();
        Ok(())
    }
}

impl SnapshotStrategy for DefaultOperatorStateBackend {
    type Resources = OperatorSnapshot;
    type Handle = OperatorStateHandle;

    fn sync_prepare_resources(&mut self, _checkpoint_id: u64) -> Result<Self::Resources> {
        self.backend.lock().clone().ok_or_else(disposed)
    }

    fn async_snapshot(
        &self,
        resources: Self::Resources,
        _barrier: CheckpointBarrier,
        factory: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<SnapshotResult<Self::Handle>> {
        blocking_io(move || resources.write(factory.as_ref()))
    }
}

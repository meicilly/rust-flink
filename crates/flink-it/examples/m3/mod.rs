//! Concrete backend wiring shared by the example and integration tests.
use flink_core::{
    state::v1, IntSerializer, KeyGroupRange, LongSerializer, OperatorID, Serializer,
    StringSerializer,
};
use flink_it::bench::{self, Counts, Metrics};
use flink_state::{KeyedBackendParameters, KeyedStateBackend, MemoryManager, StateBackend};
use flink_state_rocksdb::{RocksDBOptions, RocksDBStateBackend};
use rh_common_error::Result;
use std::{io::BufRead, path::Path, sync::Arc};

pub fn embedded(root: &Path) -> RocksDBStateBackend {
    RocksDBStateBackend::embedded(RocksDBOptions {
        local_db_paths: vec![root.to_owned()],
        ..Default::default()
    })
}

fn parameters<K>(key_serializer: Serializer<K>) -> Result<KeyedBackendParameters<K>> {
    Ok(KeyedBackendParameters {
        operator_id: OperatorID::new(),
        key_group_range: KeyGroupRange::new(0, 127)?,
        max_parallelism: 128,
        key_serializer,
        memory_manager: Arc::new(MemoryManager::new(4096)),
        restore_handles: vec![],
    })
}

pub fn word_count(
    backend: &impl StateBackend<String>,
    input: impl BufRead,
) -> Result<(Metrics, Counts)> {
    let mut db = backend.create_keyed_state_backend(parameters(Arc::new(StringSerializer))?)?;
    let count = db.get_value_state(
        0,
        Arc::new(IntSerializer),
        &v1::ValueStateDescriptor::new("count", Arc::new(LongSerializer)),
    )?;
    bench::word_count(input, |key| db.set_current_key(key), count.as_ref())
}

pub fn keyed_state(backend: &impl StateBackend<i32>, records: usize, keys: i32) -> Result<Metrics> {
    let mut db = backend.create_keyed_state_backend(parameters(Arc::new(IntSerializer))?)?;
    let value = db.get_value_state(
        0,
        Arc::new(IntSerializer),
        &v1::ValueStateDescriptor::new("total", Arc::new(LongSerializer)),
    )?;
    let map = db.get_map_state(
        0,
        Arc::new(IntSerializer),
        &v1::MapStateDescriptor::new("buckets", Arc::new(IntSerializer), Arc::new(LongSerializer)),
    )?;
    bench::keyed_state(
        records,
        keys,
        |key| db.set_current_key(key),
        value.as_ref(),
        map.as_ref(),
    )
}

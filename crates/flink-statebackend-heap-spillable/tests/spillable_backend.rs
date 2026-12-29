use bytes::Bytes;
use flink_core::{
    state::v1, AggregateFunction, IntSerializer, KeyGroupRange,
    KeyGroupRangeAssignment as Assignment, LongSerializer, OperatorID, Serializer,
    StringSerializer, ValueState,
};
use flink_state::{
    BarrierOptions, CheckpointBarrier, CheckpointStreamFactory, CheckpointType,
    FsCheckpointStreamFactory, HashMapStateBackend, KeyedBackendParameters, KeyedStateBackend,
    KeyedStateHandle, MemoryManager, SnapshotResult, SnapshotStrategy, StateBackend,
    StreamStateHandle,
};
use flink_statebackend_heap_spillable::{
    SpillableKeyedStateBackend, SpillableOptions, SpillableStateBackend,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

const MAX: i32 = 8;
const BARRIER: CheckpointBarrier = CheckpointBarrier {
    id: 7,
    timestamp: 123,
    options: BarrierOptions::Aligned,
};

type Backend = SpillableKeyedStateBackend<i32>;
type Handle = Arc<dyn KeyedStateHandle>;

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        Self(Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(".test-{}", OperatorID::new())))
    }

    fn options(&self, budget: u64) -> SpillableOptions {
        SpillableOptions {
            memory_budget_bytes: budget,
            spill_dir: Some(self.0.join("spill")),
            spill_trigger_ratio: 1.0,
            target_memory_ratio: 0.85,
            ..SpillableOptions::default()
        }
    }

    fn open(&self, budget: u64, handles: Vec<Handle>) -> Result<Backend> {
        SpillableStateBackend::new(self.options(budget))
            .create_keyed_state_backend(params(all(), handles))
    }

    fn factory(&self, threshold: usize) -> Arc<dyn CheckpointStreamFactory> {
        Arc::new(FsCheckpointStreamFactory::new(
            Arc::new(LocalFileSystem),
            FsPath::new(self.0.join("exclusive")),
            FsPath::new(self.0.join("shared")),
            4096,
            threshold,
        ))
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn int() -> Serializer<i32> {
    Arc::new(IntSerializer)
}

fn all() -> KeyGroupRange {
    KeyGroupRange::new(0, MAX - 1).unwrap()
}

fn params(range: KeyGroupRange, restore_handles: Vec<Handle>) -> KeyedBackendParameters<i32> {
    KeyedBackendParameters {
        operator_id: OperatorID::from_bytes([1; 16]),
        key_group_range: range,
        max_parallelism: MAX,
        key_serializer: int(),
        memory_manager: Arc::new(MemoryManager::new(1 << 20)),
        restore_handles,
    }
}

fn group(key: i32) -> i32 {
    Assignment::assign_to_key_group(&key, MAX).unwrap()
}

fn value(backend: &mut impl KeyedStateBackend<i32>) -> Result<Arc<dyn ValueState<i32>>> {
    backend.get_value_state(0, int(), &v1::ValueStateDescriptor::new("v", int()))
}

fn spilled(backend: &Backend, key: i32) -> Result<bool> {
    backend.is_entry_spilled("v", group(key), &0i32.to_be_bytes(), &key.to_be_bytes())
}

fn owned<T>(result: SnapshotResult<T>) -> T {
    match result {
        SnapshotResult::Snapshot {
            job_manager_owned_snapshot,
            task_local_snapshot,
        } => {
            assert!(task_local_snapshot.is_none());
            job_manager_owned_snapshot
        }
        SnapshotResult::Empty => panic!("expected a snapshot"),
    }
}

async fn snapshot(backend: &mut impl KeyedStateBackend<i32>, dir: &Directory) -> Result<Handle> {
    let frozen = backend.sync_prepare_resources(BARRIER.id)?;
    Ok(owned(
        backend
            .async_snapshot(frozen, BARRIER, dir.factory(usize::MAX))
            .await?,
    ))
}

fn inline(handle: &Handle) -> Bytes {
    match &handle.as_key_groups().unwrap().delegate {
        StreamStateHandle::Inline(data) => data.clone(),
        _ => panic!("expected an inline checkpoint"),
    }
}

#[test]
fn least_recently_used_entry_is_replaced_on_write_and_demand_reload() -> Result<()> {
    let dir = Directory::new();
    let mut backend = dir.open(60, vec![])?;
    let state = value(&mut backend)?;
    // 1 name + 4 group + 4 namespace + 4 key + 4 serialized value.
    for k in 1..=3 {
        backend.set_current_key(k)?;
        state.update(k * 10)?;
    }
    assert_eq!(backend.stats()?.hot_bytes, 51);
    backend.set_current_key(1)?;
    assert_eq!(state.value()?, Some(10));
    backend.set_current_key(4)?;
    state.update(40)?;
    for key in 1..=4 {
        assert_eq!(spilled(&backend, key)?, key == 2);
    }
    let before = backend.stats()?;
    assert_eq!(
        (
            before.hot_entries,
            before.spilled_entries,
            before.spill_count
        ),
        (3, 1, 1)
    );
    assert_eq!(before.spilled_bytes, 17);
    backend.set_current_key(2)?;
    assert_eq!(state.value()?, Some(20));
    assert!(!spilled(&backend, 2)?);
    assert!(spilled(&backend, 3)?);
    assert_eq!(state.value()?, Some(20));
    let after = backend.stats()?;
    assert_eq!(after.reload_count, before.reload_count + 1);
    assert_eq!(after.spill_count, before.spill_count + 1);
    assert_eq!(after.hot_bytes, 51);
    for key in 5..=200 {
        backend.set_current_key(key)?;
        state.update(key * 10)?;
        assert!(backend.stats()?.hot_bytes <= 60);
    }
    for key in (1..=200).step_by(3) {
        backend.set_current_key(key)?;
        assert_eq!(state.value()?, Some(key * 10));
        assert!(backend.stats()?.hot_bytes <= 60);
    }
    assert_eq!(backend.stats()?.peak_hot_bytes, 51);
    Ok(())
}

#[test]
fn background_pressure_flush_and_drop_with_outstanding_view() -> Result<()> {
    let dir = Directory::new();
    let mut options = dir.options(170);
    options.async_spill_enabled = true;
    options.spill_trigger_ratio = 0.75;
    options.target_memory_ratio = 0.5;
    let mut backend =
        SpillableStateBackend::new(options).create_keyed_state_backend(params(all(), vec![]))?;
    let state = value(&mut backend)?;
    for k in 0..8 {
        backend.set_current_key(k)?;
        state.update(k)?;
    }
    // Usage crossed the soft watermark only. Observe the worker without
    // forcing a synchronous round via flush_cold_entries.
    let deadline = Instant::now() + Duration::from_secs(5);
    while backend.stats()?.spill_count == 0 {
        assert!(Instant::now() < deadline, "spill worker did not run");
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(backend.stats()?.hot_bytes, 85);
    for k in 8..200 {
        backend.set_current_key(k)?;
        state.update(k)?;
        assert!(backend.stats()?.peak_hot_bytes <= 170);
    }
    backend.flush_cold_entries()?;
    let stats = backend.stats()?;
    assert!(stats.hot_bytes <= 85);
    assert_eq!(stats.hot_entries + stats.spilled_entries, 200);
    backend.set_current_key(0)?;
    assert_eq!(state.value()?, Some(0));
    let private = backend.spill_dir().to_owned();
    drop(backend);
    assert!(!private.exists());
    assert_eq!(state.value().unwrap_err().code, ErrorCode::State);
    Ok(())
}

#[test]
fn explicit_eviction_and_oversized_cells_preserve_other_hot_entries() -> Result<()> {
    let dir = Directory::new();
    let mut backend = dir.open(51, vec![])?;
    let state = value(&mut backend)?;
    for key in 0..3 {
        backend.set_current_key(key)?;
        state.update(key + 1)?;
    }
    assert_eq!(backend.spill_cold_to_budget()?, 1);
    assert!(spilled(&backend, 0)?);
    let text = backend.get_value_state(
        0,
        int(),
        &v1::ValueStateDescriptor::new("big", Arc::new(StringSerializer)),
    )?;
    let big = "水".repeat(4096);
    text.update(big.clone())?;
    let before = backend.stats()?;
    assert_eq!(before.hot_bytes, 34);
    assert_eq!(before.spilled_entries, 2);
    assert_eq!(text.value()?, Some(big));
    let after = backend.stats()?;
    assert_eq!(after.reload_count, before.reload_count + 1);
    assert_eq!(after.spill_count, before.spill_count);
    assert_eq!(after.hot_bytes, before.hot_bytes);
    assert_eq!(state.value()?, Some(3));
    text.clear()?;
    assert_eq!(text.value()?, None);
    assert_eq!(backend.stats()?.spilled_entries, 1);
    Ok(())
}

#[test]
fn validates_configuration_ownership_kinds_and_disposal() -> Result<()> {
    let dir = Directory::new();
    let error = dir.open(0, vec![]).err().unwrap();
    assert_eq!(error.code, ErrorCode::Config);
    let factory = SpillableStateBackend::new(dir.options(1));
    assert!(factory
        .create_keyed_state_backend(params(KeyGroupRange::EMPTY, vec![]))
        .is_err());
    let range = KeyGroupRange::new(2, 4)?;
    let mut backend = factory.create_keyed_state_backend(params(range, vec![]))?;
    let state = value(&mut backend)?;
    assert_eq!(state.value().unwrap_err().code, ErrorCode::State);
    let inside = (0..100).find(|&k| range.contains(group(k))).unwrap();
    let outside = (0..100).find(|&k| !range.contains(group(k))).unwrap();
    backend.set_current_key(inside)?;
    state.update(123)?;
    assert!(backend.set_current_key(outside).is_err());
    assert_eq!(backend.current_key(), Some(&inside));
    assert_eq!(backend.key_group_range(), range);
    assert_eq!(state.value()?, Some(123));
    assert!(backend
        .get_list_state(0, int(), &v1::ListStateDescriptor::new("v", int()))
        .is_err());
    let path = backend.spill_dir().to_owned();
    backend.dispose()?;
    backend.dispose()?;
    assert!(!path.exists());
    assert_eq!(backend.current_key(), None);
    assert!(backend.stats().is_err());
    assert!(state.clear().is_err());
    assert!(backend.sync_prepare_resources(1).is_err());
    Ok(())
}

struct Total;

impl AggregateFunction<i32, i64, String> for Total {
    fn create_accumulator(&self) -> i64 {
        0
    }
    fn add(&self, input: i32, acc: i64) -> Result<i64> {
        Ok(acc + i64::from(input))
    }
    fn get_result(&self, acc: i64) -> Result<String> {
        Ok(format!("total={acc}"))
    }
    fn merge(&self, a: i64, b: i64) -> Result<i64> {
        Ok(a + b)
    }
}

fn populate(backend: &mut impl KeyedStateBackend<i32>) -> Result<()> {
    for ns in [0, 1] {
        let value = backend.get_value_state(
            ns,
            int(),
            &v1::ValueStateDescriptor::new("value", Arc::new(StringSerializer)),
        )?;
        let list =
            backend.get_list_state(ns, int(), &v1::ListStateDescriptor::new("list", int()))?;
        let map =
            backend.get_map_state(ns, int(), &v1::MapStateDescriptor::new("map", int(), int()))?;
        let reduce = backend.get_reducing_state(
            ns,
            int(),
            &v1::ReducingStateDescriptor::new("reduce", int(), Arc::new(|a, b| Ok(a + b))),
        )?;
        let aggregate = backend.get_aggregating_state(
            ns,
            int(),
            &v1::AggregatingStateDescriptor::new(
                "aggregate",
                Arc::new(LongSerializer),
                Arc::new(Total),
            ),
        )?;
        for key in [42, 13] {
            backend.set_current_key(key)?;
            let n = key + ns;
            assert_eq!(value.value()?, None);
            assert!(list.get()?.is_empty());
            assert!(map.is_empty()?);
            assert_eq!(reduce.get()?, None);
            assert_eq!(aggregate.get()?, None);
            value.update(format!("水-{n}"))?;
            list.update(vec![n])?;
            map.put(2, n)?;
            reduce.add(n)?;
            aggregate.add(n)?;
            list.add(10)?;
            list.add_all(vec![20, 30])?;
            map.put_all(vec![(1, n - 1), (5, n + 1)])?;
            map.remove(&5)?;
            reduce.add(3)?;
            aggregate.add(4)?;
        }
    }
    Ok(())
}

fn check_five(backend: &mut impl KeyedStateBackend<i32>) -> Result<()> {
    for ns in [1, 0] {
        for key in [13, 42] {
            backend.set_current_key(key)?;
            let n = key + ns;
            let value = backend.get_value_state(
                ns,
                int(),
                &v1::ValueStateDescriptor::new("value", Arc::new(StringSerializer)),
            )?;
            let list =
                backend.get_list_state(ns, int(), &v1::ListStateDescriptor::new("list", int()))?;
            let map = backend.get_map_state(
                ns,
                int(),
                &v1::MapStateDescriptor::new("map", int(), int()),
            )?;
            let reduced = backend.get_reducing_state(
                ns,
                int(),
                &v1::ReducingStateDescriptor::new("reduce", int(), Arc::new(|a, b| Ok(a + b))),
            )?;
            let aggregate = backend.get_aggregating_state(
                ns,
                int(),
                &v1::AggregatingStateDescriptor::new(
                    "aggregate",
                    Arc::new(LongSerializer),
                    Arc::new(Total),
                ),
            )?;
            assert_eq!(value.value()?, Some(format!("水-{n}")));
            assert_eq!(list.get()?, [n, 10, 20, 30]);
            assert_eq!(map.entries()?, [(1, n - 1), (2, n)]);
            assert!(map.contains(&1)?);
            assert_eq!(map.get(&2)?, Some(n));
            assert_eq!(map.get(&5)?, None);
            assert_eq!(map.keys()?, [1, 2]);
            assert_eq!(map.values()?, [n - 1, n]);
            assert_eq!(reduced.get()?, Some(n + 3));
            assert_eq!(aggregate.get()?, Some(format!("total={}", n + 4)));
            aggregate.add(6)?;
            assert_eq!(aggregate.get()?, Some(format!("total={}", n + 10)));
        }
    }
    Ok(())
}

#[tokio::test]
async fn five_state_kinds_match_hashmap_bytes_and_restore_in_both_directions() -> Result<()> {
    let dir = Directory::new();
    let mut spill = dir.open(64, vec![])?;
    let mut reference =
        HashMapStateBackend::default().create_keyed_state_backend(params(all(), vec![]))?;
    populate(&mut spill)?;
    populate(&mut reference)?;
    let before = spill.stats()?;
    assert!(before.hot_entries > 0 && before.spilled_entries > 0);
    assert!(before.reload_count > 0);
    let handle = snapshot(&mut spill, &dir).await?;
    assert_eq!(before, spill.stats()?);
    let expected = snapshot(&mut reference, &dir).await?;
    assert_eq!(inline(&handle), inline(&expected));
    assert_eq!(
        handle.as_key_groups().unwrap().offsets,
        expected.as_key_groups().unwrap().offsets
    );
    check_five(&mut spill)?;
    assert!(spill.stats()?.peak_hot_bytes <= 64);
    let mut into_heap =
        HashMapStateBackend::default().create_keyed_state_backend(params(all(), vec![handle]))?;
    check_five(&mut into_heap)?;
    let mut from_heap = dir.open(64, vec![expected])?;
    assert!(from_heap.stats()?.spilled_entries > 0);
    assert!(from_heap
        .get_value_state(0, int(), &v1::ValueStateDescriptor::new("list", int()))
        .is_err());
    check_five(&mut from_heap)?;
    Ok(())
}

#[test]
fn failed_reducer_keeps_cold_value_and_cleared_collections_disappear() -> Result<()> {
    let dir = Directory::new();
    let mut backend = dir.open(1, vec![])?;
    backend.set_current_key(3)?;
    let reduce = backend.get_reducing_state(
        0,
        int(),
        &v1::ReducingStateDescriptor::new(
            "r",
            int(),
            Arc::new(|_, _| Err(RhError::new(ErrorCode::State, "rejected"))),
        ),
    )?;
    reduce.add(3)?;
    assert!(reduce.add(9).is_err());
    assert_eq!(reduce.get()?, Some(3));
    let list = backend.get_list_state(1, int(), &v1::ListStateDescriptor::new("list", int()))?;
    let map = backend.get_map_state(1, int(), &v1::MapStateDescriptor::new("map", int(), int()))?;
    list.add(4)?;
    map.put(1, 2)?;
    assert_eq!(backend.stats()?.spilled_entries, 3);
    list.update(vec![])?;
    map.remove(&1)?;
    reduce.clear()?;
    assert!(map.is_empty()?);
    assert!(list.get()?.is_empty());
    let stats = backend.stats()?;
    assert_eq!(stats.hot_entries + stats.spilled_entries, 0);
    assert_eq!(stats.disk_bytes, 0);
    assert!(stats.compaction_count > 0);
    Ok(())
}

#[tokio::test]
async fn checkpoint_and_savepoint_pin_the_cut_through_overwrites_compaction_and_dispose(
) -> Result<()> {
    let dir = Directory::new();
    let mut backend = dir.open(102, vec![])?;
    let state = value(&mut backend)?;
    for key in 0..1000 {
        backend.set_current_key(key)?;
        state.update(key * 11)?;
    }
    assert!(spilled(&backend, 0)?);
    assert!(!spilled(&backend, 999)?);
    let cut = backend.sync_prepare_resources(BARRIER.id)?;
    let savepoint = backend.snapshot_with_type(BARRIER, CheckpointType::Savepoint, dir.factory(0));
    // Replace both a cold and a hot entry, then discard every old segment.
    backend.set_current_key(0)?;
    state.update(-1)?;
    backend.set_current_key(999)?;
    state.clear()?;
    backend.set_current_key(1001)?;
    state.update(7)?;
    assert!(backend.compact_spill_segments()? > 0);
    let checkpoint = backend.async_snapshot(cut, BARRIER, dir.factory(usize::MAX));
    let path = backend.spill_dir().to_owned();
    backend.dispose()?;
    assert!(path.exists());
    let check = owned(checkpoint.await?);
    let save = owned(savepoint.await?);
    assert!(!path.exists());
    let StreamStateHandle::File { path, size } = &save.as_key_groups().unwrap().delegate else {
        panic!("expected a file-backed savepoint");
    };
    assert_eq!(*size, check.state_size());
    assert_eq!(fs::read(path.as_path())?, inline(&check));
    for handle in [check, save] {
        for budget in [60, 1 << 20] {
            let mut restored = dir.open(budget, vec![handle.clone()])?;
            let stats = restored.stats()?;
            assert_eq!(stats.hot_entries + stats.spilled_entries, 1000);
            assert_eq!(stats.spilled_entries > 0, budget == 60);
            assert_eq!(stats.reload_count, 0);
            assert!(stats.peak_hot_bytes <= budget);
            let state = value(&mut restored)?;
            for key in 0..1000 {
                restored.set_current_key(key)?;
                assert_eq!(state.value()?, Some(key * 11));
            }
            restored.set_current_key(1001)?;
            assert_eq!(state.value()?, None);
            assert!(restored.stats()?.peak_hot_bytes <= budget);
        }
        let mut heap = HashMapStateBackend::default()
            .create_keyed_state_backend(params(all(), vec![handle]))?;
        let state = value(&mut heap)?;
        for key in [0, 500, 999] {
            heap.set_current_key(key)?;
            assert_eq!(state.value()?, Some(key * 11));
        }
        heap.set_current_key(1001)?;
        assert_eq!(state.value()?, None);
    }
    Ok(())
}

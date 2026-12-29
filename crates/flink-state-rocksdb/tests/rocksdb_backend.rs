mod m3;
mod m9;
mod wal;

use flink_core::{
    state::v1, AggregateFunction, IntSerializer, KeyGroupRange, KeyGroupRangeAssignment,
    LongSerializer, OperatorID, Serializer, ValueState,
};
use flink_state::{
    runtime, BarrierOptions, CheckpointBarrier, CheckpointListener, CheckpointStreamFactory,
    FsCheckpointStreamFactory, HashMapStateBackend, KeyedBackendParameters, KeyedStateBackend,
    KeyedStateHandle, MemoryManager, SnapshotResult, SnapshotStrategy, StateBackend,
    StreamStateHandle,
};
use flink_state_rocksdb::{LocalRocksDBKeyedStateBackend, RocksDBOptions, RocksDBStateBackend};
use rh_common_error::{ErrorCode, Result};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

type Backend = LocalRocksDBKeyedStateBackend<i32>;
type Handle = Arc<dyn KeyedStateHandle>;

fn int() -> Serializer<i32> {
    Arc::new(IntSerializer)
}

fn range(start: i32, end: i32) -> KeyGroupRange {
    KeyGroupRange::new(start, end).unwrap()
}

fn key_for(group: i32) -> i32 {
    (0..1000)
        .find(|key| KeyGroupRangeAssignment::assign_to_key_group(key, 8).unwrap() == group)
        .unwrap()
}

fn value(
    backend: &mut impl KeyedStateBackend<i32>,
    namespace: i32,
) -> Result<Arc<dyn ValueState<i32>>> {
    backend.get_value_state(namespace, int(), &v1::ValueStateDescriptor::new("v", int()))
}

struct Fixture {
    root: PathBuf,
    operator: OperatorID,
}

impl Fixture {
    fn new() -> Self {
        let operator = OperatorID::new();
        Self {
            root: Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(".test-{operator}")),
            operator,
        }
    }

    fn params(
        &self,
        key_group_range: KeyGroupRange,
        restore_handles: Vec<Handle>,
    ) -> KeyedBackendParameters<i32> {
        KeyedBackendParameters {
            operator_id: self.operator,
            key_group_range,
            max_parallelism: 8,
            key_serializer: int(),
            memory_manager: Arc::new(MemoryManager::new(4096)),
            restore_handles,
        }
    }

    fn options(&self, dir: &str, incremental: bool) -> RocksDBOptions {
        RocksDBOptions {
            local_db_paths: vec![self.root.join(dir)],
            incremental_checkpoints: incremental,
            ..Default::default()
        }
    }

    fn open(
        &self,
        dir: &str,
        range: KeyGroupRange,
        incremental: bool,
        handles: Vec<Handle>,
    ) -> Result<Backend> {
        RocksDBStateBackend::embedded(self.options(dir, incremental))
            .create_keyed_state_backend(self.params(range, handles))
    }

    fn db(&self, dir: &str, handles: Vec<Handle>) -> Result<Backend> {
        self.open(dir, range(0, 7), true, handles)
    }

    fn sync_db(&self, dir: &str) -> Result<Backend> {
        RocksDBStateBackend::embedded(self.options(dir, true))
            .with_tuning(flink_state_rocksdb::RocksDBTuning::default().with_write_sync_wal(true))
            .create_keyed_state_backend(self.params(range(0, 7), vec![]))
    }

    fn factory(&self, id: u64, threshold: usize) -> Arc<dyn CheckpointStreamFactory> {
        Arc::new(FsCheckpointStreamFactory::new(
            Arc::new(LocalFileSystem),
            FsPath::new(self.root.join(format!("chk-{id}"))),
            FsPath::new(self.root.join("shared")),
            64,
            threshold,
        ))
    }

    fn snapshot(
        &self,
        backend: &mut impl SnapshotStrategy<Handle = Handle>,
        id: u64,
    ) -> Result<Handle> {
        let frozen = backend.sync_prepare_resources(id)?;
        finish(backend, frozen, id, self.factory(id, 0))
    }

    fn uploads(&self) -> usize {
        fs::read_dir(self.root.join("shared")).unwrap().count()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn finish<B: SnapshotStrategy<Handle = Handle>>(
    backend: &B,
    frozen: B::Resources,
    id: u64,
    factory: Arc<dyn CheckpointStreamFactory>,
) -> Result<Handle> {
    let barrier = CheckpointBarrier {
        id,
        timestamp: 0,
        options: BarrierOptions::Aligned,
    };
    let result = runtime::Builder::new_current_thread()
        .build()?
        .block_on(backend.async_snapshot(frozen, barrier, factory))?;
    let SnapshotResult::Snapshot {
        job_manager_owned_snapshot,
        ..
    } = result
    else {
        panic!("missing checkpoint")
    };
    Ok(job_manager_owned_snapshot)
}

fn path(stream: &StreamStateHandle) -> &Path {
    let StreamStateHandle::File { path, .. } = stream else {
        panic!("expected a file")
    };
    path.as_path()
}

struct Sum;

impl AggregateFunction<i32, i64, String> for Sum {
    fn create_accumulator(&self) -> i64 {
        0
    }
    fn add(&self, value: i32, acc: i64) -> Result<i64> {
        Ok(acc + i64::from(value))
    }
    fn get_result(&self, acc: i64) -> Result<String> {
        Ok(format!("sum={acc}"))
    }
    fn merge(&self, a: i64, b: i64) -> Result<i64> {
        Ok(a + b)
    }
}

#[test]
fn current_key_ownership_namespaces_and_dispose() -> Result<()> {
    let f = Fixture::new();
    let mut db = f.open("db", range(2, 4), true, vec![])?;
    let first = value(&mut db, 1)?;
    let second = value(&mut db, 2)?;
    assert!(first.value().is_err());
    assert!(first.update(0).is_err());
    assert!(db.set_current_key(key_for(1)).is_err());
    assert_eq!(db.current_key(), None);
    let a = key_for(2);
    let b = (a + 1..1000)
        .find(|key| KeyGroupRangeAssignment::assign_to_key_group(key, 8).unwrap() == 2)
        .unwrap();
    db.set_current_key(a)?;
    first.update(1)?;
    second.update(2)?;
    for key in [b, key_for(3), key_for(4)] {
        db.set_current_key(key)?;
        assert_eq!(first.value()?, None);
        first.update(3)?;
        assert_eq!(second.value()?, None);
    }
    db.set_current_key(a)?;
    assert!(db.set_current_key(key_for(5)).is_err());
    assert_eq!(db.current_key(), Some(&a));
    assert_eq!(first.value()?, Some(1));
    first.clear()?;
    assert_eq!(first.value()?, None);
    assert_eq!(second.value()?, Some(2));
    assert!(db
        .get_list_state(1, int(), &v1::ListStateDescriptor::new("v", int()))
        .is_err());
    db.dispose()?;
    assert_eq!(db.current_key(), None);
    assert!(first.value().is_err());
    assert!(db.sync_prepare_resources(1).is_err());
    assert!(f.open("invalid", range(0, 8), true, vec![]).is_err());
    Ok(())
}

#[test]
fn five_state_types_freeze_and_recover_in_both_phases() -> Result<()> {
    let f = Fixture::new();
    let mut db = f.db("db", vec![])?;
    db.set_current_key(42)?;
    let l = v1::ListStateDescriptor::new("list", int());
    let m = v1::MapStateDescriptor::new("map", int(), int());
    let r = v1::ReducingStateDescriptor::new("reduce", int(), Arc::new(|a, b| Ok(a + b)));
    let a = v1::AggregatingStateDescriptor::new("sum", Arc::new(LongSerializer), Arc::new(Sum));
    let v = value(&mut db, 7)?;
    let list = db.get_list_state(7, int(), &l)?;
    let map = db.get_map_state(7, int(), &m)?;
    let reduce = db.get_reducing_state(7, int(), &r)?;
    let aggregate = db.get_aggregating_state(7, int(), &a)?;
    assert_eq!(v.value()?, None);
    assert!(list.get()?.is_empty());
    assert!(map.is_empty()?);
    assert_eq!(reduce.get()?, None);
    assert_eq!(aggregate.get()?, None);
    v.update(1)?;
    v.update(2)?;
    list.add(9)?;
    list.update(vec![1, 2])?;
    list.add(3)?;
    list.add_all(vec![4, 5])?;
    assert_eq!(list.get()?, [1, 2, 3, 4, 5]);
    map.put(9, 90)?;
    map.put_all(vec![(2, 20), (1, 10), (9, 91)])?;
    assert_eq!(map.get(&9)?, Some(91));
    map.remove(&9)?;
    assert!(!map.contains(&9)?);
    assert!(map.contains(&1)?);
    assert_eq!(map.keys()?, [1, 2]);
    assert_eq!(map.values()?, [10, 20]);
    for input in [8, 10] {
        reduce.add(input)?;
        aggregate.add(input)?;
    }
    assert_eq!(reduce.get()?, Some(18));
    assert_eq!(aggregate.get()?.as_deref(), Some("sum=18"));
    let frozen = db.sync_prepare_resources(1)?;
    v.update(99)?;
    list.clear()?;
    map.clear()?;
    reduce.clear()?;
    aggregate.clear()?;
    let handle = finish(&db, frozen, 1, f.factory(1, 4096))?;
    db.notify_checkpoint_complete(1)?;
    assert!(matches!(
        handle.as_incremental_remote().unwrap().meta_state_handle,
        StreamStateHandle::Inline(_)
    ));
    db.dispose()?;

    let mut local = f.db("db", vec![])?;
    local.set_current_key(42)?;
    assert_eq!(value(&mut local, 7)?.value()?, Some(99));
    assert!(local.get_list_state(7, int(), &l)?.get()?.is_empty());
    assert!(local.get_map_state(7, int(), &m)?.is_empty()?);
    assert_eq!(local.get_reducing_state(7, int(), &r)?.get()?, None);
    assert_eq!(local.get_aggregating_state(7, int(), &a)?.get()?, None);
    local.dispose()?;

    // Explicit restore takes precedence over newer local writes.
    let mut restored = f.db("db", vec![handle])?;
    restored.set_current_key(42)?;
    assert_eq!(value(&mut restored, 7)?.value()?, Some(2));
    assert_eq!(
        restored.get_list_state(7, int(), &l)?.get()?,
        [1, 2, 3, 4, 5]
    );
    assert_eq!(
        restored.get_map_state(7, int(), &m)?.entries()?,
        [(1, 10), (2, 20)]
    );
    assert_eq!(restored.get_reducing_state(7, int(), &r)?.get()?, Some(18));
    let agg = restored.get_aggregating_state(7, int(), &a)?;
    agg.add(2)?;
    assert_eq!(agg.get()?.as_deref(), Some("sum=20"));
    Ok(())
}

#[test]
fn incremental_chain_reuses_confirmed_ssts_and_only_uploads_deltas() -> Result<()> {
    let f = Fixture::new();
    let mut db = f.db("db", vec![])?;
    db.set_current_key(42)?;
    let one = value(&mut db, 1)?;
    let two = value(&mut db, 2)?;
    let three = value(&mut db, 3)?;
    // A large untouched cell on the same key distinguishes a real delta
    // from a new file containing the entire key or key group.
    let history = v1::ListStateDescriptor::new("history", int());
    let items: Vec<_> = (0..2048).collect();
    db.get_list_state(1, int(), &history)?
        .update(items.clone())?;
    one.update(10)?;
    two.update(20)?;
    let first = f.snapshot(&mut db, 1)?;
    db.notify_checkpoint_complete(1)?;
    let a = first.as_incremental_remote().unwrap();
    assert_eq!(a.shared_state.len(), 1);
    assert_eq!(first.state_size(), first.checkpointed_size());
    assert_eq!(f.uploads(), 1);

    two.update(21)?;
    two.update(22)?;
    three.update(30)?;
    let second = f.snapshot(&mut db, 2)?;
    db.notify_checkpoint_complete(2)?;
    let b = second.as_incremental_remote().unwrap();
    assert_eq!(b.shared_state.len(), 2);
    assert_eq!(f.uploads(), 2);
    two.clear()?;
    let third = f.snapshot(&mut db, 3)?;
    db.notify_checkpoint_complete(3)?;
    let c = third.as_incremental_remote().unwrap();
    assert_eq!(c.shared_state.len(), 3);
    assert_eq!(f.uploads(), 3);
    let history_bytes = std::mem::size_of_val(items.as_slice()) as u64;
    assert!(a.shared_state[0].handle.state_size() > history_bytes);
    assert!(b.shared_state[1].handle.state_size() < history_bytes);
    assert!(c.shared_state[2].handle.state_size() < history_bytes);
    for (id, checkpoint) in [(1, a), (2, b), (3, c)] {
        assert_eq!(checkpoint.checkpoint_id, id);
        assert_eq!(checkpoint.backend_identifier, a.backend_identifier);
        assert!(checkpoint.private_state.is_empty());
        assert!(path(&checkpoint.meta_state_handle).starts_with(f.root.join(format!("chk-{id}"))));
        assert_eq!(
            checkpoint.checkpointed_size(),
            checkpoint.meta_state_handle.state_size()
                + checkpoint.shared_state.last().unwrap().handle.state_size()
        );
        for (part, original) in checkpoint.shared_state.iter().zip(&c.shared_state) {
            assert_eq!(part.local_path, original.local_path);
            assert_eq!(path(&part.handle), path(&original.handle));
            assert!(path(&part.handle).starts_with(f.root.join("shared")));
        }
    }

    let unchanged = f.snapshot(&mut db, 4)?;
    assert_eq!(f.uploads(), 3);
    assert_eq!(
        unchanged.checkpointed_size(),
        unchanged
            .as_incremental_remote()
            .unwrap()
            .meta_state_handle
            .state_size()
    );
    db.notify_checkpoint_complete(4)?;
    db.dispose()?;
    let mut reopened = f.db("db", vec![])?;
    let fifth = f.snapshot(&mut reopened, 5)?;
    let restarted = fifth.as_incremental_remote().unwrap();
    assert_eq!(f.uploads(), 3);
    assert_eq!(restarted.shared_state.len(), c.shared_state.len());
    assert_eq!(restarted.backend_identifier, a.backend_identifier);
    assert_eq!(
        fifth.checkpointed_size(),
        restarted.meta_state_handle.state_size()
    );
    for (part, original) in restarted.shared_state.iter().zip(&c.shared_state) {
        assert_eq!(path(&part.handle), path(&original.handle));
    }

    for (id, checkpoint, expected) in [
        (1, first, Some(20)),
        (2, second, Some(22)),
        (3, third, None),
    ] {
        let mut restored = f.db(&format!("new-{id}"), vec![checkpoint])?;
        restored.set_current_key(42)?;
        assert_eq!(restored.get_list_state(1, int(), &history)?.get()?, items);
        assert_eq!(value(&mut restored, 1)?.value()?, Some(10));
        assert_eq!(value(&mut restored, 2)?.value()?, expected);
        assert_eq!(value(&mut restored, 3)?.value()?, (id > 1).then_some(30));
        f.snapshot(&mut restored, 5 + id)?;
        assert_eq!(f.uploads(), 3);
    }
    Ok(())
}

#[test]
fn local_restart_recovers_flushed_and_unflushed_writes_without_a_checkpoint() -> Result<()> {
    let f = Fixture::new();
    let mut options = f.options("db", true);
    options.write_batch_size = Some(1);
    let db = RocksDBStateBackend::embedded(options);
    {
        let mut first = db.create_keyed_state_backend(f.params(range(0, 7), vec![]))?;
        first.set_current_key(42)?;
        value(&mut first, 1)?.update(10)?;
        value(&mut first, 2)?.update(20)?;
        assert_eq!(fs::read_dir(first.local_db_path())?.count(), 3);
    }
    {
        let mut second = f.sync_db("db")?;
        second.set_current_key(42)?;
        assert_eq!(value(&mut second, 1)?.value()?, Some(10));
        value(&mut second, 1)?.clear()?;
        value(&mut second, 2)?.update(21)?;
    }
    let mut reopened = f.db("db", vec![])?;
    reopened.set_current_key(42)?;
    assert_eq!(value(&mut reopened, 1)?.value()?, None);
    assert_eq!(value(&mut reopened, 2)?.value()?, Some(21));
    Ok(())
}

#[test]
fn incremental_rescale_filters_keys_and_merges_shared_and_private_files() -> Result<()> {
    let f = Fixture::new();
    let mut db = f.db("db", vec![])?;
    let v = value(&mut db, 0)?;
    for group in 0..8 {
        db.set_current_key(key_for(group))?;
        v.update(group)?;
    }
    f.snapshot(&mut db, 1)?;
    db.notify_checkpoint_complete(1)?;
    db.set_current_key(key_for(3))?;
    v.update(33)?;
    db.set_current_key(key_for(5))?;
    v.clear()?;
    let second = f.snapshot(&mut db, 2)?;
    let mut remote = second.as_incremental_remote().unwrap().clone();
    remote.private_state.push(remote.shared_state.remove(0));
    let handle: Handle = Arc::new(remote);
    let mut split = f.open("split", range(2, 5), true, vec![handle.clone()])?;
    let v = value(&mut split, 0)?;
    for (group, expected) in [(2, Some(2)), (3, Some(33)), (4, Some(4)), (5, None)] {
        split.set_current_key(key_for(group))?;
        assert_eq!(v.value()?, expected);
    }
    assert!(split.set_current_key(key_for(1)).is_err());
    assert!(split.set_current_key(key_for(6)).is_err());
    let cut = f.snapshot(&mut split, 3)?;
    // Expanding again must not resurrect discarded groups.
    let mut expanded = f.db("expanded", vec![cut])?;
    let v = value(&mut expanded, 0)?;
    for group in [0, 1, 6, 7] {
        expanded.set_current_key(key_for(group))?;
        assert_eq!(v.value()?, None);
    }
    expanded.set_current_key(key_for(3))?;
    assert_eq!(v.value()?, Some(33));

    let mut left = f.open("left", range(0, 3), true, vec![handle.clone()])?;
    let mut right = f.open("right", range(4, 7), false, vec![handle])?;
    let left = f.snapshot(&mut left, 4)?;
    let right = f.snapshot(&mut right, 4)?;
    let mut merged = f.db("merged", vec![left.clone(), right])?;
    let v = value(&mut merged, 0)?;
    for group in 0..8 {
        merged.set_current_key(key_for(group))?;
        assert_eq!(
            v.value()?,
            match group {
                3 => Some(33),
                5 => None,
                _ => Some(group),
            }
        );
    }
    assert!(f.db("overlap", vec![left.clone(), left]).is_err());
    Ok(())
}

#[test]
fn full_snapshots_interoperate_with_heap_and_support_intersections() -> Result<()> {
    let f = Fixture::new();
    let mut db = f.open("db", range(0, 7), false, vec![])?;
    let v = value(&mut db, 1)?;
    db.set_current_key(key_for(3))?;
    v.update(30)?;
    db.set_current_key(key_for(6))?;
    v.update(60)?;
    let frozen = db.sync_prepare_resources(1)?;
    v.update(61)?;
    let full = finish(&db, frozen, 1, f.factory(1, 0))?;
    db.notify_checkpoint_complete(1)?;
    assert!(full.as_incremental_remote().is_none());
    assert_eq!(full.as_key_groups().unwrap().offsets.len(), 8);
    assert!(!f.root.join("shared").exists());

    let mut heap = HashMapStateBackend::default()
        .create_keyed_state_backend(f.params(range(0, 7), vec![full.clone()]))?;
    heap.set_current_key(key_for(6))?;
    assert_eq!(value(&mut heap, 1)?.value()?, Some(60));
    value(&mut heap, 1)?.update(66)?;
    let from_heap = f.snapshot(&mut heap, 2)?;
    let mut from_full = f.open("copy", range(0, 7), false, vec![from_heap])?;
    from_full.set_current_key(key_for(6))?;
    assert_eq!(value(&mut from_full, 1)?.value()?, Some(66));

    let intersected = full.intersection(range(2, 4)).unwrap();
    let mut partial = f.db("partial", vec![intersected])?;
    partial.set_current_key(key_for(6))?;
    assert_eq!(value(&mut partial, 1)?.value()?, None);
    partial.set_current_key(key_for(3))?;
    assert_eq!(value(&mut partial, 1)?.value()?, Some(30));
    drop(db);
    let mut reopened = f.db("db", vec![])?;
    reopened.set_current_key(key_for(6))?;
    assert_eq!(value(&mut reopened, 1)?.value()?, Some(61));
    Ok(())
}

#[test]
fn abort_cleanup_and_completion_preserve_every_referenced_file() -> Result<()> {
    let f = Fixture::new();
    let mut db = f.db("db", vec![])?;
    let dir = db.local_db_path().to_owned();
    db.set_current_key(42)?;
    let v = value(&mut db, 1)?;
    v.update(1)?;
    let baseline = f.snapshot(&mut db, 1)?;
    db.notify_checkpoint_complete(1)?;
    let sst = |h: &Handle| {
        dir.join(
            &h.as_incremental_remote()
                .unwrap()
                .shared_state
                .last()
                .unwrap()
                .local_path,
        )
    };
    let original = sst(&baseline);
    v.update(2)?;
    let pending = f.snapshot(&mut db, 2)?;
    let aborted = sst(&pending);
    assert!(aborted.exists());
    fs::write(dir.join("partial.tmp"), b"partial")?;
    fs::write(dir.join("orphan.sst"), b"orphan")?;
    fs::write(dir.join("keep.txt"), b"keep")?;
    assert_eq!(db.cleanup_expired_files()?, 2);
    assert!(dir.join("keep.txt").exists());
    assert!(original.exists() && aborted.exists());
    db.notify_checkpoint_aborted(2)?;
    assert!(original.exists() && !aborted.exists());
    assert_eq!(db.cleanup_expired_files()?, 0);
    assert_eq!(v.value()?, Some(2));

    // Retry without another write. Aborting must leave the mutation dirty.
    let retry = f.snapshot(&mut db, 3)?;
    let newer = sst(&retry);
    assert_ne!(aborted, newer);
    db.notify_checkpoint_complete(3)?;
    assert!(newer.exists() && !original.exists());
    db.notify_checkpoint_aborted(3)?;
    db.notify_checkpoint_complete(1)?;
    assert!(newer.exists());
    for (id, handle) in [(1, baseline), (2, retry)] {
        let mut restored = f.db(&format!("restore-{id}"), vec![handle])?;
        restored.set_current_key(42)?;
        assert_eq!(value(&mut restored, 1)?.value()?, Some(id));
    }
    drop(db);
    let mut local = f.db("db", vec![])?;
    local.set_current_key(42)?;
    assert_eq!(value(&mut local, 1)?.value()?, Some(2));
    Ok(())
}

#[test]
fn overlapping_checkpoints_never_reuse_unconfirmed_uploads_or_lose_late_writes() -> Result<()> {
    let f = Fixture::new();
    let mut db = f.db("db", vec![])?;
    db.set_current_key(42)?;
    let v = value(&mut db, 1)?;
    v.update(10)?;
    let one = f.snapshot(&mut db, 1)?;
    v.update(20)?;
    let two = f.snapshot(&mut db, 2)?;
    assert_eq!(two.as_incremental_remote().unwrap().shared_state.len(), 1);
    assert_eq!(two.checkpointed_size(), two.state_size());
    let local = |handle: &Handle| {
        db.local_db_path()
            .join(&handle.as_incremental_remote().unwrap().shared_state[0].local_path)
    };
    let first_file = local(&one);
    let second_file = local(&two);
    v.update(10)?;
    db.notify_checkpoint_complete(2)?;
    db.notify_checkpoint_complete(1)?;
    assert!(!first_file.exists() && second_file.exists());
    let three = f.snapshot(&mut db, 3)?;
    db.notify_checkpoint_complete(3)?;
    for (handle, expected) in [(two, 20), (three, 10)] {
        let mut restored = f.db(&format!("restore-{expected}"), vec![handle])?;
        restored.set_current_key(42)?;
        assert_eq!(value(&mut restored, 1)?.value()?, Some(expected));
    }
    Ok(())
}

fn corrupt(path: &Path) -> Result<Vec<u8>> {
    let original = fs::read(path)?;
    let mut damaged = original.clone();
    damaged[0] ^= 0x80;
    fs::write(path, damaged)?;
    Ok(original)
}

#[test]
fn local_and_remote_crc32_failures_do_not_replace_a_good_database() -> Result<()> {
    let f = Fixture::new();
    let mut db = f.db("db", vec![])?;
    db.set_current_key(42)?;
    value(&mut db, 1)?.update(7)?;
    let handle = f.snapshot(&mut db, 1)?;
    db.notify_checkpoint_complete(1)?;
    let dir = db.local_db_path().to_owned();
    drop(db);
    let remote = handle.as_incremental_remote().unwrap();
    let part = &remote.shared_state[0];
    for file in [dir.join("MANIFEST"), dir.join(&part.local_path)] {
        let original = corrupt(&file)?;
        let err = f.db("db", vec![]).err().unwrap();
        assert_eq!(err.code(), ErrorCode::Checkpoint);
        assert!(err.message.contains("CRC32"));
        fs::write(file, original)?;
    }
    for file in [path(&remote.meta_state_handle), path(&part.handle)] {
        let original = corrupt(file)?;
        let err = f.db("db", vec![handle.clone()]).err().unwrap();
        assert_eq!(err.code(), ErrorCode::Checkpoint);
        assert!(err.message.contains("CRC32"));
        fs::write(file, original)?;
        let mut local = f.db("db", vec![])?;
        local.set_current_key(42)?;
        assert_eq!(value(&mut local, 1)?.value()?, Some(7));
    }
    let mut missing = remote.clone();
    missing.shared_state.clear();
    assert!(f.db("db", vec![Arc::new(missing)]).is_err());
    Ok(())
}

#[test]
fn failed_writes_and_failed_uploads_cannot_advance_committed_state() -> Result<()> {
    let f = Fixture::new();
    let mut db = f.sync_db("db")?;
    let dir = db.local_db_path().to_owned();
    db.set_current_key(42)?;
    let v = value(&mut db, 1)?;
    v.update(7)?;
    let first = f.snapshot(&mut db, 1)?;
    db.notify_checkpoint_complete(1)?;

    let moved = f.root.join("moved");
    fs::rename(&dir, &moved)?;
    assert_eq!(v.update(9).unwrap_err().code(), ErrorCode::Io);
    assert_eq!(v.value()?, Some(7));
    fs::rename(moved, &dir)?;
    let unchanged = f.snapshot(&mut db, 2)?;
    assert_eq!(
        unchanged
            .as_incremental_remote()
            .unwrap()
            .shared_state
            .len(),
        1
    );
    assert_eq!(f.uploads(), 1);
    db.notify_checkpoint_complete(2)?;

    // Let the shared upload succeed, then fail the exclusive manifest.
    v.update(10)?;
    fs::write(f.root.join("chk-3"), b"not a directory")?;
    assert!(f.snapshot(&mut db, 3).is_err());
    assert!(db.notify_checkpoint_complete(3).is_err());
    db.notify_checkpoint_aborted(3)?;
    assert_eq!(f.uploads(), 2);
    let retry = f.snapshot(&mut db, 4)?;
    assert_eq!(f.uploads(), 3);
    let original = &first.as_incremental_remote().unwrap().shared_state[0];
    let reused = &retry.as_incremental_remote().unwrap().shared_state[0];
    assert_eq!(path(&original.handle), path(&reused.handle));
    let mut restored = f.db("restore", vec![retry])?;
    restored.set_current_key(42)?;
    assert_eq!(value(&mut restored, 1)?.value()?, Some(10));
    Ok(())
}

#[test]
fn empty_checkpoint_inline_reuse_and_private_sst_promotion() -> Result<()> {
    let f = Fixture::new();
    let mut db = f.db("db", vec![])?;
    let empty = f.snapshot(&mut db, 1)?;
    assert!(empty
        .as_incremental_remote()
        .unwrap()
        .shared_state
        .is_empty());
    db.notify_checkpoint_complete(1)?;
    db.set_current_key(42)?;
    value(&mut db, 0)?.update(1)?;
    let frozen = db.sync_prepare_resources(2)?;
    let inline = finish(&db, frozen, 2, f.factory(2, 4096))?;
    db.notify_checkpoint_complete(2)?;
    db.dispose()?;
    let mut reopened = f.db("db", vec![])?;
    let third = f.snapshot(&mut reopened, 3)?;
    let remote = third.as_incremental_remote().unwrap();
    assert_eq!(
        third.checkpointed_size(),
        remote.meta_state_handle.state_size()
    );
    assert!(matches!(
        remote.shared_state[0].handle,
        StreamStateHandle::Inline(_)
    ));
    assert!(!f.root.join("shared").exists());

    let mut private = inline.as_incremental_remote().unwrap().clone();
    private.private_state = std::mem::take(&mut private.shared_state);
    let mut restored = f.db("private", vec![Arc::new(private)])?;
    restored.set_current_key(42)?;
    assert_eq!(value(&mut restored, 0)?.value()?, Some(1));
    let promoted = f.snapshot(&mut restored, 4)?;
    assert_eq!(f.uploads(), 1);
    assert_eq!(promoted.checkpointed_size(), promoted.state_size());
    assert!(promoted
        .as_incremental_remote()
        .unwrap()
        .private_state
        .is_empty());
    Ok(())
}

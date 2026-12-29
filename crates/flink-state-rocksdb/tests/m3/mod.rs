use super::*;
use flink_core::{AppendingState, JobID, ListState, MapState, SubtaskIndex};
use flink_state::{
    load_savepoint, rescale_operator_state, CheckpointStorageAccess, CheckpointType,
    CompletedCheckpointPayload, FsCheckpointStorageAccess, FsCompletedCheckpointStore,
    OperatorSubtaskState,
};
use flink_state_rocksdb::RocksDBTuning;
use std::collections::HashMap;

struct Views {
    value: Arc<dyn ValueState<i32>>,
    list: Arc<dyn ListState<i32>>,
    map: Arc<dyn MapState<i32, i32>>,
    reduce: Arc<dyn AppendingState<i32, i32>>,
    aggregate: Arc<dyn AppendingState<i32, String>>,
}

impl Views {
    fn new(db: &mut Backend) -> Result<Self> {
        Ok(Self {
            value: value(db, 1)?,
            list: db.get_list_state(1, int(), &v1::ListStateDescriptor::new("l", int()))?,
            map: db.get_map_state(1, int(), &v1::MapStateDescriptor::new("m", int(), int()))?,
            reduce: db.get_reducing_state(
                1,
                int(),
                &v1::ReducingStateDescriptor::new("r", int(), Arc::new(|x, y| Ok(x + y))),
            )?,
            aggregate: db.get_aggregating_state(
                1,
                int(),
                &v1::AggregatingStateDescriptor::new("a", Arc::new(LongSerializer), Arc::new(Sum)),
            )?,
        })
    }

    fn write(&self, n: i32) -> Result<()> {
        self.value.update(n)?;
        self.list.add(n)?;
        self.map.put(n, n * 10)?;
        self.reduce.add(n)?;
        self.aggregate.add(n)
    }

    fn check(&self, n: i32, extra: &[i32]) -> Result<()> {
        let expected: Vec<_> = [n].into_iter().chain(extra.iter().copied()).collect();
        assert_eq!(self.value.value()?, expected.last().copied());
        assert_eq!(self.list.get()?, expected);
        assert_eq!(
            self.map.entries()?,
            expected.iter().map(|i| (*i, i * 10)).collect::<Vec<_>>()
        );
        let sum: i32 = expected.iter().sum();
        assert_eq!(self.reduce.get()?, Some(sum));
        assert_eq!(self.aggregate.get()?, Some(format!("sum={sum}")));
        Ok(())
    }
}

fn barrier(id: u64) -> CheckpointBarrier {
    CheckpointBarrier {
        id,
        timestamp: 1,
        options: BarrierOptions::Aligned,
    }
}

fn shard(p: i32, i: i32) -> Result<KeyGroupRange> {
    KeyGroupRangeAssignment::compute_key_group_range_for_operator_index(8, p, i)
}

fn rescale(old: i32, new: i32) -> Result<()> {
    let f = Fixture::new();
    let fs = Arc::new(LocalFileSystem);
    let base = FsPath::new(&f.root);
    let job = JobID::new();
    let store = FsCompletedCheckpointStore::new(fs.clone(), base.clone(), job, 1)?;
    let access =
        FsCheckpointStorageAccess::new(fs, base.clone(), Some(base.join("exports")), 64, 0);
    let dir = access.initialize_location_for_savepoint(2, None)?;
    let factory = access.resolve_checkpoint_storage_location(2, &dir)?;
    let runtime = runtime::Builder::new_current_thread().build()?;
    let mut periodic = HashMap::new();
    let mut saved = HashMap::new();
    for i in (0..old).rev() {
        let range = shard(old, i)?;
        let mut db = f.open("source", range, true, vec![])?;
        let views = Views::new(&mut db)?;
        for group in range.iter() {
            db.set_current_key(key_for(group))?;
            views.write(group + 1)?;
        }
        let SnapshotResult::Snapshot {
            job_manager_owned_snapshot: cp,
            ..
        } = runtime.block_on(db.snapshot_with_type(
            barrier(1),
            CheckpointType::Checkpoint,
            f.factory(1, 0),
        ))?
        else {
            panic!("missing incremental checkpoint")
        };
        db.notify_checkpoint_complete(1)?;
        let shared = &cp.as_incremental_remote().unwrap().shared_state[0].handle;
        let uploads = f.uploads();
        for group in range.iter() {
            db.set_current_key(key_for(group))?;
            views.write(group + 11)?;
        }
        let future = db.snapshot_with_type(barrier(2), CheckpointType::Savepoint, factory.clone());
        // Neither the prior confirmed SST nor these later writes alone represent this cut.
        for group in range.iter() {
            db.set_current_key(key_for(group))?;
            views.write(99)?;
        }
        let SnapshotResult::Snapshot {
            job_manager_owned_snapshot: handle,
            ..
        } = runtime.block_on(future)?
        else {
            panic!("missing savepoint")
        };
        db.notify_checkpoint_complete(2)?;
        let full = handle.as_key_groups().unwrap();
        assert!(handle.as_incremental_remote().is_none());
        assert_eq!(full.range, range);
        assert_eq!(full.offsets.len(), range.number_of_key_groups() as usize);
        assert_eq!(path(&full.delegate).parent(), Some(dir.as_path()));
        assert_eq!(f.uploads(), uploads);
        let next = f.snapshot(&mut db, 3)?;
        assert_eq!(
            path(&next.as_incremental_remote().unwrap().shared_state[0].handle),
            path(shared)
        );
        db.notify_checkpoint_complete(3)?;
        db.cleanup_expired_files()?;
        db.dispose()?;
        let index = SubtaskIndex(i as u32);
        periodic.insert(
            index,
            OperatorSubtaskState {
                managed_keyed_state: vec![cp],
                ..Default::default()
            },
        );
        saved.insert(
            index,
            OperatorSubtaskState {
                managed_keyed_state: vec![handle],
                ..Default::default()
            },
        );
    }
    let payload = |id, states| CompletedCheckpointPayload {
        job_id: job,
        checkpoint_id: id,
        timestamp: 1,
        completion_timestamp: 2,
        operator_states: [(f.operator, states)].into(),
    };
    store.add_checkpoint_and_subsume_oldest_one(payload(1, periodic))?;
    store.save_savepoint(payload(2, saved), &dir)?;
    store.shutdown(false)?;
    // RocksDB shared streams are coordinator-owned. Remove every external copy.
    for folder in ["shared", "chk-3", "source"] {
        fs::remove_dir_all(f.root.join(folder))?;
    }
    let loaded = load_savepoint(&LocalFileSystem, &dir)?;
    let mut targets = rescale_operator_state(&loaded.operator_states[&f.operator], 8, new as u16)?;
    let mut seen = Vec::new();
    for i in 0..new {
        let range = shard(new, i)?;
        let handles = targets
            .remove(&SubtaskIndex(i as u32))
            .unwrap()
            .managed_keyed_state;
        assert!(handles
            .iter()
            .flat_map(|h| h.key_group_range().iter())
            .eq(range.iter()));
        let mut db = RocksDBStateBackend::embedded(f.options("restored", true))
            // Reopen below must also recover writes made after the savepoint.
            .with_tuning(RocksDBTuning::default().with_write_sync_wal(true))
            .restore_savepoint_shard(f.params(range, handles))?;
        let views = Views::new(&mut db)?;
        for group in 0..8 {
            let select = db.set_current_key(key_for(group));
            if !range.contains(group) {
                assert_eq!(select.unwrap_err().code, ErrorCode::State);
                continue;
            }
            select?;
            seen.push(group);
            views.check(group + 1, &[group + 11])?;
            views.write(50)?;
            views.check(group + 1, &[group + 11, 50])?;
        }
        db.dispose()?;
        let mut reopened = f.open("restored", range, true, vec![])?;
        let views = Views::new(&mut reopened)?;
        for group in range.iter() {
            reopened.set_current_key(key_for(group))?;
            views.check(group + 1, &[group + 11, 50])?;
        }
    }
    assert!(seen.into_iter().eq(0..8));
    Ok(())
}

#[test]
fn independent_savepoint_scales_out_two_to_three() -> Result<()> {
    rescale(2, 3)
}

#[test]
fn independent_savepoint_scales_in_three_to_two() -> Result<()> {
    rescale(3, 2)
}

fn tuned(f: &Fixture, batch: u64, tuning: RocksDBTuning, handles: Vec<Handle>) -> Result<Backend> {
    RocksDBStateBackend::embedded(f.options("tuned", true).with_write_batch_size(batch))
        .with_tuning(tuning)
        .create_keyed_state_backend(f.params(range(0, 7), handles))
}

fn count_ssts(db: &Backend) -> Result<usize> {
    Ok(fs::read_dir(db.local_db_path())?
        .collect::<std::io::Result<Vec<_>>>()?
        .iter()
        .filter(|entry| entry.path().extension().is_some_and(|e| e == "sst"))
        .count())
}

#[test]
fn buffer_budget_flushes_coalesced_batches_with_compaction_disabled() -> Result<()> {
    let f = Fixture::new();
    let tuning = RocksDBTuning::default()
        .with_write_buffer_size(40)
        .with_max_write_buffer_number(2)
        .with_async_compaction_enabled(false)
        .with_compaction_l0_trigger(2);
    let mut db = tuned(&f, 4096, tuning, vec![])?;
    db.set_current_key(42)?;
    for n in [1, 2] {
        value(&mut db, 1)?.update(n)?;
        value(&mut db, 1)?.update(n * 10)?;
        assert!((40..80).contains(&db.stats()?.buffered_bytes));
        assert_eq!(count_ssts(&db)?, n as usize - 1);
        value(&mut db, 2)?.update(n)?;
        assert_eq!(db.stats()?.buffered_bytes, 0);
        assert_eq!(db.stats()?.flushes, n as u64);
    }
    db.wait_for_compaction()?;
    assert_eq!(count_ssts(&db)?, 2);
    assert_eq!(db.stats()?.l0_files, 2);
    assert_eq!(db.stats()?.compactions, 0);
    db.dispose()?;
    let mut reopened = f.db("tuned", vec![])?;
    reopened.set_current_key(42)?;
    assert_eq!(value(&mut reopened, 1)?.value()?, Some(20));
    assert_eq!(value(&mut reopened, 2)?.value()?, Some(2));
    Ok(())
}

#[test]
fn parallel_compaction_preserves_newest_cells_and_incremental_restore() -> Result<()> {
    let f = Fixture::new();
    let tuning = RocksDBTuning::default().with_max_background_compactions(2);
    let mut db = tuned(&f, 1, tuning, vec![])?;
    db.set_current_key(42)?;
    value(&mut db, 1)?.update(1)?;
    let old = f.snapshot(&mut db, 1)?;
    db.notify_checkpoint_complete(1)?;
    value(&mut db, 2)?.update(2)?;
    value(&mut db, 1)?.update(3)?;
    assert_eq!(db.stats()?.l0_files, 3);
    assert_eq!(count_ssts(&db)?, 3);
    value(&mut db, 3)?.update(4)?;
    db.wait_for_compaction()?;
    let stats = db.stats()?;
    assert_eq!((stats.flushes, stats.compactions), (4, 1));
    assert_eq!((stats.live_files, stats.l0_files), (1, 0));
    assert_eq!(stats.last_compaction_workers, 2);
    assert_eq!(count_ssts(&db)?, 1);
    let compacted = f.snapshot(&mut db, 2)?;
    db.notify_checkpoint_complete(2)?;
    assert_eq!(
        compacted
            .as_incremental_remote()
            .unwrap()
            .shared_state
            .len(),
        1
    );
    assert_eq!(compacted.state_size(), compacted.checkpointed_size());
    db.dispose()?;
    let mut original = f.db("old", vec![old])?;
    original.set_current_key(42)?;
    assert_eq!(value(&mut original, 1)?.value()?, Some(1));
    assert_eq!(value(&mut original, 2)?.value()?, None);
    for mut restored in [f.db("tuned", vec![])?, f.db("new", vec![compacted])?] {
        assert_eq!(restored.stats()?.l0_files, 0);
        restored.set_current_key(42)?;
        for (ns, expected) in [(1, 3), (2, 2), (3, 4)] {
            assert_eq!(value(&mut restored, ns)?.value()?, Some(expected));
        }
    }
    Ok(())
}

#[test]
fn small_output_target_splits_runs_without_resurrecting_base_values() -> Result<()> {
    let f = Fixture::new();
    let mut source = f.open("source", range(0, 7), false, vec![])?;
    source.set_current_key(42)?;
    value(&mut source, 1)?.update(7)?;
    let base = f.snapshot(&mut source, 1)?;
    let tuning = RocksDBTuning::default()
        .with_compaction_l0_trigger(2)
        .with_compaction_target_file_size(1);
    let mut db = tuned(&f, 1, tuning, vec![base])?;
    db.set_current_key(42)?;
    value(&mut db, 1)?.clear()?;
    value(&mut db, 2)?.update(42)?;
    db.wait_for_compaction()?;
    assert_eq!(db.stats()?.compactions, 1);
    assert_eq!(count_ssts(&db)?, 3); // One FKGS base plus two indivisible cells.
    value(&mut db, 2)?.update(43)?;
    value(&mut db, 2)?.update(44)?;
    db.wait_for_compaction()?;
    assert_eq!(db.stats()?.compactions, 2);
    assert_eq!(count_ssts(&db)?, 3);
    db.dispose()?;
    let mut reopened = tuned(&f, 1, tuning, vec![])?;
    reopened.set_current_key(42)?;
    assert_eq!(reopened.stats()?.l0_files, 0);
    assert_eq!(value(&mut reopened, 1)?.value()?, None);
    assert_eq!(value(&mut reopened, 2)?.value()?, Some(44));
    Ok(())
}

#[test]
fn corrupted_compaction_input_keeps_the_manifest_retryable() -> Result<()> {
    let f = Fixture::new();
    let mut db = tuned(
        &f,
        1,
        RocksDBTuning::default().with_compaction_l0_trigger(2),
        vec![],
    )?;
    db.set_current_key(42)?;
    let v = value(&mut db, 1)?;
    v.update(1)?;
    let first = fs::read_dir(db.local_db_path())?
        .filter_map(|e| e.ok())
        .find(|e| e.path().extension().is_some_and(|s| s == "sst"))
        .unwrap()
        .path();
    let original = corrupt(&first)?;
    v.update(2)?;
    assert_eq!(
        db.wait_for_compaction().unwrap_err().code,
        ErrorCode::Checkpoint
    );
    assert_eq!(db.stats()?.compaction_failures, 1);
    assert_eq!(db.stats()?.live_files, 2);
    fs::write(first, original)?;
    v.update(3)?;
    db.wait_for_compaction()?;
    assert_eq!(db.stats()?.compactions, 1);
    db.dispose()?;
    let mut reopened = f.db("tuned", vec![])?;
    reopened.set_current_key(42)?;
    assert_eq!(value(&mut reopened, 1)?.value()?, Some(3));
    Ok(())
}

#[test]
fn strict_restore_accepts_full_sources_and_rejects_incomplete_or_invalid_indices() -> Result<()> {
    let f = Fixture::new();
    let mut db = f.db("source", vec![])?;
    db.set_current_key(key_for(4))?;
    value(&mut db, 1)?.update(42)?;
    let inc = f.snapshot(&mut db, 1)?;
    let SnapshotResult::Snapshot {
        job_manager_owned_snapshot: full,
        ..
    } = runtime::Builder::new_current_thread()
        .build()?
        .block_on(db.snapshot_with_type(
            barrier(2),
            CheckpointType::Savepoint,
            f.factory(2, 4096),
        ))?
    else {
        panic!("missing inline savepoint")
    };
    let target = range(3, 5);
    let factory = RocksDBStateBackend::embedded(f.options("target", true));
    let restore = |handles| factory.restore_savepoint_shard(f.params(target, handles));
    let mut restored = restore(vec![full.clone()])?;
    restored.set_current_key(key_for(4))?;
    assert_eq!(value(&mut restored, 1)?.value()?, Some(42));
    restored.dispose()?;
    let partial = full.clone().intersection(range(3, 4)).unwrap();
    let mut wrong = full.as_key_groups().unwrap().clone();
    wrong.offsets[4] += 1;
    for invalid in [
        vec![],
        vec![partial.clone()],
        vec![partial, full.clone()],
        vec![Arc::new(wrong)],
        vec![inc],
    ] {
        assert_eq!(restore(invalid).err().unwrap().code, ErrorCode::Checkpoint);
    }
    let mut different_max = f.params(target, vec![full]);
    different_max.max_parallelism = 9;
    assert!(factory.restore_savepoint_shard(different_max).is_err());
    let mut local = f.open("target", target, true, vec![])?;
    local.set_current_key(key_for(4))?;
    assert_eq!(value(&mut local, 1)?.value()?, Some(42));
    Ok(())
}

#[test]
fn deferred_flush_resumes_on_completion_and_abort_without_losing_late_writes() -> Result<()> {
    let f = Fixture::new();
    let tuning = RocksDBTuning::default().with_compaction_l0_trigger(2);
    let mut db = tuned(&f, 1, tuning, vec![])?;
    db.set_current_key(42)?;
    let v = value(&mut db, 1)?;
    v.update(10)?;
    let old = f.snapshot(&mut db, 1)?;
    v.update(20)?;
    assert_eq!(db.stats()?.flushes, 1);
    db.notify_checkpoint_complete(1)?;
    db.wait_for_compaction()?;
    assert_eq!(db.stats()?.flushes, 2);
    assert_eq!(db.stats()?.compactions, 1);
    let cut = db.sync_prepare_resources(2)?;
    v.update(30)?;
    assert!(db.stats()?.buffered_bytes > 0);
    db.notify_checkpoint_aborted(2)?;
    assert_eq!(db.stats()?.flushes, 3);
    assert!(finish(&db, cut, 2, f.factory(2, 0)).is_err());
    db.dispose()?;
    for (mut restored, expected) in [(f.db("old", vec![old])?, 10), (f.db("tuned", vec![])?, 30)] {
        restored.set_current_key(42)?;
        assert_eq!(value(&mut restored, 1)?.value()?, Some(expected));
    }
    Ok(())
}

#[test]
fn sustained_flushes_and_cleanup_preserve_all_five_views_across_a_cut() -> Result<()> {
    let f = Fixture::new();
    let tuning = RocksDBTuning::default()
        .with_compaction_l0_trigger(2)
        .with_max_background_compactions(2)
        .with_compaction_target_file_size(512);
    let mut db = tuned(&f, 1, tuning, vec![])?;
    let views = Views::new(&mut db)?;
    for group in 0..8 {
        db.set_current_key(key_for(group))?;
        views.write(group + 1)?;
        db.cleanup_expired_files()?;
    }
    let frozen = f.snapshot(&mut db, 1)?;
    db.notify_checkpoint_complete(1)?;
    for group in 0..8 {
        db.set_current_key(key_for(group))?;
        views.write(group + 11)?;
        db.cleanup_expired_files()?;
    }
    db.wait_for_compaction()?;
    let stats = db.stats()?;
    assert!(stats.compactions > 0 && stats.l0_files < 2);
    assert_eq!(stats.compaction_failures, 0);
    assert_eq!(count_ssts(&db)?, stats.live_files);
    db.dispose()?;
    let mut local = f.db("tuned", vec![])?;
    let mut restored = f.db("cut", vec![frozen])?;
    let live = Views::new(&mut local)?;
    let cut = Views::new(&mut restored)?;
    for group in 0..8 {
        local.set_current_key(key_for(group))?;
        restored.set_current_key(key_for(group))?;
        live.check(group + 1, &[group + 11])?;
        cut.check(group + 1, &[])?;
    }
    Ok(())
}

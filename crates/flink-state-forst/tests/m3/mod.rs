use super::*;
use flink_core::{JobID, SubtaskIndex};
use flink_state::{
    load_savepoint, rescale_operator_states, CheckpointStorageAccess, CheckpointType,
    CompletedCheckpointPayload, FsCheckpointStorageAccess, FsCompletedCheckpointStore,
    OperatorSubtaskState,
};
use flink_state_forst::ForStTuning;
use std::collections::HashMap;

impl Views {
    async fn write(&self, n: i32) -> Result<()> {
        self.value.async_update(n).await?;
        self.list.async_add(n).await?;
        self.map.async_put(n, n * 10).await?;
        self.reduce.async_add(n).await?;
        self.aggregate.async_add(n).await
    }

    async fn check(&self, n: i32, extra: &[i32]) -> Result<()> {
        let expected: Vec<_> = [n].into_iter().chain(extra.iter().copied()).collect();
        assert_eq!(self.value.async_value().await?, expected.last().copied());
        assert_eq!(collect(self.list.async_get().await?).await?, expected);
        assert_eq!(
            collect(self.map.async_entries().await?).await?,
            expected.iter().map(|i| (*i, i * 10)).collect::<Vec<_>>()
        );
        let sum: i32 = expected.iter().sum();
        assert_eq!(self.reduce.async_get().await?, Some(sum));
        assert_eq!(self.aggregate.async_get().await?, Some(sum.to_string()));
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

async fn rescale(old: i32, new: i32) -> Result<()> {
    let f = Fixture::new();
    let fs = Arc::new(LocalFileSystem);
    let base = FsPath::new(&f.root);
    let job = JobID::new();
    let store = FsCompletedCheckpointStore::new(fs.clone(), base.clone(), job, 1)?;
    let access =
        FsCheckpointStorageAccess::new(fs, base.clone(), Some(base.join("exports")), 64, 0);
    let dir = access.initialize_location_for_savepoint(2, None)?;
    let factory = access.resolve_checkpoint_storage_location(2, &dir)?;
    let cp_dir = access.initialize_location_for_checkpoint(1)?;
    let cp_factory = access.resolve_checkpoint_storage_location(1, &cp_dir)?;
    let mut periodic = HashMap::new();
    let mut saved = HashMap::new();
    let mut sources = Vec::new();
    for i in (0..old).rev() {
        let groups = shard(old, i)?;
        let mut db = f.open("source", groups, true, vec![])?;
        let views = Views::new(&mut db)?;
        for group in groups.iter() {
            select(&mut db, group);
            views.write(group + 1).await?;
        }
        let SnapshotResult::Snapshot {
            job_manager_owned_snapshot: cp,
            ..
        } = db
            .snapshot_with_type(barrier(1), CheckpointType::Checkpoint, cp_factory.clone())
            .await?
        else {
            panic!("missing incremental checkpoint")
        };
        db.notify_checkpoint_complete(1)?;
        let shared = path(&remote(&cp).shared_state[0].handle).to_owned();
        let uploads = f.uploads();
        for group in groups.iter() {
            select(&mut db, group);
            views.write(group + 11).await?;
        }
        let future = db.snapshot_with_type(barrier(2), CheckpointType::Savepoint, factory.clone());
        for group in groups.iter() {
            select(&mut db, group);
            views.write(99).await?;
        }
        let SnapshotResult::Snapshot {
            job_manager_owned_snapshot: handle,
            ..
        } = future.await?
        else {
            panic!("missing savepoint")
        };
        db.notify_checkpoint_complete(2)?;
        let full = handle.as_key_groups().unwrap();
        assert!(handle.as_incremental_remote().is_none());
        assert_eq!(full.range, groups);
        assert_eq!(full.offsets.len(), groups.number_of_key_groups() as usize);
        assert_eq!(path(&full.delegate).parent(), Some(dir.as_path()));
        assert_eq!(f.uploads(), uploads);
        let next = f.snapshot(&mut db, 3).await?;
        assert_eq!(path(&remote(&next).shared_state[0].handle), shared);
        db.notify_checkpoint_complete(3)?;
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
        sources.push((db, shared));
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
    for (mut db, shared) in sources {
        db.subsume_checkpoint(1)?;
        assert!(shared.exists()); // Checkpoint 3 still references the original file.
        db.subsume_checkpoint(3)?;
        db.cleanup_expired_files()?;
        assert!(!shared.exists());
        db.dispose()?;
    }
    fs::remove_dir_all(f.root.join("shared"))?;
    fs::remove_dir_all(f.root.join("source"))?;
    let loaded = load_savepoint(&LocalFileSystem, &dir)?;
    let mut targets = rescale_operator_states(
        &loaded.operator_states,
        8,
        &[(f.operator, new as u16)].into(),
    )?
    .remove(&f.operator)
    .unwrap();
    let mut seen = Vec::new();
    for i in 0..new {
        let groups = shard(new, i)?;
        let handles = targets
            .remove(&SubtaskIndex(i as u32))
            .unwrap()
            .managed_keyed_state;
        assert!(handles
            .iter()
            .flat_map(|h| h.key_group_range().iter())
            .eq(groups.iter()));
        let mut db = local(&f, "restored")
            .with_incremental_checkpoints(true)
            .restore_savepoint_shard(params(&f, groups, handles))?;
        db.setup(Arc::new(Dispatch(db.create_state_executor()?)))?;
        let views = Views::new(&mut db)?;
        for group in 0..8 {
            select(&mut db, group);
            if !groups.contains(group) {
                assert_eq!(
                    views.value.async_value().await.unwrap_err().code,
                    ErrorCode::State
                );
                assert_eq!(
                    views.list.async_add(99).await.unwrap_err().code,
                    ErrorCode::State
                );
                continue;
            }
            seen.push(group);
            views.check(group + 1, &[group + 11]).await?;
            views.write(50).await?;
            views.check(group + 1, &[group + 11, 50]).await?;
        }
        db.dispose()?;
        let mut reopened = f.open("restored", groups, true, vec![])?;
        let views = Views::new(&mut reopened)?;
        for group in groups.iter() {
            select(&mut reopened, group);
            views.check(group + 1, &[group + 11, 50]).await?;
        }
    }
    assert!(seen.into_iter().eq(0..8));
    Ok(())
}

#[test]
fn independent_savepoint_scales_out_two_to_three() -> Result<()> {
    run(rescale(2, 3))
}

#[test]
fn independent_savepoint_scales_in_three_to_two() -> Result<()> {
    run(rescale(3, 2))
}

fn local(f: &Fixture, dir: &str) -> ForStStateBackend<LocalForStFactory> {
    ForStStateBackend {
        storage: ForStStorage {
            local_base_path: FsPath::new(f.root.join(dir)),
            remote_base_path: FsPath::new(f.root.join("remote")),
            remote_fs: Arc::new(LocalFileSystem),
        },
        memory: Default::default(),
        factory: LocalForStFactory,
    }
}

fn params(f: &Fixture, groups: KeyGroupRange, handles: Vec<Handle>) -> KeyedBackendParameters<i32> {
    KeyedBackendParameters {
        operator_id: f.operator,
        key_group_range: groups,
        max_parallelism: 8,
        key_serializer: int(),
        memory_manager: Arc::new(MemoryManager::new(4096)),
        restore_handles: handles,
    }
}

fn tuned(f: &Fixture, incremental: bool, tuning: ForStTuning) -> Result<Backend> {
    let mut db = local(f, "tuned")
        .with_incremental_checkpoints(incremental)
        .with_tuning(tuning)
        .create_async_keyed_state_backend(params(f, range(0, 7), vec![]))?;
    db.setup(Arc::new(Dispatch(db.create_state_executor()?)))?;
    select(&mut db, 0);
    Ok(db)
}

fn count_segments(db: &Backend) -> Result<usize> {
    Ok(fs::read_dir(db.local_db_path())?
        .collect::<std::io::Result<Vec<_>>>()?
        .iter()
        .filter(|entry| entry.path().extension().is_some_and(|e| e == "fst"))
        .count())
}

#[test]
fn executor_counts_overwrites_and_keeps_reads_in_batch_order() -> Result<()> {
    use flink_state::StateRequestType::{ValueGet, ValueUpdate};
    run(async {
        let f = Fixture::new();
        let tuning = ForStTuning::default()
            .with_write_batch_size(2)
            .with_async_compaction_enabled(false)
            .with_compaction_l0_trigger(2);
        let mut db = tuned(&f, true, tuning)?;
        let executor = db.create_state_executor()?;
        let mut batch = executor.create_state_request_container();
        let key = 42;
        let group = KeyGroupRangeAssignment::assign_to_key_group(&key, 8)?;
        let context = Arc::new(RecordContext::new(Arc::new(()), key, group, EpochId(0), 0));
        db.switch_context(Some(context.clone()));
        let mut offer = |op, value: Option<i32>| {
            let (mut request, response) = StateRequest::new(
                context.clone(),
                Some("v".into()),
                op,
                value.map(|n| Bytes::copy_from_slice(&n.to_be_bytes())),
            );
            request.namespace = Some(Bytes::copy_from_slice(&1_i32.to_be_bytes()));
            batch.offer(request).unwrap();
            response
        };
        let first = offer(ValueUpdate, Some(10));
        let middle = offer(ValueGet, None);
        let last = offer(ValueUpdate, Some(20));
        executor.execute_batch_requests(batch).await?;
        first.await?;
        assert_eq!(&middle.await?.unwrap()[..], &10_i32.to_be_bytes());
        last.await?;
        assert_eq!(db.stats()?.flushes, 1);
        assert_eq!(count_segments(&db)?, 1);
        let v = value(&mut db, 1)?;
        assert_eq!(v.async_value().await?, Some(20));
        v.async_update(30).await?;
        assert_eq!(db.stats()?.buffered_writes, 1);
        assert!(db.stats()?.buffered_bytes > 0);
        v.async_update(40).await?;
        db.wait_for_compaction()?;
        assert_eq!(count_segments(&db)?, 2);
        let stats = db.stats()?;
        assert_eq!(
            (stats.flushes, stats.compactions, stats.l0_files),
            (2, 0, 2)
        );
        assert_eq!((stats.buffered_bytes, stats.buffered_writes), (0, 0));
        db.dispose()?;
        let mut reopened = f.db("tuned", vec![])?;
        reopened.switch_context(Some(context));
        assert_eq!(value(&mut reopened, 1)?.async_value().await?, Some(40));
        Ok(())
    })
}

#[test]
fn parallel_merge_keeps_retained_files_until_subsumption() -> Result<()> {
    run(async {
        let f = Fixture::new();
        let tuning = ForStTuning::default()
            .with_write_buffer_size(1)
            .with_max_background_compactions(2);
        let mut db = tuned(&f, true, tuning)?;
        let views = Views::new(&mut db)?;
        views.value.async_update(10).await?;
        assert_eq!(db.stats()?.flushes, 1);
        let old = f.snapshot(&mut db, 1).await?;
        db.notify_checkpoint_complete(1)?;
        let original = &remote(&old).shared_state[0];
        let local = db.local_db_path().join(&original.local_path);
        let shared = path(&original.handle);
        views.list.async_add(5).await?;
        views.value.async_update(30).await?;
        assert_eq!(db.stats()?.l0_files, 3);
        views.list.async_clear().await?;
        db.wait_for_compaction()?;
        let stats = db.stats()?;
        assert_eq!(
            (
                stats.flushes,
                stats.compactions,
                stats.last_compaction_workers
            ),
            (4, 1, 2)
        );
        assert_eq!((stats.l0_files, stats.live_files), (0, 1));
        assert_eq!(count_segments(&db)?, 2); // The old checkpoint still pins its input.
        assert!(local.exists() && shared.exists());
        let new = f.snapshot(&mut db, 2).await?;
        db.notify_checkpoint_complete(2)?;
        assert_eq!(remote(&new).shared_state.len(), 1);
        assert_eq!(new.state_size(), new.checkpointed_size());
        let mut previous = f.db("old", vec![old.clone()])?;
        assert_eq!(value(&mut previous, 1)?.async_value().await?, Some(10));
        db.subsume_checkpoint(1)?;
        assert!(!local.exists() && !shared.exists());
        assert_eq!(count_segments(&db)?, 1);
        db.dispose()?;
        for mut restored in [f.db("tuned", vec![])?, f.db("new", vec![new])?] {
            let views = Views::new(&mut restored)?;
            assert_eq!(restored.stats()?.l0_files, 0);
            assert_eq!(views.value.async_value().await?, Some(30));
            assert!(collect(views.list.async_get().await?).await?.is_empty());
        }
        Ok(())
    })
}

#[test]
fn full_mode_imports_legacy_image_and_compacts_tombstones() -> Result<()> {
    run(async {
        let f = Fixture::new();
        let mut legacy = f.open("tuned", range(0, 7), false, vec![])?;
        value(&mut legacy, 1)?.async_update(42).await?;
        legacy.dispose()?;
        let tuning = ForStTuning::default()
            .with_write_batch_size(1)
            .with_compaction_l0_trigger(2);
        let mut db = tuned(&f, false, tuning)?;
        let views = Views::new(&mut db)?;
        assert_eq!(views.value.async_value().await?, Some(42));
        views.value.async_clear().await?;
        views.map.async_put(2, 10).await?;
        db.wait_for_compaction()?;
        assert_eq!(db.stats()?.compactions, 1);
        assert_eq!(count_segments(&db)?, 2); // Base and merged changes.
        assert!(f.snapshot(&mut db, 1).await?.as_key_groups().is_some());
        db.dispose()?;
        let mut reopened = f.db("tuned", vec![])?;
        let views = Views::new(&mut reopened)?;
        assert_eq!(views.value.async_value().await?, None);
        assert_eq!(views.map.async_get(2).await?, Some(10));
        Ok(())
    })
}

#[test]
fn corrupted_input_is_reported_without_retiring_live_files() -> Result<()> {
    run(async {
        let f = Fixture::new();
        let tuning = ForStTuning::default()
            .with_write_batch_size(1)
            .with_compaction_l0_trigger(2);
        let mut db = tuned(&f, true, tuning)?;
        let v = value(&mut db, 1)?;
        v.async_update(1).await?;
        let first = fs::read_dir(db.local_db_path())?
            .filter_map(|e| e.ok())
            .find(|e| e.path().extension().is_some_and(|s| s == "fst"))
            .unwrap()
            .path();
        let original = tamper(&first)?;
        v.async_update(2).await?;
        assert_eq!(
            db.wait_for_compaction().unwrap_err().code,
            ErrorCode::Checkpoint
        );
        assert_eq!(db.stats()?.compaction_failures, 1);
        assert_eq!(db.stats()?.live_files, 2);
        fs::write(first, original)?;
        v.async_update(3).await?;
        db.wait_for_compaction()?;
        assert_eq!(db.stats()?.compactions, 1);
        db.dispose()?;
        let mut reopened = f.db("tuned", vec![])?;
        assert_eq!(value(&mut reopened, 1)?.async_value().await?, Some(3));
        Ok(())
    })
}

#[test]
fn strict_restore_rejects_gaps_overlaps_invalid_offsets_and_layout_changes() -> Result<()> {
    run(async {
        let f = Fixture::new();
        let mut db = f.db("source", vec![])?;
        select(&mut db, 4);
        value(&mut db, 1)?.async_update(42).await?;
        let inc = f.snapshot(&mut db, 1).await?;
        let stream = Arc::new(FsCheckpointStreamFactory::new(
            Arc::new(LocalFileSystem),
            FsPath::new(f.root.join("savepoint")),
            FsPath::new(f.root.join("shared")),
            64,
            4096,
        ));
        let SnapshotResult::Snapshot {
            job_manager_owned_snapshot: full,
            ..
        } = db
            .snapshot_with_type(barrier(2), CheckpointType::Savepoint, stream)
            .await?
        else {
            panic!("missing inline savepoint")
        };
        let target = range(3, 5);
        let backend = local(&f, "target").with_incremental_checkpoints(true);
        let restore = |handles| backend.restore_savepoint_shard(params(&f, target, handles));
        let mut restored = restore(vec![full.clone()])?;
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
        let mut different_max = params(&f, target, vec![full]);
        different_max.max_parallelism = 9;
        assert!(backend.restore_savepoint_shard(different_max).is_err());
        let mut reopened = f.open("target", target, true, vec![])?;
        select(&mut reopened, 4);
        assert_eq!(value(&mut reopened, 1)?.async_value().await?, Some(42));
        Ok(())
    })
}

#[test]
fn pending_cut_survives_reopen_and_defers_flush_until_confirmation_or_abort() -> Result<()> {
    run(async {
        let f = Fixture::new();
        let tuning = ForStTuning::default()
            .with_write_batch_size(1)
            .with_compaction_l0_trigger(2);
        let mut db = tuned(&f, true, tuning)?;
        let v = value(&mut db, 1)?;
        v.async_update(10).await?;
        let old = f.snapshot(&mut db, 1).await?;
        db.dispose()?;
        let mut db = tuned(&f, true, tuning)?;
        let v = value(&mut db, 1)?;
        v.async_update(20).await?;
        assert_eq!(db.stats()?.flushes, 0);
        db.notify_checkpoint_complete(1)?;
        db.wait_for_compaction()?;
        assert_eq!(db.stats()?.flushes, 1);
        assert_eq!(db.stats()?.compactions, 1);
        let cut = db.sync_prepare_resources(2)?;
        v.async_update(30).await?;
        assert_eq!(db.stats()?.buffered_writes, 1);
        db.notify_checkpoint_aborted(2)?;
        assert_eq!(db.stats()?.flushes, 2);
        assert!(f.finish(&db, cut, 2, 0).await.is_err());
        db.dispose()?;
        let mut local = f.db("tuned", vec![])?;
        assert_eq!(value(&mut local, 1)?.async_value().await?, Some(30));
        let mut restored = f.db("old", vec![old])?;
        assert_eq!(value(&mut restored, 1)?.async_value().await?, Some(10));
        Ok(())
    })
}

#[test]
fn sustained_async_flushes_and_cleanup_preserve_all_views_across_a_cut() -> Result<()> {
    run(async {
        let f = Fixture::new();
        let tuning = ForStTuning::default()
            .with_write_batch_size(1)
            .with_compaction_l0_trigger(2)
            .with_max_background_compactions(2);
        let mut db = tuned(&f, true, tuning)?;
        let views = Views::new(&mut db)?;
        for group in 0..8 {
            select(&mut db, group);
            views.write(group + 1).await?;
            db.cleanup_expired_files()?;
        }
        let frozen = f.snapshot(&mut db, 1).await?;
        db.notify_checkpoint_complete(1)?;
        for group in 0..8 {
            select(&mut db, group);
            views.write(group + 11).await?;
            db.cleanup_expired_files()?;
        }
        db.wait_for_compaction()?;
        let stats = db.stats()?;
        assert!(stats.compactions > 0 && stats.l0_files < 2);
        assert_eq!(stats.compaction_failures, 0);
        db.dispose()?;
        let mut local = f.db("tuned", vec![])?;
        let mut restored = f.db("cut", vec![frozen])?;
        let live = Views::new(&mut local)?;
        let cut = Views::new(&mut restored)?;
        for group in 0..8 {
            select(&mut local, group);
            select(&mut restored, group);
            live.check(group + 1, &[group + 11]).await?;
            cut.check(group + 1, &[]).await?;
        }
        Ok(())
    })
}

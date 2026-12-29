use super::*;
use flink_state::CheckpointType;
use flink_state_rocksdb::RocksDBConfigurableOptions;
use std::time::Instant;

#[test]
fn repeated_writes_only_publish_each_operation_in_sync_mode() -> Result<()> {
    let f = Fixture::new();
    for sync in [false, true] {
        let mut db = if sync {
            f.sync_db("sync")?
        } else {
            f.db("buffered", vec![])?
        };
        let manifest = db.local_db_path().join("MANIFEST");
        let initial = fs::read(&manifest)?;
        let v = value(&mut db, 1)?;
        let start = Instant::now();
        for i in 0..512 {
            db.set_current_key(i % 32)?;
            v.update(i)?;
        }
        // Timing is diagnostic only. Gate on actual persistence, independent
        // of filesystem speed, cache state or scheduling on the test host.
        println!(
            "write_sync_wal={sync} ops/s={:.0}",
            512.0 / start.elapsed().as_secs_f64()
        );
        assert_eq!(v.value()?, Some(511));
        let stats = db.stats()?;
        assert!(stats.buffered_bytes > 0);
        assert_eq!((stats.flushes, stats.live_files), (0, 0));
        assert_eq!(fs::read(&manifest)? != initial, sync);
        db.dispose()?;
        let mut reopened = f.db(if sync { "sync" } else { "buffered" }, vec![])?;
        let v = value(&mut reopened, 1)?;
        for key in 0..32 {
            reopened.set_current_key(key)?;
            assert_eq!(v.value()?, sync.then_some(480 + key));
        }
    }
    Ok(())
}

#[test]
fn configured_sync_wal_recovers_each_update_and_tombstone_without_snapshot() -> Result<()> {
    let f = Fixture::new();
    let config = RocksDBConfigurableOptions::from_config([(
        "state.backend.rocksdb.write.sync-wal",
        "true",
    )])?;
    let factory =
        RocksDBStateBackend::embedded(f.options("db", false)).with_configurable_options(config);
    let open = || factory.create_keyed_state_backend(f.params(range(0, 7), vec![]));
    let mut db = open()?;
    for next in [Some(1), Some(2), None, Some(3)] {
        db.set_current_key(7)?;
        let v = value(&mut db, 1)?;
        let manifest = db.local_db_path().join("MANIFEST");
        let before = fs::read(&manifest)?;
        match next {
            Some(n) => v.update(n)?,
            None => v.clear()?,
        }
        assert_ne!(fs::read(manifest)?, before);
        let buffered = db.stats()?.buffered_bytes;
        drop(v);
        drop(db);
        db = open()?;
        assert_eq!(db.stats()?.buffered_bytes, buffered);
        db.set_current_key(7)?;
        assert_eq!(value(&mut db, 1)?.value()?, next);
    }
    Ok(())
}

#[test]
fn snapshots_persist_all_buffered_keys_before_completion_notification() -> Result<()> {
    let runtime = runtime::Builder::new_current_thread().build()?;
    for (incremental, kind) in [
        (false, CheckpointType::Checkpoint),
        (true, CheckpointType::Checkpoint),
        (true, CheckpointType::Savepoint),
    ] {
        let f = Fixture::new();
        let mut db = f.open("live", range(0, 7), incremental, vec![])?;
        let v = value(&mut db, 1)?;
        let manifest = db.local_db_path().join("MANIFEST");
        let initial = fs::read(&manifest)?;
        for key in 0..2048 {
            db.set_current_key(key)?;
            v.update(key + 10)?;
        }
        assert_eq!(fs::read(&manifest)?, initial);
        let barrier = CheckpointBarrier {
            id: 1,
            timestamp: 0,
            options: BarrierOptions::Aligned,
        };
        let future = db.snapshot_with_type(barrier, kind, f.factory(1, 0));
        assert_ne!(fs::read(&manifest)?, initial);
        v.update(-1)?;
        let SnapshotResult::Snapshot {
            job_manager_owned_snapshot: handle,
            ..
        } = runtime.block_on(future)?
        else {
            panic!("missing snapshot")
        };
        db.dispose()?;
        for mut restored in [f.db("live", vec![])?, f.db("remote", vec![handle])?] {
            let v = value(&mut restored, 1)?;
            for key in 0..2048 {
                restored.set_current_key(key)?;
                assert_eq!(v.value()?, Some(key + 10), "key {key}");
            }
        }
    }
    Ok(())
}

#[test]
fn savepoint_during_checkpoint_persists_its_own_cut() -> Result<()> {
    let f = Fixture::new();
    let mut db = f.db("live", vec![])?;
    db.set_current_key(7)?;
    let v = value(&mut db, 1)?;
    v.update(1)?;
    let first = f.snapshot(&mut db, 1)?;
    v.update(2)?;
    let barrier = CheckpointBarrier {
        id: 2,
        timestamp: 0,
        options: BarrierOptions::Aligned,
    };
    let future = db.snapshot_with_type(barrier, CheckpointType::Savepoint, f.factory(2, 0));
    v.clear()?;
    let SnapshotResult::Snapshot {
        job_manager_owned_snapshot: saved,
        ..
    } = runtime::Builder::new_current_thread()
        .build()?
        .block_on(future)?
    else {
        panic!("missing savepoint")
    };
    db.dispose()?;
    for (dir, handles, expected) in [
        ("checkpoint", vec![first], 1),
        ("savepoint", vec![saved], 2),
        ("live", vec![], 2),
    ] {
        let mut restored = f.db(dir, handles)?;
        restored.set_current_key(7)?;
        assert_eq!(value(&mut restored, 1)?.value()?, Some(expected));
    }
    Ok(())
}

#[test]
fn failed_manifest_publication_preserves_the_batch_for_snapshot_retry() -> Result<()> {
    let f = Fixture::new();
    let mut db = f.db("live", vec![])?;
    db.set_current_key(3)?;
    let v = value(&mut db, 0)?;
    v.update(11)?;
    let buffered = db.stats()?.buffered_bytes;
    let manifest = db.local_db_path().join("MANIFEST");
    let backup = f.root.join("previous");
    fs::rename(&manifest, &backup)?;
    fs::create_dir(&manifest)?;
    assert_eq!(f.snapshot(&mut db, 1).unwrap_err().code(), ErrorCode::Io);
    assert_eq!(db.cleanup_expired_files()?, 0);
    assert_eq!(v.value()?, Some(11));
    assert_eq!(db.stats()?.buffered_bytes, buffered);
    fs::remove_dir(&manifest)?;
    fs::rename(backup, manifest)?;
    f.snapshot(&mut db, 1)?;
    db.notify_checkpoint_complete(1)?;
    assert_eq!(db.stats()?.buffered_bytes, 0);
    assert_eq!(fs::read_dir(db.local_db_path())?.count(), 2);
    db.dispose()?;
    let mut reopened = f.db("live", vec![])?;
    reopened.set_current_key(3)?;
    assert_eq!(value(&mut reopened, 0)?.value()?, Some(11));
    Ok(())
}

#[test]
fn buffered_writes_need_no_disk_until_flush_and_failed_flush_is_retryable() -> Result<()> {
    let f = Fixture::new();
    let mut db = RocksDBStateBackend::embedded(f.options("live", true).with_write_batch_size(80))
        .create_keyed_state_backend(f.params(range(0, 7), vec![]))?;
    let v = value(&mut db, 1)?;
    let moved = f.root.join("away");
    fs::rename(db.local_db_path(), &moved)?;
    db.set_current_key(1)?;
    for i in 0..1024 {
        v.update(i)?;
    }
    let bytes = db.stats()?.buffered_bytes;
    assert!(bytes < 80);
    db.set_current_key(2)?;
    assert_eq!(v.update(2).unwrap_err().code, ErrorCode::Io);
    assert_eq!(v.value()?, None);
    assert_eq!(db.stats()?.buffered_bytes, bytes);
    fs::rename(moved, db.local_db_path())?;
    v.update(2)?;
    assert_eq!(db.stats()?.buffered_bytes, 0);
    assert_eq!(db.stats()?.flushes, 1);
    db.dispose()?;
    let mut reopened = f.db("live", vec![])?;
    reopened.set_current_key(1)?;
    assert_eq!(value(&mut reopened, 1)?.value()?, Some(1023));
    reopened.set_current_key(2)?;
    assert_eq!(value(&mut reopened, 1)?.value()?, Some(2));
    Ok(())
}

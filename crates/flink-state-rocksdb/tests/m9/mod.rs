use super::*;
use flink_state_rocksdb::RocksDBConfigurableOptions;
use std::time::{Duration, Instant};

fn configured(
    f: &Fixture,
    dir: &str,
    config: RocksDBConfigurableOptions,
    handles: Vec<Handle>,
) -> Result<Backend> {
    RocksDBStateBackend::embedded(f.options(dir, !config.incremental_checkpoints))
        .with_configurable_options(config)
        .create_keyed_state_backend(f.params(range(0, 7), handles))
}

fn staged(db: &Backend) -> Result<Vec<PathBuf>> {
    Ok(fs::read_dir(db.local_db_path())?
        .collect::<std::io::Result<Vec<_>>>()?
        .into_iter()
        .filter(|e| e.file_name().to_string_lossy().starts_with("cut-"))
        .map(|e| e.path())
        .collect())
}

#[cfg(unix)]
fn linked(path: &Path) -> Result<bool> {
    use std::os::unix::fs::MetadataExt;
    Ok(fs::metadata(path)?.nlink() > 1)
}

#[test]
fn incremental_cut_links_or_copies_only_unconfirmed_ssts() -> Result<()> {
    for use_links in [true, false] {
        let f = Fixture::new();
        let config = RocksDBConfigurableOptions::from_config([
            ("execution.checkpointing.incremental", "true"),
            (
                "state.backend.rocksdb.use-hard-links-for-incremental-sst",
                if use_links { "true" } else { "false" },
            ),
        ])?;
        let mut db = configured(&f, "live", config, vec![])?;
        db.set_current_key(7)?;
        let v = value(&mut db, 1)?;
        v.update(42)?;
        let cut = db.sync_prepare_resources(1)?;
        assert_eq!(db.cleanup_expired_files()?, 0);
        let files = staged(&db)?;
        assert_eq!(files.len(), 1);
        #[cfg(unix)]
        assert_eq!(linked(&files[0])?, use_links);
        let bytes = fs::read(&files[0])?;
        let first = finish(&db, cut, 1, f.factory(1, 0))?;
        assert!(staged(&db)?.is_empty());
        let initial = &first.as_incremental_remote().unwrap().shared_state[0];
        assert_eq!(fs::read(path(&initial.handle))?, bytes);
        db.notify_checkpoint_complete(1)?;

        let cut = db.sync_prepare_resources(2)?;
        assert!(staged(&db)?.is_empty());
        v.update(43)?;
        let unchanged = finish(&db, cut, 2, f.factory(2, 0))?;
        db.notify_checkpoint_complete(2)?;
        let remote = unchanged.as_incremental_remote().unwrap();
        assert_eq!(
            unchanged.checkpointed_size(),
            remote.meta_state_handle.state_size()
        );
        assert_eq!(path(&initial.handle), path(&remote.shared_state[0].handle));
        let cut = db.sync_prepare_resources(3)?;
        assert_eq!(staged(&db)?.len(), 1);
        let changed = finish(&db, cut, 3, f.factory(3, 0))?;
        db.notify_checkpoint_complete(3)?;
        assert_eq!(f.uploads(), 2);
        assert_eq!(
            changed.as_incremental_remote().unwrap().shared_state.len(),
            2
        );
        for (dir, handle, expected) in [("before", unchanged, 42), ("after", changed, 43)] {
            let mut restored = configured(&f, dir, config, vec![handle])?;
            restored.set_current_key(7)?;
            assert_eq!(value(&mut restored, 1)?.value()?, Some(expected));
        }
    }
    Ok(())
}

#[test]
fn cancelled_failed_and_overlapping_cuts_release_their_own_staging_files() -> Result<()> {
    let f = Fixture::new();
    let config = RocksDBConfigurableOptions {
        incremental_checkpoints: true,
        ..Default::default()
    };
    let mut db = configured(&f, "live", config, vec![])?;
    db.set_current_key(1)?;
    let v = value(&mut db, 1)?;
    v.update(7)?;
    let one = db.sync_prepare_resources(1)?;
    let two = db.sync_prepare_resources(2)?;
    assert_eq!(staged(&db)?.len(), 2);
    drop(one);
    assert_eq!(staged(&db)?.len(), 1);
    db.notify_checkpoint_aborted(1)?;
    fs::write(f.root.join("chk-2"), b"blocked")?;
    assert!(finish(&db, two, 2, f.factory(2, 0)).is_err());
    assert!(staged(&db)?.is_empty());
    db.notify_checkpoint_aborted(2)?;
    let aborted = db.sync_prepare_resources(3)?;
    db.notify_checkpoint_aborted(3)?;
    assert!(staged(&db)?.is_empty());
    assert!(finish(&db, aborted, 3, f.factory(3, 0)).is_err());
    let retry = f.snapshot(&mut db, 4)?;
    db.notify_checkpoint_complete(4)?;
    let mut restored = configured(&f, "restore", config, vec![retry])?;
    restored.set_current_key(1)?;
    assert_eq!(value(&mut restored, 1)?.value()?, Some(7));
    Ok(())
}

#[test]
fn failed_staging_does_not_retire_live_files_or_leave_a_private_flush() -> Result<()> {
    let f = Fixture::new();
    let config = RocksDBConfigurableOptions {
        incremental_checkpoints: true,
        write_buffer_size: 80,
        ..Default::default()
    };
    let mut db = configured(&f, "live", config, vec![])?;
    let v = value(&mut db, 1)?;
    for key in 0..3 {
        db.set_current_key(key)?;
        v.update(key + 10)?;
    }
    assert_eq!(db.stats()?.flushes, 1);
    let dir = db.local_db_path().to_owned();
    let files = || -> Result<Vec<PathBuf>> {
        Ok(fs::read_dir(&dir)?
            .collect::<std::io::Result<Vec<_>>>()?
            .into_iter()
            .map(|e| e.path())
            .filter(|p| p.extension().is_some_and(|e| e == "sst"))
            .collect())
    };
    let live = files()?.pop().unwrap();
    let moved = f.root.join("unavailable");
    fs::rename(&live, &moved)?;
    assert_eq!(
        db.sync_prepare_resources(1).err().unwrap().code,
        ErrorCode::Io
    );
    assert!(files()?.is_empty());
    fs::rename(moved, live)?;
    let handle = f.snapshot(&mut db, 1)?;
    db.notify_checkpoint_complete(1)?;
    let mut restored = configured(&f, "restored", config, vec![handle])?;
    let v = value(&mut restored, 1)?;
    for key in 0..3 {
        restored.set_current_key(key)?;
        assert_eq!(v.value()?, Some(key + 10));
    }
    Ok(())
}

#[test]
fn configurable_limits_drive_flush_compaction_and_full_snapshots() -> Result<()> {
    let f = Fixture::new();
    let mut config = RocksDBConfigurableOptions::from_config([
        ("state.backend.rocksdb.writebuffer.size", "40 bytes"),
        ("state.backend.rocksdb.writebuffer.number-to-merge", "2"),
        (
            "state.backend.rocksdb.compaction.level0-file-num-compaction-trigger",
            "2",
        ),
        (
            "state.backend.rocksdb.compaction.level.target-file-size-base",
            "1",
        ),
    ])?;
    let mut db = configured(&f, "live", config, vec![])?;
    let v = value(&mut db, 1)?;
    for key in 0..4 {
        db.set_current_key(key)?;
        v.update(key)?;
        assert_eq!(db.stats()?.flushes, (key as u64 + 1) / 2);
    }
    db.wait_for_compaction()?;
    let stats = db.stats()?;
    assert_eq!((stats.compactions, stats.live_files), (1, 4));
    let full = f.snapshot(&mut db, 1)?;
    assert!(full.as_key_groups().is_some());
    assert!(staged(&db)?.is_empty());
    db.notify_checkpoint_complete(1)?;
    config.bloom_filter_bits_per_key = f64::NAN;
    let error = configured(&f, "invalid", config, vec![]).err().unwrap();
    assert_eq!(error.code, ErrorCode::Config);
    assert!(!f.root.join("invalid").exists());
    Ok(())
}

fn report_ops(operation: &str, elapsed: Duration, mut latency: Vec<Duration>) {
    latency.sort_unstable();
    let n = latency.len();
    let percentile = |p: usize| latency[(n * p).div_ceil(100) - 1].as_nanos();
    println!(
        "RocksDB {operation} n={n} ops/s={:.0} p50_ns={} p99_ns={}",
        n as f64 / elapsed.as_secs_f64(),
        percentile(50),
        percentile(99)
    );
}

async fn measure_checkpoint(f: &Fixture, db: &mut Backend, id: u64, label: &str) -> Result<Handle> {
    let start = Instant::now();
    let cut = db.sync_prepare_resources(id)?;
    let prepare = start.elapsed();
    // Exclude the test's directory scan and link-count probes from timing.
    #[cfg(unix)]
    {
        let files = staged(db)?;
        let links = files.iter().try_fold(0, |n, p| -> Result<usize> {
            Ok(n + usize::from(linked(p)?))
        })?;
        println!("RocksDB {label} staged={} hard_links={links}", files.len());
    }
    let start = Instant::now();
    let barrier = CheckpointBarrier {
        id,
        timestamp: 0,
        options: BarrierOptions::Aligned,
    };
    let SnapshotResult::Snapshot {
        job_manager_owned_snapshot: handle,
        ..
    } = db.async_snapshot(cut, barrier, f.factory(id, 0)).await?
    else {
        panic!("missing checkpoint")
    };
    db.notify_checkpoint_complete(id)?;
    let elapsed = prepare + start.elapsed();
    println!(
        "RocksDB {label} persisted_bytes={} referenced_bytes={} time_us={}",
        handle.checkpointed_size(),
        handle.state_size(),
        elapsed.as_micros()
    );
    Ok(handle)
}

// Keep the normal debug suite short. Release uses the ADR's 2,000-key load.
// Timing is observational. Only state, file reuse and byte accounting gate CI.
#[test]
fn storage_microbenchmark() -> Result<()> {
    runtime::Builder::new_current_thread()
        .build()?
        .block_on(async {
            let f = Fixture::new();
            let config = RocksDBConfigurableOptions {
                incremental_checkpoints: true,
                ..Default::default()
            };
            let mut db = configured(&f, "live", config, vec![])?;
            let v = value(&mut db, 1)?;
            let n: i32 = if cfg!(debug_assertions) { 128 } else { 2000 };
            for write in [true, false] {
                let mut latency = Vec::with_capacity(n as usize);
                let phase = Instant::now();
                for key in 0..n {
                    let start = Instant::now();
                    db.set_current_key(key)?;
                    if write {
                        v.update(key + 1)?;
                    } else {
                        assert_eq!(v.value()?, Some(key + 1));
                    }
                    latency.push(start.elapsed());
                }
                report_ops(if write { "put" } else { "get" }, phase.elapsed(), latency);
            }
            let base = measure_checkpoint(&f, &mut db, 1, "baseline").await?;
            for key in 0..n / 100 {
                db.set_current_key(key)?;
                v.update(key + n)?;
            }
            let delta = measure_checkpoint(&f, &mut db, 2, "incremental").await?;
            let original = &base.as_incremental_remote().unwrap().shared_state;
            let current = &delta.as_incremental_remote().unwrap().shared_state;
            let reused = current
                .iter()
                .filter(|p| original.iter().any(|q| path(&p.handle) == path(&q.handle)))
                .count();
            assert_eq!(reused, original.len());
            assert_eq!(current.len(), reused + 1);
            let bytes: u64 = original.iter().map(|p| p.handle.state_size()).sum();
            assert_eq!(delta.state_size() - delta.checkpointed_size(), bytes);
            println!(
                "RocksDB reused={reused}/{} reused_bytes={bytes}",
                current.len()
            );
            // Restore outside the timer to compare identical logical contents.
            let mut full = configured(
                &f,
                "full",
                RocksDBConfigurableOptions::default(),
                vec![delta.clone()],
            )?;
            full.set_current_key(0)?;
            assert_eq!(value(&mut full, 1)?.value()?, Some(n));
            let image = measure_checkpoint(&f, &mut full, 3, "full").await?;
            assert!(image.as_key_groups().is_some());
            assert!(delta.checkpointed_size() < image.checkpointed_size());
            Ok(())
        })
}

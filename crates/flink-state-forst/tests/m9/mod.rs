use super::*;
use flink_state_forst::ForStConfigurableOptions;
use std::time::{Duration, Instant};

fn configured(
    f: &Fixture,
    dir: &str,
    config: ForStConfigurableOptions,
    handles: Vec<Handle>,
) -> Result<Backend> {
    let mut db = f
        .factory(dir)
        .with_configurable_options(config)
        .create_async_keyed_state_backend(f.params(range(0, 7), handles))?;
    db.setup(Arc::new(Dispatch(db.create_state_executor()?)))?;
    Ok(db)
}

fn context(key: i32) -> Result<Arc<RecordContext<i32>>> {
    let group = KeyGroupRangeAssignment::assign_to_key_group(&key, 8)?;
    Ok(Arc::new(RecordContext::new(
        Arc::new(()),
        key,
        group,
        EpochId(0),
        0,
    )))
}

#[test]
fn configured_async_batches_keep_order_and_reuse_only_confirmed_files() -> Result<()> {
    use flink_state::StateRequestType::{ValueGet, ValueUpdate};
    run(async {
        for inline in [true, false] {
            let f = Fixture::new();
            let config = ForStConfigurableOptions::from_config([
                ("state.backend.forst.executor.read-io-parallelism", "2"),
                ("state.backend.forst.executor.write-io-parallelism", "1"),
                (
                    "state.backend.forst.executor.inline-coordinator",
                    if inline { "true" } else { "false" },
                ),
                ("state.backend.forst.cache.size-based-limit", "1g"),
                ("state.backend.forst.cache.reserve-size", "64mb"),
                ("state.backend.forst.write-batch-size", "32 bytes"),
                ("execution.checkpointing.incremental", "true"),
            ])?;
            let mut db = configured(&f, "live", config, vec![])?;
            let executor = db.create_state_executor()?;
            let mut batch = executor.create_state_request_container();
            let key = context(42)?;
            key.set_namespace("v", Bytes::copy_from_slice(&1_i32.to_be_bytes()));
            db.switch_context(Some(key.clone()));
            let mut offer = |op, value: Option<i32>| {
                let (request, response) = StateRequest::new(
                    key.clone(),
                    Some("v".into()),
                    op,
                    value.map(|n| Bytes::copy_from_slice(&n.to_be_bytes())),
                );
                batch.offer(request).unwrap();
                response
            };
            let first = offer(ValueUpdate, Some(10));
            let read = offer(ValueGet, None);
            let last = offer(ValueUpdate, Some(20));
            executor.execute_batch_requests(batch).await?;
            first.await?;
            assert_eq!(&read.await?.unwrap()[..], &10_i32.to_be_bytes());
            last.await?;
            // Two writes in one batch exceed 32 bytes, not 32 requests.
            assert_eq!(db.stats()?.flushes, 1);
            let v = value(&mut db, 1)?;
            assert_eq!(v.async_value().await?, Some(20));
            let base = f.snapshot(&mut db, 1).await?;
            db.notify_checkpoint_complete(1)?;
            v.async_update(30).await?;
            let changed = f.snapshot(&mut db, 2).await?;
            db.notify_checkpoint_complete(2)?;
            assert_eq!(f.uploads(), 2);
            let old = &remote(&base).shared_state[0];
            assert_eq!(
                path(&old.handle),
                path(&remote(&changed).shared_state[0].handle)
            );
            assert_eq!(
                changed.state_size() - changed.checkpointed_size(),
                old.handle.state_size()
            );
            db.subsume_checkpoint(1)?;
            assert!(path(&old.handle).exists());
            let mut restored = configured(&f, "restored", config, vec![changed])?;
            restored.switch_context(Some(key));
            assert_eq!(value(&mut restored, 1)?.async_value().await?, Some(30));
        }
        Ok(())
    })
}

#[test]
fn byte_budget_splits_compaction_output_and_full_checkpoint_restores() -> Result<()> {
    run(async {
        let f = Fixture::new();
        let config = ForStConfigurableOptions {
            write_buffer_size: 1,
            write_batch_size: 0,
            target_file_size_base: 1,
            max_background_threads: 2,
            ..Default::default()
        };
        let mut db = configured(&f, "live", config, vec![])?;
        let v = value(&mut db, 1)?;
        for key in 0..4 {
            db.switch_context(Some(context(key)?));
            v.async_update(10 + key).await?;
        }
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
        assert_eq!((stats.live_files, stats.l0_files), (4, 0));
        let handle = f.snapshot(&mut db, 1).await?;
        db.notify_checkpoint_complete(1)?;
        assert!(handle.as_key_groups().is_some());
        db.dispose()?;
        for mut restored in [
            configured(&f, "live", config, vec![])?,
            configured(&f, "full", config, vec![handle])?,
        ] {
            let v = value(&mut restored, 1)?;
            for key in 0..4 {
                restored.switch_context(Some(context(key)?));
                assert_eq!(v.async_value().await?, Some(10 + key));
            }
        }
        Ok(())
    })
}

#[test]
fn invalid_programmatic_options_fail_before_opening_local_state() {
    let f = Fixture::new();
    for config in [
        ForStConfigurableOptions {
            executor_write_io_parallelism: 0,
            ..Default::default()
        },
        ForStConfigurableOptions {
            cache_size_based_limit: 1,
            cache_reserve_size: 2,
            ..Default::default()
        },
        ForStConfigurableOptions {
            min_write_buffer_number_to_merge: 3,
            ..Default::default()
        },
    ] {
        let error = configured(&f, "invalid", config, vec![]).err().unwrap();
        assert_eq!(error.code, ErrorCode::Config);
        assert!(!f.root.join("invalid").exists());
    }
}

fn report_ops(operation: &str, elapsed: Duration, mut latency: Vec<Duration>) {
    latency.sort_unstable();
    let n = latency.len();
    let percentile = |p: usize| latency[(n * p).div_ceil(100) - 1].as_nanos();
    println!(
        "ForSt {operation} n={n} ops/s={:.0} p50_ns={} p99_ns={}",
        n as f64 / elapsed.as_secs_f64(),
        percentile(50),
        percentile(99)
    );
}

async fn measure_checkpoint(f: &Fixture, db: &mut Backend, id: u64, label: &str) -> Result<Handle> {
    let start = Instant::now();
    let handle = f.snapshot(db, id).await?;
    db.notify_checkpoint_complete(id)?;
    let elapsed = start.elapsed();
    println!(
        "ForSt {label} persisted_bytes={} referenced_bytes={} time_us={}",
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
    run(async {
        let f = Fixture::new();
        let config = ForStConfigurableOptions {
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
                db.switch_context(Some(context(key)?));
                if write {
                    v.async_update(key + 1).await?;
                } else {
                    assert_eq!(v.async_value().await?, Some(key + 1));
                }
                latency.push(start.elapsed());
            }
            report_ops(if write { "put" } else { "get" }, phase.elapsed(), latency);
        }
        let base = measure_checkpoint(&f, &mut db, 1, "baseline").await?;
        for key in 0..n / 100 {
            db.switch_context(Some(context(key)?));
            v.async_update(key + n).await?;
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
            "ForSt reused={reused}/{} reused_bytes={bytes}",
            current.len()
        );
        // Restore outside the timer to compare identical logical contents.
        let mut full = configured(
            &f,
            "full",
            ForStConfigurableOptions::default(),
            vec![delta.clone()],
        )?;
        full.switch_context(Some(context(0)?));
        assert_eq!(value(&mut full, 1)?.async_value().await?, Some(n));
        let image = measure_checkpoint(&f, &mut full, 3, "full").await?;
        assert!(image.as_key_groups().is_some());
        assert!(delta.checkpointed_size() < image.checkpointed_size());
        Ok(())
    })
}

use crate::{
    PythonConfigOptions as Options, PythonEnvManager, PythonFunctionKind as Kind,
    PythonFunctionRunner as Runner, PythonUdfDescriptor, PythonWorkerPool as Pool,
    PythonWorkerPoolConfig as Config,
};
use flink_table_common::{FieldValue as F, LogicalType as T, RowData, RowKind};
use rh_common_error::{ErrorCode, Result};
use std::{fs, time::Duration};
use tokio::time::{sleep, timeout};

const JOB: &str = r#"
import os
import time

marker = os.environ['POOL_MARKER']

class Pid:
    def eval(self, n):
        return os.getpid()

    def close(self):
        with open(marker, 'a') as file:
            file.write(str(os.getpid()) + '\n')

class BrokenClose(Pid):
    def close(self):
        raise RuntimeError('close failed')

def expand(n):
    yield os.getpid(), n
    yield os.getpid(), -n

def crash_once(n):
    if n == 3:
        try:
            with open(marker, 'x') as file:
                file.write(str(os.getpid()))
        except FileExistsError:
            pass
        else:
            os._exit(137)
    return n * 10

def crash_table(n):
    yield crash_once(n)
    yield n

def crash(n):
    os._exit(137)

def fail(n):
    raise ValueError('invalid input')

def stall(n):
    with open(marker, 'w') as file:
        file.write(str(os.getpid()))
    time.sleep(60)
    return n

class Sum:
    def create_accumulator(self):
        return 0

    def accumulate(self, acc, n):
        return acc + n

    def retract(self, acc, n):
        return acc - n

    def get_value(self, acc):
        return acc
"#;

fn job() -> Result<(PythonEnvManager, Options)> {
    let fixture = PythonEnvManager::open(&Options::default())?;
    let root = &fixture.spec().working_dir;
    let file = root.join("pool_job.py");
    fs::write(&file, JOB)?;
    let options = Options {
        files: vec![file.display().to_string()],
        env: [(
            "POOL_MARKER".into(),
            root.join("marker").display().to_string(),
        )]
        .into(),
        bundle_size: 2,
        ..Options::default()
    };
    Ok((fixture, options))
}

fn config() -> Config {
    Config {
        max_workers: 1,
        restart_backoff_ms: 1,
        ..Config::default()
    }
}

fn udf(name: &str, kind: Kind) -> PythonUdfDescriptor {
    // Deliberately use the same transform ID for different functions.
    PythonUdfDescriptor::new("test", "pool_job", name, kind, vec![T::Int], T::Int)
}

fn expand() -> Result<PythonUdfDescriptor> {
    udf("expand", Kind::TableFunction).with_table_output(vec![T::Int, T::Int], false)
}

fn int(n: i32) -> RowData {
    RowData::insert(vec![F::Int(n)])
}

fn pair(pid: u32, n: i32) -> RowData {
    RowData::insert(vec![F::Int(pid as i32), F::Int(n)])
}

fn pid(rows: &[RowData]) -> u32 {
    let F::Int(pid) = rows[0].fields[0] else {
        panic!("expected PID")
    };
    assert!(pid > 0);
    pid as u32
}

fn assert_reaped(pid: u32) {
    #[cfg(target_os = "linux")]
    assert!(
        !std::path::Path::new(&format!("/proc/{pid}")).exists(),
        "worker {pid} was not reaped"
    );
}

#[cfg(unix)]
fn kill(pid: u32) -> Result<()> {
    let status = std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()?;
    assert!(status.success());
    Ok(())
}

async fn wait_until(mut ready: impl FnMut() -> bool) {
    timeout(Duration::from_secs(5), async {
        while !ready() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("worker pool condition timed out");
}

#[test]
fn pool_limits_are_validated_before_allocation() -> Result<()> {
    Config::default().validate()?;
    Config {
        min_workers: 0,
        max_restarts_per_worker: 0,
        idle_timeout_ms: 0,
        ..config()
    }
    .validate()?;
    for invalid in [
        Config {
            max_workers: 0,
            ..config()
        },
        Config {
            max_workers: usize::MAX,
            ..config()
        },
        Config {
            min_workers: 2,
            ..config()
        },
        Config {
            acquire_timeout_ms: 0,
            ..config()
        },
        Config {
            health_check_interval_ms: 0,
            ..config()
        },
        Config {
            restart_backoff_ms: 0,
            ..config()
        },
    ] {
        assert_eq!(invalid.validate().unwrap_err().code, ErrorCode::Config);
    }
    Ok(())
}

#[tokio::test]
async fn scalar_and_table_bundles_reuse_one_pid_and_close_each_registration() -> Result<()> {
    let (fixture, options) = job()?;
    let pool = Pool::new(options, config()).await?;
    assert_eq!(pool.metrics().idle_workers, 1);
    let scalar = udf("Pid", Kind::ScalarFunction);
    let table = expand()?;
    let worker = pool.acquire().await?.pid();
    for n in 1..=3 {
        let result = Runner::execute_udf_pooled(&pool, &scalar, &[int(n), int(2), int(3)]).await?;
        assert_eq!(result, vec![int(worker as i32); 3]);
        for _ in 0..2 {
            let rows = Runner::execute_udtf_pooled(&pool, &table, &[int(n)]).await?;
            assert_eq!(rows, [pair(worker, n), pair(worker, -n)]);
        }
    }
    let metrics = pool.metrics();
    assert_eq!(metrics.active_workers, 0);
    assert_eq!(metrics.idle_workers, 1);
    assert_eq!(metrics.total_spawned, 1);
    assert_eq!(metrics.total_requests, 10);
    assert_eq!(metrics.total_reused, 9);
    assert_eq!(metrics.total_crashes, 0);
    pool.shutdown().await?;
    assert_reaped(worker);
    assert_eq!(
        fs::read_to_string(fixture.spec().working_dir.join("marker"))?,
        format!("{worker}\n").repeat(3)
    );
    Ok(())
}

#[tokio::test]
async fn aggregate_reuses_interpreter_with_independent_accumulators() -> Result<()> {
    let (_fixture, options) = job()?;
    let pool = Pool::new(
        options,
        Config {
            min_workers: 0,
            ..config()
        },
    )
    .await?;
    assert_eq!(pool.metrics().total_spawned, 0);
    let sum = udf("Sum", Kind::AggregateFunction);
    let input = [
        int(8),
        int(6),
        RowData::with_kind(RowKind::Delete, vec![F::Int(3)]),
    ];
    for (rows, expected) in [(&input[..], 11), (&input[..1], 8), (&[][..], 0)] {
        assert_eq!(
            Runner::execute_udaf_pooled(&pool, &sum, rows).await?,
            F::Int(expected)
        );
    }
    assert_eq!(pool.metrics().total_spawned, 1);
    assert_eq!(pool.metrics().total_reused, 2);
    pool.shutdown().await
}

#[cfg(unix)]
#[tokio::test]
async fn sigkill_between_calls_is_healed_before_or_during_next_exchange() -> Result<()> {
    let (_fixture, options) = job()?;
    let pool = Pool::new(options, config()).await?;
    let old = pid(
        &Runner::execute_udf_pooled(&pool, &udf("Pid", Kind::ScalarFunction), &[int(0)]).await?,
    );
    kill(old)?;
    // No wait for SIGCHLD. Both try_wait and a pipe failure must recover.
    let rows = Runner::execute_udtf_pooled(&pool, &expand()?, &[int(7), int(9)]).await?;
    let new = pid(&rows);
    assert_ne!(old, new);
    assert_eq!(
        rows,
        [pair(new, 7), pair(new, -7), pair(new, 9), pair(new, -9)]
    );
    assert_reaped(old);
    assert_eq!(pool.metrics().total_spawned, 2);
    assert_eq!(pool.metrics().total_crashes, 1);
    assert_eq!(pool.metrics().total_restarts, 1);
    pool.shutdown().await?;
    assert_reaped(new);
    Ok(())
}

#[tokio::test]
async fn mid_call_exit_replays_all_bundles_without_losing_or_duplicating_outputs() -> Result<()> {
    for (name, kind) in [
        ("crash_once", Kind::ScalarFunction),
        ("crash_table", Kind::TableFunction),
    ] {
        let (fixture, options) = job()?;
        let pool = Pool::new(options, config()).await?;
        let input: Vec<_> = (1..=5).map(int).collect();
        let lease = pool.acquire().await?;
        let old = lease.pid();
        // The first two records have already been flushed when row 3 exits.
        let rows = lease.execute(&udf(name, kind), &input).await?;
        let mut expected = Vec::new();
        for n in 1..=5 {
            expected.push(int(10 * n));
            if kind == Kind::TableFunction {
                expected.push(int(n));
            }
        }
        assert_eq!(rows, expected);
        assert_eq!(
            fs::read_to_string(fixture.spec().working_dir.join("marker"))?,
            old.to_string()
        );
        assert_reaped(old);
        let metrics = pool.metrics();
        assert_eq!(metrics.total_requests, 1);
        assert_eq!(metrics.total_crashes, 1);
        assert_eq!(metrics.total_restarts, 1);
        assert_eq!(metrics.total_spawned, 2);
        let new = pool.acquire().await?.pid();
        assert_ne!(new, old);
        pool.shutdown().await?;
        assert_reaped(new);
    }
    Ok(())
}

#[tokio::test]
async fn repeated_exit_stops_at_budget_and_releases_capacity() -> Result<()> {
    let (_fixture, options) = job()?;
    let pool = Pool::new(
        options,
        Config {
            max_restarts_per_worker: 2,
            health_check_interval_ms: 10,
            ..config()
        },
    )
    .await?;
    let crash = udf("crash", Kind::ScalarFunction);
    let input = [int(1)];
    let error = timeout(
        Duration::from_secs(5),
        Runner::execute_udf_pooled(&pool, &crash, &input),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::Rpc);
    assert!(
        error.message.contains("restart limit reached (2)"),
        "{error}"
    );
    let metrics = pool.metrics();
    assert_eq!(metrics.total_spawned, 3);
    assert_eq!(metrics.total_crashes, 3);
    assert_eq!(metrics.total_restarts, 2);
    assert_eq!((metrics.active_workers, metrics.idle_workers), (0, 0));
    sleep(Duration::from_millis(40)).await;
    assert_eq!(pool.metrics(), metrics, "monitor bypassed restart limit");
    let rows = Runner::execute_udtf_pooled(&pool, &expand()?, &input).await?;
    assert_eq!(rows, [pair(pid(&rows), 1), pair(pid(&rows), -1)]);
    pool.shutdown().await
}

#[tokio::test]
async fn user_errors_and_non_deterministic_calls_are_not_replayed() -> Result<()> {
    let (_fixture, options) = job()?;
    let pool = Pool::new(options, config()).await?;
    let fail = udf("fail", Kind::ScalarFunction);
    let error = Runner::execute_udf_pooled(&pool, &fail, &[int(1)])
        .await
        .unwrap_err();
    assert!(
        error.message.contains("ValueError: invalid input"),
        "{error}"
    );
    assert_eq!(pool.metrics().total_crashes, 0);
    assert_eq!(pool.metrics().total_spawned, 1);
    let mut crash = udf("crash_once", Kind::ScalarFunction);
    crash.deterministic = false;
    assert!(Runner::execute_udf_pooled(&pool, &crash, &[int(3)])
        .await
        .is_err());
    // Restore capacity, but do not invoke the function a second time.
    assert_eq!(pool.metrics().total_spawned, 3);
    assert_eq!(pool.metrics().total_crashes, 1);
    assert_eq!(pool.metrics().total_restarts, 1);
    assert_eq!(pool.metrics().idle_workers, 1);
    pool.shutdown().await
}

#[tokio::test]
async fn concurrent_bundles_use_two_distinct_processes_without_cross_talk() -> Result<()> {
    let (_fixture, options) = job()?;
    let pool = Pool::new(
        options,
        Config {
            max_workers: 2,
            ..config()
        },
    )
    .await?;
    let (left, right) = tokio::try_join!(pool.acquire(), pool.acquire())?;
    let pids = [left.pid(), right.pid()];
    assert_ne!(pids[0], pids[1]);
    assert_eq!(pool.metrics().active_workers, 2);
    let mut queued = Vec::new();
    for n in 3..=12 {
        let pool = pool.clone();
        queued.push(tokio::spawn(async move {
            let input = [int(n), int(n + 100), int(n + 200)];
            let rows = Runner::execute_udtf_pooled(&pool, &expand()?, &input).await?;
            let worker = pid(&rows);
            assert!(pids.contains(&worker));
            let expected: Vec<_> = [n, n + 100, n + 200]
                .into_iter()
                .flat_map(|v| [pair(worker, v), pair(worker, -v)])
                .collect();
            assert_eq!(rows, expected);
            Ok::<_, rh_common_error::RhError>(())
        }));
    }
    tokio::task::yield_now().await;
    assert!(queued.iter().all(|task| !task.is_finished()));
    let table = expand()?;
    let a = [int(1)];
    let b = [int(2)];
    let (one, two) = tokio::try_join!(left.execute(&table, &a), right.execute(&table, &b))?;
    assert_eq!(one, [pair(pids[0], 1), pair(pids[0], -1)]);
    assert_eq!(two, [pair(pids[1], 2), pair(pids[1], -2)]);
    for task in queued {
        task.await.unwrap()?;
    }
    let metrics = pool.metrics();
    assert_eq!((metrics.active_workers, metrics.idle_workers), (0, 2));
    assert_eq!(metrics.total_requests, 12);
    assert_eq!(metrics.total_spawned, 2);
    assert_eq!(metrics.total_reused, 10);
    pool.shutdown().await?;
    assert_eq!(pool.metrics().idle_workers, 0);
    for worker in pids {
        assert_reaped(worker);
    }
    Ok(())
}

#[tokio::test]
async fn full_pool_times_out_and_shutdown_revokes_leases_and_wakes_waiters() -> Result<()> {
    let pool = Pool::new(
        Options::default(),
        Config {
            acquire_timeout_ms: 50,
            ..config()
        },
    )
    .await?;
    let held = pool.acquire().await?;
    let worker = held.pid();
    let error = pool.acquire().await.unwrap_err();
    assert_eq!(error.code, ErrorCode::Backpressure);
    assert!(error.message.contains("timed out after 50 ms"));
    let (waiter, shutdown) = tokio::join!(pool.acquire(), async {
        tokio::task::yield_now().await;
        pool.shutdown().await
    });
    shutdown?;
    assert_eq!(waiter.unwrap_err().code, ErrorCode::State);
    assert_reaped(worker);
    assert_eq!(pool.metrics().active_workers, 0);
    assert_eq!(
        held.execute(&expand()?, &[int(1)]).await.unwrap_err().code,
        ErrorCode::State
    );
    assert_eq!(pool.acquire().await.unwrap_err().code, ErrorCode::State);
    pool.shutdown().await
}

#[cfg(unix)]
#[tokio::test]
async fn monitor_restarts_dead_idle_worker_and_evicts_only_above_minimum() -> Result<()> {
    let (_fixture, options) = job()?;
    let pool = Pool::new(
        options,
        Config {
            max_workers: 2,
            health_check_interval_ms: 10,
            idle_timeout_ms: 50,
            ..config()
        },
    )
    .await?;
    let first = pool.acquire().await?;
    let extra = pool.acquire().await?.pid();
    let old = first.pid();
    wait_until(|| pool.metrics().active_workers == 1 && pool.metrics().idle_workers == 0).await;
    assert_reaped(extra);
    drop(first);
    kill(old)?;
    wait_until(|| pool.metrics().total_restarts == 1 && pool.metrics().idle_workers == 1).await;
    assert_reaped(old);
    let new = pool.acquire().await?.pid();
    assert_ne!(old, new);
    assert_eq!(pool.metrics().total_crashes, 1);
    pool.shutdown().await?;
    assert_reaped(new);
    Ok(())
}

#[tokio::test]
async fn cancellation_discards_partial_exchange_and_drop_reaps_the_replacement() -> Result<()> {
    let (fixture, options) = job()?;
    let pool = Pool::new(
        options,
        Config {
            health_check_interval_ms: 10,
            ..config()
        },
    )
    .await?;
    let old = pool.acquire().await?.pid();
    let running = pool.clone();
    let task = tokio::spawn(async move {
        Runner::execute_udf_pooled(&running, &udf("stall", Kind::ScalarFunction), &[int(42)]).await
    });
    let marker = fixture.spec().working_dir.join("marker");
    wait_until(|| fs::read_to_string(&marker).is_ok_and(|s| s == old.to_string())).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_reaped(old);
    wait_until(|| pool.metrics().idle_workers == 1).await;
    assert_eq!(pool.metrics().total_spawned, 2);
    assert_eq!(pool.metrics().active_workers, 0);
    let rows = Runner::execute_udtf_pooled(&pool, &expand()?, &[int(5)]).await?;
    let new = pid(&rows);
    assert_ne!(new, old);
    assert_eq!(rows, [pair(new, 5), pair(new, -5)]);
    drop(pool);
    assert_reaped(new);
    Ok(())
}

#[tokio::test]
async fn shutdown_interrupts_backoff_without_starting_a_new_child() -> Result<()> {
    let (_fixture, options) = job()?;
    let pool = Pool::new(
        options,
        Config {
            restart_backoff_ms: 30_000,
            ..config()
        },
    )
    .await?;
    let old = pool.acquire().await?.pid();
    let running = pool.clone();
    let task = tokio::spawn(async move {
        Runner::execute_udf_pooled(&running, &udf("crash", Kind::ScalarFunction), &[int(1)]).await
    });
    wait_until(|| pool.metrics().total_crashes == 1).await;
    timeout(Duration::from_secs(2), pool.shutdown())
        .await
        .unwrap()?;
    assert_eq!(task.await.unwrap().unwrap_err().code, ErrorCode::State);
    assert_eq!(pool.metrics().total_spawned, 1);
    assert_eq!(pool.metrics().total_restarts, 0);
    assert_reaped(old);
    Ok(())
}

#[tokio::test]
async fn shutdown_reaps_every_worker_even_when_a_close_hook_fails() -> Result<()> {
    let (fixture, options) = job()?;
    let pool = Pool::new(
        options,
        Config {
            max_workers: 2,
            ..config()
        },
    )
    .await?;
    let first = pool.acquire().await?;
    let second = pool.acquire().await?;
    let (bad, good) = (first.pid(), second.pid());
    first
        .execute(&udf("BrokenClose", Kind::ScalarFunction), &[int(1)])
        .await?;
    second
        .execute(&udf("Pid", Kind::ScalarFunction), &[int(2)])
        .await?;
    let error = pool.shutdown().await.unwrap_err();
    assert!(error.message.contains("close failed"), "{error}");
    assert_eq!(
        fs::read_to_string(fixture.spec().working_dir.join("marker"))?,
        format!("{good}\n")
    );
    assert_reaped(bad);
    assert_reaped(good);
    pool.shutdown().await
}

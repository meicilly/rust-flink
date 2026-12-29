//! Exercise the shipped cluster binaries and hand off only on-disk savepoints
//! between processes running different numbers of keyed backend instances.
use flink_core::{
    state::{v1, v2},
    IntSerializer, JobID, KeyGroupRange, KeyGroupRangeAssignment as Groups, ListState, MapState,
    OperatorID, SubtaskIndex, ValueState,
};
use flink_it::cluster_harness::{
    allocate_free_ports, resolve_cluster_binary, ProcessClusterHarness,
};
use flink_rpc::{RpcService, TcpRpcService};
use flink_runtime_control::{ClusterLeaders, DistributedClusterClient, DistributedJobSpec};
use flink_state::{
    load_savepoint, rescale_operator_state, AsyncKeyedStateBackend, AsyncStateBackend,
    BarrierOptions, CheckpointBarrier, CheckpointListener, CheckpointStorageAccess, CheckpointType,
    CompletedCheckpointPayload, FsCheckpointStorageAccess, FsCompletedCheckpointStore,
    KeyedBackendParameters, KeyedStateBackend, MemoryManager, OperatorSubtaskState, SnapshotResult,
    StateBackend, StreamStateHandle,
};
use flink_state_forst::{
    ForStStateBackend, ForStStorage, LocalForStFactory, LocalForStKeyedStateBackend,
};
use flink_state_rocksdb::{
    LocalRocksDBKeyedStateBackend, RocksDBOptions, RocksDBStateBackend, RocksDBTuning,
};
use flink_streaming_runtime::AsyncExecutionController;
use rh_common_error::{ErrorCode, Result};
use rh_common_fs::{FsPath, LocalFileSystem};
use serde_json::{json, Value};
use std::{
    collections::HashMap, env, fs, io, num::NonZeroUsize, path::Path, process::Command, sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout},
};

const HOST: &str = "127.0.0.1";

async fn http(port: u16, method: &str, path: &str, body: &str, expected: u16) -> io::Result<Value> {
    let mut socket = TcpStream::connect((HOST, port)).await?;
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {HOST}:{port}\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(request.as_bytes()).await?;
    let mut reply = String::new();
    socket.read_to_string(&mut reply).await?;
    let (headers, content) = reply.split_once("\r\n\r\n").expect("HTTP headers");
    let mut status = headers.lines().next().unwrap().split_whitespace();
    assert_eq!(status.next(), Some("HTTP/1.1"));
    let code = status.next().unwrap().parse::<u16>().unwrap();
    assert_eq!(code, expected, "{method} {path}: {reply}");
    assert!(headers.contains("Content-Type: application/json"));
    let length = format!("Content-Length: {}", content.len());
    assert!(headers.lines().any(|line| line == length));
    Ok(serde_json::from_str(content)?)
}

fn overview(running: u32, finished: u32) -> Value {
    json!({
        "taskmanagers": 1, "slots-total": 3, "slots-available": 3 - 2 * running,
        "jobs-running": running, "jobs-finished": finished, "jobs-cancelled": 0,
        "jobs-failed": 0, "flink-version": env!("CARGO_PKG_VERSION"),
    })
}

async fn exercise_rest(cluster: &mut ProcessClusterHarness, jm: u16, rest: u16) -> Result<()> {
    loop {
        for role in ["jm", "tm"] {
            let process = cluster.process_mut(role)?;
            assert_eq!(
                process.try_wait()?,
                None,
                "{role}: {}",
                process.combined_logs()?
            );
        }
        match http(rest, "GET", "/overview", "", 200).await {
            Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => {}
            Ok(status) if status["taskmanagers"] == 0 => {}
            result => {
                assert_eq!(result?, overview(0, 0));
                break;
            }
        }
        sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        http(rest, "GET", "/jobs", "", 200).await?,
        json!({"jobs": []})
    );

    // The REST API has no submit route. Use the public TCP client only for deployment.
    let rpc = TcpRpcService::bind(HOST, 0).await?;
    let leaders = ClusterLeaders::discover(&rpc, ([127, 0, 0, 1], jm).into()).await?;
    let client = DistributedClusterClient::connect(&rpc, &leaders).await?;
    let id = JobID::new();
    let spec = DistributedJobSpec {
        job_id: id,
        name: "REST counter".into(),
        parallelism: 2,
        target_count: 100_000,
        step_delay_ms: 10,
    };
    assert_eq!(client.submit_job(spec).await?, id);
    rpc.close().await?;

    let jobs = |status: &str, latest: Value| {
        json!({"jobs": [{
            "id": id, "name": "REST counter", "status": status,
            "latest-checkpoint": null, "latest-savepoint": latest,
        }]})
    };
    let target = cluster.temp_dir().join("exports");
    let body = json!({"target-directory": target}).to_string();
    for (job, code, message) in [
        ("bad-id".to_owned(), 400, "Invalid job ID"),
        (JobID::new().to_string(), 404, "Unknown job"),
    ] {
        let path = format!("/jobs/{job}/savepoints");
        let error = http(rest, "POST", &path, &body, code).await?;
        assert_eq!(error, json!({"errors": [message]}));
    }
    assert!(!target.try_exists()?);
    assert_eq!(
        http(rest, "GET", "/jobs", "", 200).await?,
        jobs("RUNNING", Value::Null)
    );
    assert_eq!(
        http(rest, "GET", "/overview", "", 200).await?,
        overview(1, 0)
    );

    // A pre-WebMonitor JobManager could serve all of the M3 routes above.
    // Check the versioned monitor API on the actual running binary as well.
    let job = format!("/v1/jobs/{id}");
    let details = http(rest, "GET", &job, "", 200).await?;
    assert_eq!(details["jid"], id.to_string());
    assert_eq!(details["state"], "RUNNING");

    let path = format!("/jobs/{id}/savepoints");
    let mut previous_request = None;
    for (checkpoint, stop, status) in [(1, false, "RUNNING"), (2, true, "FINISHED")] {
        let body = json!({"target-directory": target, "cancel-job": stop, "drain": stop});
        let saved = http(rest, "POST", &path, &body.to_string(), 200).await?;
        assert_eq!(saved["status"], "COMPLETED");
        assert_eq!(saved["checkpoint-id"], checkpoint);
        let request = saved["request-id"]
            .as_str()
            .unwrap()
            .parse::<JobID>()
            .unwrap();
        assert_ne!(previous_request.replace(request), Some(request));
        let location = Path::new(saved["location"].as_str().unwrap());
        assert_eq!(location.parent(), Some(target.as_path()));
        assert!(location.join("_metadata").is_file());
        let stats = http(rest, "GET", &format!("{job}/checkpoints"), "", 200).await?;
        assert_eq!(stats["latest"]["savepoint"]["id"], checkpoint);
        assert_eq!(
            stats["latest"]["savepoint"]["external_path"],
            saved["location"]
        );
        let loaded = load_savepoint(&LocalFileSystem, &FsPath::new(location))?;
        assert_eq!((loaded.job_id, loaded.checkpoint_id), (id, checkpoint));
        let subtasks = &loaded.operator_states[&OperatorID::from_bytes(*id.as_bytes())];
        assert_eq!(subtasks.len(), 2);
        for index in 0..2 {
            let state = &subtasks[&SubtaskIndex(index)].managed_operator_state;
            assert_eq!(state.len(), 1);
            let StreamStateHandle::Inline(bytes) = &state[0].delegate else {
                panic!("missing counter state for subtask {index}");
            };
            let (next, sum): (u64, u64) = serde_json::from_slice(bytes).unwrap();
            assert!((1..=100_000).contains(&next));
            assert_eq!(sum, next * (next - 1) / 2);
        }
        let latest = json!({"checkpoint-id": checkpoint, "external-pointer": location});
        assert_eq!(
            http(rest, "GET", "/jobs", "", 200).await?,
            jobs(status, latest)
        );
    }
    assert_eq!(
        http(rest, "GET", "/overview", "", 200).await?,
        overview(0, 1)
    );
    assert_eq!(fs::read_dir(target)?.count(), 2);
    Ok(())
}

#[tokio::test]
async fn jobmanager_rest_with_registered_taskmanager_and_savepoints() -> Result<()> {
    let jm = resolve_cluster_binary("flink-jobmanager")?;
    let tm = resolve_cluster_binary("flink-taskmanager")?;
    let mut cluster = ProcessClusterHarness::new()?;
    let dir = cluster.temp_dir().to_owned();
    let ports = allocate_free_ports(3)?;
    let (rpc, rest, worker_rpc) = (ports[0], ports[1], ports[2]);
    let config = cluster.write_config(
        "flink.toml",
        &format!(
            r#"
cluster.serve = true
jobmanager.rpc.address = "{HOST}"
jobmanager.rpc.port = {rpc}
taskmanager.rpc.address = "{HOST}"
taskmanager.rpc.port = {worker_rpc}
taskmanager.numberOfTaskSlots = 3
rest.address = "{HOST}"
rest.port = {rest}
checkpoint.dir = "checkpoints"
"#
        ),
    )?;
    let jm_pid = cluster.spawn("jm", Command::new(jm).arg(&config))?.id();
    let tm_pid = cluster.spawn("tm", Command::new(tm).arg(&config))?.id();
    assert_ne!(jm_pid, tm_pid);
    let result = timeout(
        Duration::from_secs(8),
        exercise_rest(&mut cluster, rpc, rest),
    )
    .await;
    for role in ["jm", "tm"] {
        let child = cluster.process_mut(role)?;
        assert_eq!(
            child.try_wait()?,
            None,
            "{role}: {}",
            child.combined_logs()?
        );
        if !matches!(result, Ok(Ok(()))) {
            eprintln!("{role}: {}", child.combined_logs()?);
        }
    }
    drop(cluster);
    assert!(!dir.try_exists()?);
    #[cfg(target_os = "linux")]
    for pid in [jm_pid, tm_pid] {
        assert!(!Path::new(&format!("/proc/{pid}")).try_exists()?);
    }
    result.expect("REST scenario timed out")
}

const JOB: JobID = JobID::from_bytes([1; 16]);
const OP: OperatorID = OperatorID::from_bytes([2; 16]);
// Uneven partitions at both parallelisms, with several distinct keys in every group.
const MAX: u16 = 11;
const KEYS: std::ops::Range<i32> = -32..32;

enum Shard {
    Rocks(LocalRocksDBKeyedStateBackend<i32>),
    ForSt(LocalForStKeyedStateBackend<i32>),
}

type Open = fn(&FsPath, KeyedBackendParameters<i32>) -> Result<Shard>;

fn rocksdb(work: &FsPath, params: KeyedBackendParameters<i32>) -> Result<Shard> {
    let backend = RocksDBStateBackend::embedded(RocksDBOptions {
        incremental_checkpoints: true,
        local_db_paths: vec![work.as_path().join("local")],
        ..Default::default()
    });
    Ok(Shard::Rocks(if params.restore_handles.is_empty() {
        backend.create_keyed_state_backend(params)?
    } else {
        // The final handoff reopens post-rescale writes without another snapshot.
        backend
            .with_tuning(RocksDBTuning::default().with_write_sync_wal(true))
            .restore_savepoint_shard(params)?
    }))
}

fn forst(work: &FsPath, params: KeyedBackendParameters<i32>) -> Result<Shard> {
    let backend = ForStStateBackend {
        storage: ForStStorage {
            local_base_path: work.join("local"),
            remote_base_path: work.join("remote"),
            remote_fs: Arc::new(LocalFileSystem),
        },
        memory: Default::default(),
        factory: LocalForStFactory,
    }
    .with_incremental_checkpoints(true);
    Ok(Shard::ForSt(if params.restore_handles.is_empty() {
        backend.create_async_keyed_state_backend(params)?
    } else {
        backend.restore_savepoint_shard(params)?
    }))
}

struct Savepoint {
    dir: FsPath,
    parallelism: u16,
    id: u64,
    round: i32,
}

fn key_groups(parallelism: u16, index: u16) -> Result<KeyGroupRange> {
    Groups::compute_key_group_range_for_operator_index(MAX.into(), parallelism.into(), index.into())
}

fn open_shards(
    open: Open,
    work: &FsPath,
    parallelism: u16,
    source: Option<&Savepoint>,
) -> Result<Vec<Shard>> {
    let mut targets = if let Some(source) = source {
        let saved = load_savepoint(&LocalFileSystem, &source.dir)?;
        assert_eq!((saved.job_id, saved.checkpoint_id), (JOB, source.id));
        let states = &saved.operator_states[&OP];
        assert_eq!(states.len(), usize::from(source.parallelism));
        // Check the stored owner before rescale sorts the handles by group.
        for i in 0..source.parallelism {
            let handles = &states[&SubtaskIndex(i.into())].managed_keyed_state;
            assert_eq!(handles.len(), 1);
            assert_eq!(
                handles[0].key_group_range(),
                key_groups(source.parallelism, i)?
            );
        }
        let targets = rescale_operator_state(states, MAX, parallelism)?;
        assert_eq!(targets.len(), usize::from(parallelism));
        assert!(targets.values().any(|s| s.managed_keyed_state.len() > 1));
        Some(targets)
    } else {
        None
    };
    let mut shards = Vec::new();
    for i in 0..parallelism {
        let range = key_groups(parallelism, i)?;
        let restore_handles = if let Some(targets) = &mut targets {
            let handles = targets
                .remove(&SubtaskIndex(i.into()))
                .unwrap()
                .managed_keyed_state;
            assert!(
                handles
                    .iter()
                    .flat_map(|h| h.key_group_range().iter())
                    .eq(range.iter()),
                "incorrect assignment for subtask {i} at p={parallelism}"
            );
            handles
        } else {
            Vec::new()
        };
        shards.push(open(
            work,
            KeyedBackendParameters {
                operator_id: OP,
                key_group_range: range,
                max_parallelism: MAX.into(),
                key_serializer: Arc::new(IntSerializer),
                memory_manager: Arc::new(MemoryManager::new(1 << 20)),
                restore_handles,
            },
        )?);
    }
    Ok(shards)
}

fn delta(key: i32, round: i32) -> i32 {
    1000 * round + key
}

// Compare all entries, including their multiplicity and the order of list appends.
fn check_key(
    key: i32,
    rounds: i32,
    value: &(impl ValueState<i32> + ?Sized),
    list: &(impl ListState<i32> + ?Sized),
    map: &(impl MapState<i32, i32> + ?Sized),
) -> Result<i32> {
    let history: Vec<_> = (1..=rounds).map(|r| delta(key, r)).collect();
    let total = value.value()?;
    assert_eq!(
        total,
        (rounds > 0).then(|| history.iter().sum()),
        "value for {key}"
    );
    assert_eq!(list.get()?, history, "list for {key}");
    let mut entries = map.entries()?;
    entries.sort_unstable();
    assert_eq!(
        entries,
        (1..=rounds).zip(history).collect::<Vec<_>>(),
        "map for {key}"
    );
    Ok(total.unwrap_or_default())
}

async fn advance(shards: &mut [Shard], round: i32) -> Result<()> {
    let int = || Arc::new(IntSerializer);
    let p = shards.len() as i32;
    let mut seen = [0; MAX as usize];
    for (index, shard) in shards.iter_mut().enumerate() {
        let mut owns = |key: i32| -> Result<bool> {
            let group = Groups::assign_to_key_group(&key, MAX.into())?;
            let owned = group * p / i32::from(MAX) == index as i32;
            if owned {
                seen[group as usize] += 1;
            }
            Ok(owned)
        };
        match shard {
            Shard::Rocks(db) => {
                let value =
                    db.get_value_state(0, int(), &v1::ValueStateDescriptor::new("balance", int()))?;
                let list =
                    db.get_list_state(0, int(), &v1::ListStateDescriptor::new("history", int()))?;
                let map = db.get_map_state(
                    0,
                    int(),
                    &v1::MapStateDescriptor::new("ledger", int(), int()),
                )?;
                for key in KEYS {
                    let select = db.set_current_key(key);
                    if !owns(key)? {
                        assert_eq!(select.unwrap_err().code, ErrorCode::State);
                        continue;
                    }
                    select?;
                    let total = check_key(key, round - 1, &*value, &*list, &*map)?;
                    let change = delta(key, round);
                    value.update(total + change)?;
                    list.add(change)?;
                    map.put(round, change)?;
                    check_key(key, round, &*value, &*list, &*map)?;
                }
            }
            Shard::ForSt(db) => {
                let controller = Arc::new(AsyncExecutionController::new(
                    db.create_state_executor()?,
                    MAX.into(),
                    NonZeroUsize::new(3).unwrap(),
                )?);
                db.setup(controller.clone())?;
                let value =
                    db.get_value_state(0, int(), &v2::ValueStateDescriptor::new("balance", int()))?;
                let list =
                    db.get_list_state(0, int(), &v2::ListStateDescriptor::new("history", int()))?;
                let map = db.get_map_state(
                    0,
                    int(),
                    &v2::MapStateDescriptor::new("ledger", int(), int()),
                )?;
                for key in KEYS {
                    let context = controller.build_context(Arc::new(()), key, 0)?;
                    db.switch_context(Some(context.clone()));
                    if owns(key)? {
                        let total = check_key(key, round - 1, &*value, &*list, &*map)?;
                        let change = delta(key, round);
                        let update = value.async_update(total + change);
                        let append = list.async_add(change);
                        let insert = map.async_put(round, change);
                        controller
                            .trigger_if_needed(false)?
                            .expect("three queued writes")
                            .await?;
                        tokio::try_join!(update, append, insert)?;
                        check_key(key, round, &*value, &*list, &*map)?;
                    } else {
                        assert_eq!(value.value().unwrap_err().code, ErrorCode::State);
                    }
                    controller.dispose_context(&context)?;
                }
                db.switch_context(None);
                assert_eq!(controller.in_flight_record_count(), 0);
            }
        }
    }
    assert_eq!(seen.iter().sum::<usize>(), KEYS.len());
    assert!(seen.iter().all(|&n| n >= 2));
    Ok(())
}

async fn snapshot(
    shards: &mut [Shard],
    access: &FsCheckpointStorageAccess,
    dir: &FsPath,
    id: u64,
    kind: CheckpointType,
) -> Result<CompletedCheckpointPayload> {
    let factory = access.resolve_checkpoint_storage_location(id, dir)?;
    let barrier = CheckpointBarrier {
        id,
        timestamp: id as i64 * 1000,
        options: BarrierOptions::Aligned,
    };
    let mut subtasks = HashMap::new();
    for (i, shard) in shards.iter_mut().enumerate() {
        let pending = match shard {
            Shard::Rocks(db) => db.snapshot_with_type(barrier, kind, factory.clone()),
            Shard::ForSt(db) => db.snapshot_with_type(barrier, kind, factory.clone()),
        };
        let SnapshotResult::Snapshot {
            job_manager_owned_snapshot: handle,
            ..
        } = pending.await?
        else {
            panic!("empty {kind:?} {id} for subtask {i}");
        };
        if kind == CheckpointType::Savepoint {
            let full = handle.as_key_groups().expect("canonical key-group stream");
            let StreamStateHandle::File { path, size } = &full.delegate else {
                panic!("savepoint shard {i} was not persisted");
            };
            assert_eq!(path.as_path().parent(), Some(dir.as_path()));
            assert!(*size > 0);
            assert_eq!(fs::metadata(path.as_path())?.len(), *size);
        } else {
            let incremental = handle
                .as_incremental_remote()
                .expect("incremental checkpoint");
            assert_eq!(incremental.checkpoint_id, id);
            assert!(!incremental.shared_state.is_empty());
        }
        subtasks.insert(
            SubtaskIndex(i as u32),
            OperatorSubtaskState {
                managed_keyed_state: vec![handle],
                ..Default::default()
            },
        );
    }
    Ok(CompletedCheckpointPayload {
        job_id: JOB,
        checkpoint_id: id,
        timestamp: barrier.timestamp,
        completion_timestamp: barrier.timestamp + 1,
        operator_states: [(OP, subtasks)].into(),
    })
}

// Embed the savepoint between two different incremental checkpoints. Retaining
// just one must evict the first checkpoint and leave the middle cut intact.
async fn export(
    open: Open,
    work: &FsPath,
    input: Option<&Savepoint>,
    output: &Savepoint,
) -> Result<()> {
    use CheckpointType::{Checkpoint, Savepoint};
    let mut shards = open_shards(open, work, output.parallelism, input)?;
    let base = work.join("checkpoints");
    let fs = Arc::new(LocalFileSystem);
    let store = FsCompletedCheckpointStore::new(fs.clone(), base.clone(), JOB, 1)?;
    let access = FsCheckpointStorageAccess::new(fs, base.clone(), None, 4096, 0);
    let first = output.id - 1;
    let last = output.id + 1;
    for (id, kind, round) in [
        (first, Checkpoint, output.round - 1),
        (output.id, Savepoint, output.round),
        (last, Checkpoint, output.round + 1),
    ] {
        advance(&mut shards, round).await?;
        let dir = match kind {
            Checkpoint => access.initialize_location_for_checkpoint(id)?,
            Savepoint => output.dir.clone(),
        };
        let payload = snapshot(&mut shards, &access, &dir, id, kind).await?;
        match kind {
            Savepoint => {
                let saved = store.save_savepoint(payload, &dir)?;
                assert_eq!(Path::new(&saved.external_pointer), dir.as_path());
                assert_eq!(store.all_checkpoints().len(), 1);
                assert_eq!(store.latest_checkpoint().unwrap().checkpoint_id, first);
            }
            Checkpoint => {
                let old = store.add_checkpoint_and_subsume_oldest_one(payload)?;
                assert_eq!(old.map(|c| c.checkpoint_id), (id == last).then_some(first));
            }
        }
        for shard in &mut shards {
            match shard {
                Shard::Rocks(db) => db.notify_checkpoint_complete(id)?,
                Shard::ForSt(db) => {
                    db.notify_checkpoint_complete(id)?;
                    if id == last {
                        db.subsume_checkpoint(first)?;
                    }
                }
            }
        }
    }
    assert!(!base.join(format!("chk-{first}")).as_path().try_exists()?);
    assert_eq!(store.latest_checkpoint().unwrap().checkpoint_id, last);
    store.shutdown(false)?;
    assert!(!base.join(format!("chk-{last}")).as_path().try_exists()?);
    assert!(output.dir.join("_metadata").as_path().is_file());
    Ok(())
}

fn savepoints(root: &FsPath) -> (Savepoint, Savepoint) {
    let two = Savepoint {
        dir: root.join("exports/p2"),
        parallelism: 2,
        id: 2,
        round: 2,
    };
    let three = Savepoint {
        dir: root.join("exports/p3"),
        parallelism: 3,
        id: 5,
        round: 4,
    };
    (two, three)
}

async fn round_trip(test: &str, open: Open) -> Result<()> {
    const WORKER: &str = "FLINK_IT_RESCALE_P3";
    if let Some(root) = env::var_os(WORKER) {
        let root = FsPath::new(root);
        let (two, three) = savepoints(&root);
        return export(open, &root.join("expanded"), Some(&two), &three).await;
    }

    // Both handoffs cross a process boundary. Remove the previous local DB,
    // remote files and checkpoint store before the next backend opens.
    let mut cluster = ProcessClusterHarness::new()?;
    let root = FsPath::new(cluster.temp_dir());
    let (two, three) = savepoints(&root);
    let source = root.join("source");
    export(open, &source, None, &two).await?;
    fs::remove_dir_all(source.as_path())?;
    let child = cluster.spawn(
        "p3",
        Command::new(env::current_exe()?)
            .args(["--exact", test, "--nocapture"])
            .env(WORKER, root.as_path()),
    )?;
    let status = child.wait_with_timeout(Duration::from_secs(8))?;
    assert!(
        status.is_some_and(|s| s.success()) && three.dir.join("_metadata").as_path().is_file(),
        "p=3: {status:?}\n{}",
        child.combined_logs()?
    );
    fs::remove_dir_all(root.join("expanded").as_path())?;
    fs::remove_dir_all(two.dir.as_path())?;

    let work = root.join("downscaled");
    let mut restored = open_shards(open, &work, 2, Some(&three))?;
    advance(&mut restored, three.round + 1).await?;
    drop(restored);
    // The post-rescale mutations must also survive a plain local reopen.
    let mut reopened = open_shards(open, &work, 2, None)?;
    advance(&mut reopened, three.round + 2).await
}

#[tokio::test]
async fn rocksdb_savepoint_rescales_2_to_3_to_2() -> Result<()> {
    round_trip("rocksdb_savepoint_rescales_2_to_3_to_2", rocksdb).await
}

#[tokio::test]
async fn forst_savepoint_rescales_2_to_3_to_2() -> Result<()> {
    round_trip("forst_savepoint_rescales_2_to_3_to_2", forst).await
}

//! M12 acceptance tests for offline state, TCP lookups and per-slot GPU handles.
use flink_core::{
    IntSerializer, JobID, KeyGroupRange, ListStateDescriptor, MapStateDescriptor, ResourceID,
    Serializer, SubtaskIndex, ValueStateDescriptor,
};
use flink_datastream::ExecutionEnvironment;
use flink_external_resources::{
    ExternalResourceInfoProvider, ExternalResourceRegistry, GpuInfo, ResourceHandle,
    SlotResourceProvider,
};
use flink_it::cluster_harness::ProcessClusterHarness;
use flink_queryable_state::{
    KvStateClientProxyImpl, KvStateError, KvStateException, KvStateKey, KvStateLocation,
    KvStateRegistry, KvStateServerImpl, QueryableStateClient, QueryableStateError,
    UnknownLocationException,
};
use flink_rpc::{FencedTcpRpcGateway, RpcService, TcpRpcService};
use flink_runtime_control::{
    DistributedClusterClient, DistributedJobMaster, DistributedResourceManager,
    DistributedTaskExecutor, JobMasterId, LeaderSessionID, ResourceManagerId, SlotAssignment,
    StandaloneCompletedCheckpointStore,
};
use flink_state::{
    storage::{deserialize, StateData},
    BarrierOptions, CheckpointBarrier, FsCheckpointStreamFactory, HashMapStateBackend,
    KeyedBackendParameters, KeyedStateBackend, KeyedStateHandle, MemoryManager,
    OperatorSubtaskState, SnapshotResult, StateBackend,
};
use flink_state_processing_api::{
    api::runtime::OperatorState, KeyedStateAction, KeyedStateContext, OperatorIdentifier,
    SavepointReader, SavepointWriter,
};
use flink_state_rocksdb::{RocksDBOptions, RocksDBStateBackend};
use rh_common_error::{ErrorCode, Result as FlinkResult};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{
    collections::BTreeMap,
    fs,
    net::{Ipv4Addr, SocketAddr},
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio::{net::TcpListener, sync::Barrier, time::timeout};

type TestResult = Result<(), Box<dyn std::error::Error>>;
const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_PARALLELISM: i32 = 8;

fn int() -> Serializer<i32> {
    Arc::new(IntSerializer)
}

fn parameters(
    uid: &OperatorIdentifier,
    restore_handles: Vec<Arc<dyn KeyedStateHandle>>,
) -> FlinkResult<KeyedBackendParameters<i32>> {
    Ok(KeyedBackendParameters {
        operator_id: uid.get_operator_id(),
        key_group_range: KeyGroupRange::new(0, MAX_PARALLELISM - 1)?,
        max_parallelism: MAX_PARALLELISM,
        key_serializer: int(),
        memory_manager: Arc::new(MemoryManager::new(4096)),
        restore_handles,
    })
}

fn rocksdb(root: &Path) -> RocksDBStateBackend {
    RocksDBStateBackend::embedded(RocksDBOptions {
        incremental_checkpoints: true,
        local_db_paths: vec![root.to_owned()],
        ..Default::default()
    })
}

async fn snapshot_accounts(
    mut backend: impl KeyedStateBackend<i32>,
    base: i32,
    staging: &Path,
) -> FlinkResult<OperatorState> {
    let balance =
        backend.get_value_state(0, int(), &ValueStateDescriptor::new("balance", int()))?;
    let history = backend.get_list_state(0, int(), &ListStateDescriptor::new("history", int()))?;
    let items = backend.get_map_state(0, int(), &MapStateDescriptor::new("items", int(), int()))?;
    for key in [1, 2, 3] {
        backend.set_current_key(key)?;
        balance.update(base + key)?;
        history.update(vec![base, key])?;
        items.put_all(vec![(10, base), (20, key)])?;
    }

    // Keep the backend's native snapshot format and force file-backed state.
    let factory = FsCheckpointStreamFactory::new(
        Arc::new(LocalFileSystem),
        FsPath::new(staging.join("private")),
        FsPath::new(staging.join("shared")),
        1024,
        0,
    );
    let barrier = CheckpointBarrier {
        id: 0,
        timestamp: 0,
        options: BarrierOptions::Aligned,
    };
    let cut = backend.sync_prepare_resources(barrier.id)?;
    let SnapshotResult::Snapshot {
        job_manager_owned_snapshot,
        ..
    } = backend
        .async_snapshot(cut, barrier, Arc::new(factory))
        .await?
    else {
        panic!("populated accounts produced an empty snapshot");
    };
    backend.notify_checkpoint_complete(0)?;
    backend.dispose()?;
    let state = OperatorSubtaskState {
        managed_keyed_state: vec![job_manager_owned_snapshot],
        ..Default::default()
    };
    Ok([(SubtaskIndex(0), state)].into())
}

fn balances(reader: &SavepointReader, uid: &OperatorIdentifier) -> FlinkResult<Vec<(i32, i32)>> {
    let mut rows = reader.read_keyed_state(
        uid,
        |key: &[u8], state: &KeyedStateContext, out: &mut Vec<_>| {
            let Some(StateData::Scalar(Some(value))) = state.get("balance", &0i32.to_be_bytes())
            else {
                panic!("account without a balance");
            };
            out.push((deserialize(&int(), key)?, deserialize(&int(), value)?));
            Ok(())
        },
    )?;
    rows.sort_unstable();
    Ok(rows)
}

fn verify_accounts(mut backend: impl KeyedStateBackend<i32>, base: i32) -> FlinkResult<()> {
    let balance =
        backend.get_value_state(0, int(), &ValueStateDescriptor::new("balance", int()))?;
    let history = backend.get_list_state(0, int(), &ListStateDescriptor::new("history", int()))?;
    let items = backend.get_map_state(0, int(), &MapStateDescriptor::new("items", int(), int()))?;

    backend.set_current_key(1)?;
    assert_eq!(balance.value()?, Some(75));
    assert_eq!(history.get()?, [50, 25]);
    assert_eq!(items.entries()?, [(10, 50), (30, 25)]);
    backend.set_current_key(2)?;
    assert_eq!(balance.value()?, Some(base + 2));
    assert_eq!(history.get()?, [base, 2]);
    assert_eq!(items.entries()?, [(10, base), (20, 2)]);
    backend.set_current_key(3)?;
    assert_eq!(balance.value()?, None);
    assert!(history.get()?.is_empty());
    assert!(items.is_empty()?);
    backend.dispose()
}

#[tokio::test]
async fn savepoint_offline_rewrite_and_restore_across_backends_e2e() -> FlinkResult<()> {
    let temp = ProcessClusterHarness::new()?;
    let staging = temp.temp_dir().join("staging");
    let source = temp.temp_dir().join("original");
    let heap = OperatorIdentifier::for_uid("heap-accounts");
    let rocks = OperatorIdentifier::for_uid("rocks-accounts");
    let heap_db =
        HashMapStateBackend::default().create_keyed_state_backend(parameters(&heap, vec![])?)?;
    let rocks_db = rocksdb(&staging).create_keyed_state_backend(parameters(&rocks, vec![])?)?;
    let heap_state = snapshot_accounts(heap_db, 100, &staging).await?;
    let rocks_state = snapshot_accounts(rocks_db, 200, &staging).await?;
    assert!(heap_state[&SubtaskIndex(0)].managed_keyed_state[0]
        .as_key_groups()
        .is_some());
    assert!(rocks_state[&SubtaskIndex(0)].managed_keyed_state[0]
        .as_incremental_remote()
        .is_some());
    SavepointWriter::new_savepoint(MAX_PARALLELISM)?
        .with_operator(&heap, heap_state)?
        .with_operator(&rocks, rocks_state)?
        .write(&source)?;
    fs::remove_dir_all(staging)?;

    // Each edit starts from the same savepoint. The other UID owns the same keys.
    let cases = [(&heap, 100), (&rocks, 200)];
    let initial = |base| [(1, base + 1), (2, base + 2), (3, base + 3)];
    let output = |uid: &OperatorIdentifier| temp.temp_dir().join(uid.get_operator_id().to_string());
    let original = SavepointReader::read(&source)?;
    for (uid, base) in cases {
        assert_eq!(balances(&original, uid)?, initial(base));
        SavepointWriter::from_existing_savepoint(&source)?
            .rewrite_keyed_state(uid, int(), |&key, state| {
                let ns = &0i32.to_be_bytes();
                match key {
                    1 => {
                        state.set_value(ns, &ValueStateDescriptor::new("balance", int()), 75)?;
                        state.set_list(
                            ns,
                            &ListStateDescriptor::new("history", int()),
                            [50, 25],
                        )?;
                        state.set_map(
                            ns,
                            &MapStateDescriptor::new("items", int(), int()),
                            [(10, 50), (30, 25)],
                        )?;
                    }
                    3 => return Ok(KeyedStateAction::Delete),
                    _ => {}
                }
                Ok(KeyedStateAction::Keep)
            })?
            .write(output(uid))?;
    }
    fs::remove_dir_all(source)?;

    // Restore only from republished handles, including both directions across backends.
    for (uid, base) in cases {
        let saved = SavepointReader::read(output(uid))?;
        assert_eq!(balances(&saved, uid)?, [(1, 75), (2, base + 2)]);
        for (other, untouched) in cases {
            if other != uid {
                assert_eq!(balances(&saved, other)?, initial(untouched));
            }
        }
        let handles = &saved.get_operator_state(uid)?[&SubtaskIndex(0)].managed_keyed_state;
        assert_eq!(handles.len(), 1);
        let fresh = || parameters(uid, handles.clone());
        verify_accounts(
            HashMapStateBackend::default().create_keyed_state_backend(fresh()?)?,
            base,
        )?;
        verify_accounts(
            rocksdb(&temp.temp_dir().join("restored")).restore_savepoint_shard(fresh()?)?,
            base,
        )?;
    }
    Ok(())
}

const CLIENTS: i32 = 8;

fn request_failure(error: QueryableStateError, id: i64) -> KvStateException {
    let QueryableStateError::RequestFailure(failure) = error else {
        panic!("expected a remote request failure, got {error:?}");
    };
    assert_eq!(failure.request_id, id);
    failure.cause.exception().clone()
}

async fn concurrent_lookups(address: SocketAddr, job: JobID) -> TestResult {
    // Each connection starts at request ID zero. Release them together and
    // switch keys on the same connection to exercise response isolation.
    let ready = Arc::new(Barrier::new(CLIENTS as usize));
    let mut lookups = Vec::new();
    for first in 1..=CLIENTS {
        let ready = ready.clone();
        lookups.push(tokio::spawn(async move {
            let mut client = QueryableStateClient::connect(address).await?;
            let total = ValueStateDescriptor::new("total", int());
            let items = MapStateDescriptor::new("items", int(), int());
            ready.wait().await;
            for key in [first, CLIENTS + 1 - first] {
                let value = client
                    .get_state(job, "total", &key, &IntSerializer, &total)
                    .await?;
                let map = client
                    .get_state(job, "items", &key, &IntSerializer, &items)
                    .await?;
                assert_eq!(*value.value(), 3 * key + 1);
                assert_eq!(map.entries().count(), 2);
                assert_eq!(map.get(&10), Some(&key));
                assert_eq!(map.get(&20), Some(&(2 * key + 1)));
                assert_eq!(map.values().flatten().sum::<i32>(), *value.value());
            }
            client.shutdown().await?;
            Ok::<_, QueryableStateError>(())
        }));
    }
    for lookup in lookups {
        lookup.await??;
    }

    let mut client = QueryableStateClient::connect(address).await?;
    let total = ValueStateDescriptor::new("total", int());
    let missing = client
        .get_state(job, "total", &-1, &IntSerializer, &total)
        .await
        .unwrap_err();
    assert!(matches!(
        request_failure(missing, 0),
        KvStateException::UnknownKeyOrNamespace(_)
    ));
    let other = JobID::new();
    let unknown = client
        .get_state(other, "total", &1, &IntSerializer, &total)
        .await
        .unwrap_err();
    let expected = KvStateError::UnknownLocation(other, "total".into());
    assert_eq!(
        request_failure(unknown, 1),
        KvStateException::UnknownLocation(UnknownLocationException::new(expected.to_string()))
    );
    let recovered = client
        .get_state(job, "total", &1, &IntSerializer, &total)
        .await?;
    assert_eq!(*recovered.value(), 4);
    client.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn queryable_state_real_tcp_concurrent_lookup_and_shutdown_e2e() -> TestResult {
    let job = JobID::new();
    let registry = Arc::new(KvStateRegistry::default());
    let total = registry.register_value_state(job, "total")?;
    let items = registry.register_map_state(job, "items")?;
    for key in 1..=CLIENTS {
        let account = KvStateKey::new(key.to_be_bytes().to_vec());
        registry.put_value(total, account.clone(), (3 * key + 1).to_be_bytes().to_vec())?;
        for (sku, quantity) in [(10i32, key), (20, 2 * key + 1)] {
            registry.put_map_entry(
                items,
                account.clone(),
                sku.to_be_bytes().to_vec(),
                quantity.to_be_bytes().to_vec(),
            )?;
        }
    }

    let mut server = KvStateServerImpl::new(Ipv4Addr::LOCALHOST, [0], registry.clone());
    let server_address = server.start().await?;
    let mut proxy = KvStateClientProxyImpl::new(Ipv4Addr::LOCALHOST, [0]);
    proxy.update_kv_state_location_oracle(
        job,
        Some(Arc::new(move |job_id, name, _| {
            Some(KvStateLocation {
                server_address,
                kv_state_id: registry.kv_state_id(job_id, name).ok()?,
            })
        })),
    );
    let proxy_address = proxy.start().await?;
    assert_ne!(server_address, proxy_address);
    for address in [server_address, proxy_address] {
        assert_eq!(address.ip(), Ipv4Addr::LOCALHOST);
        assert_ne!(address.port(), 0);
    }
    let result = timeout(TIMEOUT, concurrent_lookups(proxy_address, job)).await;
    timeout(TIMEOUT, async {
        proxy.shutdown().await;
        server.shutdown().await;
    })
    .await?;
    assert_eq!(proxy.server_address(), None);
    assert_eq!(server.server_address(), None);
    let _proxy_port = TcpListener::bind(proxy_address).await?;
    let _server_port = TcpListener::bind(server_address).await?;
    result?
}

#[cfg(unix)]
fn register_gpus(registry: &mut ExternalResourceRegistry) -> FlinkResult<usize> {
    use flink_external_resources::{
        ExternalResourceDriverFactory, GpuDriverFactory, GpuDriverOptions,
    };
    use rh_common_config::Configuration;
    use std::os::unix::fs::PermissionsExt;

    let temp = ProcessClusterHarness::new()?;
    let script = temp.temp_dir().join("discover-gpu.sh");
    fs::write(
        &script,
        r#"#!/bin/sh
[ "$1" = 3 ] && [ "$2" = "GPU-b" ] || exit 1
printf ' 7,7, %s \n99\n' "$2"
"#,
    )?;
    fs::set_permissions(&script, fs::Permissions::from_mode(0o700))?;
    let mut config = Configuration::new();
    config.set(GpuDriverOptions::DISCOVERY_SCRIPT_PATH, script.display());
    config.set(GpuDriverOptions::DISCOVERY_SCRIPT_ARG, "GPU-b");
    let driver = GpuDriverFactory.create_external_resource_driver(&config)?;
    registry.register_driver("gpu", driver.as_ref(), 3)
}

#[cfg(not(unix))]
fn register_gpus(registry: &mut ExternalResourceRegistry) -> FlinkResult<usize> {
    let driver = flink_external_resources::GpuDriver::from_discovery_output(" 7,7, GPU-b \n99\n");
    registry.register_driver("gpu", &driver, 3)
}

fn operator_gpu(provider: &SlotResourceProvider) -> FlinkResult<ResourceHandle> {
    // The map operator receives only its allocation-bound provider.
    let provider = provider.clone();
    let devices = ExecutionEnvironment::new()
        .from_collection(["gpu"])
        .map(move |name| provider.get_external_resource_infos(name))
        .collect()?
        .pop()
        .expect("missing operator output")?;
    assert_eq!(devices.len(), 1);
    Ok(devices[0].clone())
}

async fn check_gpu_slots(
    gateway: &FencedTcpRpcGateway,
    client: &DistributedClusterClient,
    registry: &ExternalResourceRegistry,
) -> TestResult {
    let [first, second]: [SlotAssignment; 2] = serde_json::from_slice(
        &gateway
            .call("allocate_slots", serde_json::to_vec(&2u32)?)
            .await?,
    )?;
    assert_eq!(client.cluster_overview().await?.slots_available, 0);
    let one = BTreeMap::from([("gpu".into(), 1)]);
    registry.allocate_slot(&first, &one)?;
    assert_eq!(registry.available_count("gpu"), Some(1));
    let first_operator = registry.provider_for_slot(&first)?;
    let first_gpu = operator_gpu(&first_operator)?;
    assert_eq!(first_gpu.index(), "7");
    assert_eq!(
        first_gpu.get_property(GpuInfo::PROPERTY_KEY_INDEX),
        Some("7")
    );
    let over = registry
        .allocate_slot(&second, &BTreeMap::from([("gpu".into(), 2)]))
        .unwrap_err();
    assert_eq!(over.code(), ErrorCode::State);
    assert!(over.message.contains("2 gpu devices, only 1 available"));
    assert!(registry.provider_for_slot(&second).is_err());
    assert_eq!(registry.available_count("gpu"), Some(1));

    registry.allocate_slot(&second, &one)?;
    let second_operator = registry.provider_for_slot(&second)?;
    let second_gpu = operator_gpu(&second_operator)?;
    assert_eq!(second_gpu.index(), "GPU-b");
    assert_eq!(
        second_gpu.get_property(GpuInfo::PROPERTY_KEY_INDEX),
        Some("GPU-b")
    );
    assert_eq!(registry.available_count("gpu"), Some(0));

    registry.release_slot(&first)?;
    gateway
        .call("release_slots", serde_json::to_vec(&[&first])?)
        .await?;
    assert_eq!(registry.available_count("gpu"), Some(1));
    assert_eq!(client.cluster_overview().await?.slots_available, 1);
    assert_eq!(
        operator_gpu(&first_operator).unwrap_err().code(),
        ErrorCode::State
    );
    let [next]: [SlotAssignment; 1] = serde_json::from_slice(
        &gateway
            .call("allocate_slots", serde_json::to_vec(&1u32)?)
            .await?,
    )?;
    assert_eq!(next.slot_index, first.slot_index);
    assert_ne!(next.allocation_id, first.allocation_id);
    registry.allocate_slot(&next, &one)?;
    assert_eq!(
        operator_gpu(&first_operator).unwrap_err().code(),
        ErrorCode::Fencing
    );
    assert!(Arc::ptr_eq(
        &first_gpu,
        &operator_gpu(&registry.provider_for_slot(&next)?)?
    ));
    assert!(Arc::ptr_eq(&second_gpu, &operator_gpu(&second_operator)?));

    registry.release_slot(&next)?;
    registry.release_slot(&second)?;
    gateway
        .call("release_slots", serde_json::to_vec(&[next, second])?)
        .await?;
    assert_eq!(registry.available_count("gpu"), Some(2));
    assert_eq!(client.cluster_overview().await?.slots_available, 2);
    Ok(())
}

#[tokio::test]
async fn external_resources_gpu_discovery_quota_and_slot_exposure_e2e() -> TestResult {
    let rpc = Arc::new(TcpRpcService::bind("127.0.0.1", 0).await?);
    let session = LeaderSessionID([1; 16]);
    let rm = DistributedResourceManager::start(
        rpc.clone(),
        ResourceManagerId(session),
        Duration::from_secs(30),
    )?;
    let jm = DistributedJobMaster::start(
        rpc.clone(),
        JobMasterId(LeaderSessionID([2; 16])),
        &rm.address,
        rm.id,
        Arc::new(StandaloneCompletedCheckpointStore::new(1)?),
    )
    .await?;
    let tm = DistributedTaskExecutor::start(
        rpc.clone(),
        ResourceID::new("gpu-worker"),
        2,
        &jm.leaders,
        Duration::from_secs(1),
    )
    .await?;
    let client = DistributedClusterClient::connect(&rpc, &jm.leaders).await?;
    let workers = client.list_task_executors().await?;
    assert_eq!(workers.len(), 1);
    let worker = &workers[0];
    assert_eq!(worker.rpc_address, tm.address);
    let mut registry = ExternalResourceRegistry::new(worker.resource_id.clone(), worker.num_slots)?;
    // Duplicate indexes and diagnostics on subsequent lines cannot inflate capacity.
    assert_eq!(register_gpus(&mut registry)?, 2);
    assert_eq!(registry.available_count("gpu"), Some(2));

    // Slot assignments come from the same fenced RM methods used for job deployment.
    let gateway = rpc
        .connect_fenced::<FencedTcpRpcGateway>(&rm.address, session.0.to_vec())
        .await?;
    let result = timeout(TIMEOUT, check_gpu_slots(&gateway, &client, &registry)).await;
    tm.shutdown().await?;
    jm.shutdown().await?;
    rm.shutdown().await?;
    rpc.close().await?;
    result?
}

// The launchers exit after nohup. Keep their private process group under guard
// even if startup fails before either manager has written its PID file.
#[cfg(unix)]
struct SessionGroup(u32);

#[cfg(unix)]
impl SessionGroup {
    fn signal(&self, signal: &str) -> std::io::Result<bool> {
        Ok(std::process::Command::new("kill")
            .args([signal, "--", &format!("-{}", self.0)])
            .output()?
            .status
            .success())
    }

    fn wait_for_exit(&self) -> std::io::Result<()> {
        let deadline = std::time::Instant::now() + TIMEOUT;
        while self.signal("-0")? {
            if std::time::Instant::now() >= deadline {
                return Err(std::io::Error::other(format!(
                    "session group {} still running",
                    self.0
                )));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        Ok(())
    }
}

#[cfg(unix)]
impl Drop for SessionGroup {
    fn drop(&mut self) {
        if self.signal("-KILL").unwrap_or(false) {
            let _ = self.wait_for_exit();
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn distribution_archive_and_session_cluster_e2e() -> TestResult {
    use flink_clients::RestClusterClient;
    use flink_dist::{DistributionArchive, DistributionBuilder, DistributionConfig};
    use flink_it::cluster_harness::{allocate_free_ports, resolve_cluster_binary};
    use std::{
        os::unix::{fs::PermissionsExt, process::CommandExt},
        process::Command,
    };

    let jm = resolve_cluster_binary("flink-jobmanager")?;
    let tm = resolve_cluster_binary("flink-taskmanager")?;
    let bin_dir = jm.parent().expect("Cargo binary directory");
    assert_eq!(tm.parent(), Some(bin_dir));

    let mut temp = ProcessClusterHarness::new()?;
    let dir = temp.temp_dir().canonicalize()?;
    let ports = allocate_free_ports(3)?;
    let config = DistributionConfig {
        config_overrides: BTreeMap::from([
            ("jobmanager.rpc.port".into(), ports[0].to_string()),
            ("taskmanager.rpc.port".into(), ports[1].to_string()),
            ("rest.port".into(), ports[2].to_string()),
        ]),
        ..Default::default()
    };
    let dist = DistributionBuilder::new(config).assemble(dir.join("rust-flink"))?;
    let archive = DistributionArchive::pack_tar_gz(&dist.root_dir, dir.join("rust-flink.tar.gz"))?;
    let unpacked = dir.join("unpacked");
    fs::create_dir(&unpacked)?;
    let root = DistributionArchive::extract_tar_gz(archive.archive_path, &unpacked)?;
    assert_eq!(root, unpacked.join("rust-flink"));
    let manifest = DistributionArchive::verify_extracted(&root)?;
    assert_eq!(manifest, dist.manifest);
    for file in &manifest.files {
        let mode = fs::metadata(root.join(&file.path))?.permissions().mode();
        assert_eq!(mode & 0o111 != 0, file.executable, "{}", file.path);
    }

    let logs = dir.join("logs");
    let pids = dir.join("pids");
    let launcher = |script: &str| {
        let mut cmd = Command::new(root.join("bin").join(script));
        cmd.current_dir(&dir)
            .env_remove("FLINK_HOME")
            .env_remove("FLINK_CONF_DIR")
            .env_remove("FLINK_TASKMANAGER_RESOURCE_ID")
            .env_remove("RUST_LOG")
            .env("FLINK_BIN_DIR", bin_dir)
            .env("FLINK_LOG_DIR", &logs)
            .env("FLINK_PID_DIR", &pids);
        cmd
    };
    let start = temp.spawn("start", launcher("start-cluster.sh").process_group(0))?;
    let group = SessionGroup(start.id());
    assert!(
        start
            .wait_with_timeout(TIMEOUT)?
            .is_some_and(|s| s.success()),
        "start-cluster.sh failed: {}",
        start.combined_logs()?
    );

    let client = RestClusterClient::new(format!("127.0.0.1:{}", ports[2]))?;
    let overview = timeout(TIMEOUT, async {
        loop {
            if let Ok(status) = client.get_overview().await {
                if status.taskmanagers > 0 {
                    break status;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    assert_eq!((overview.taskmanagers, overview.slots_available), (1, 1));
    let mut managers = Vec::new();
    for role in ["jobmanager", "taskmanager"] {
        let name = format!("flink-{role}");
        let pid = fs::read_to_string(pids.join(format!("{name}.pid")))?
            .trim()
            .parse::<u32>()?;
        let status = launcher(&format!("{role}.sh")).arg("status").output()?;
        assert!(status.status.success(), "{name}: {status:?}");
        assert!(String::from_utf8(status.stdout)?.contains(&format!("(pid {pid})")));
        assert!(logs.join(format!("{name}.log")).is_file());
        managers.push(pid);
    }
    assert_ne!(managers[0], managers[1]);
    assert!(group.signal("-0")?);
    let stop = launcher("stop-cluster.sh").output()?;
    assert!(stop.status.success(), "stop-cluster.sh failed: {stop:?}");
    assert_eq!(fs::read_dir(&pids)?.count(), 0);
    group.wait_for_exit()?;
    #[cfg(target_os = "linux")]
    for pid in managers {
        assert!(
            !Path::new(&format!("/proc/{pid}")).try_exists()?,
            "manager {pid} still exists"
        );
    }
    for port in ports {
        let _released = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    }
    Ok(())
}

#[test]
fn quickstart_datastream_v2_and_table_sql_e2e() -> TestResult {
    use flink_quickstart::{QuickstartConfig, QuickstartGenerator, QuickstartTemplate};
    use rh_common_config::Configuration;

    let temp = ProcessClusterHarness::new()?;
    for template in [
        QuickstartTemplate::DataStreamV2,
        QuickstartTemplate::TableSql,
    ] {
        let (dependencies, entry): (&[&str], _) = match template {
            QuickstartTemplate::DataStreamV2 => (
                &["flink-datastream", "rh-common-error"],
                "ExecutionEnvironment::new()",
            ),
            QuickstartTemplate::TableSql => (
                &["flink-table-api", "flink-table-common", "rh-common-error"],
                "TableEnvironment::new()",
            ),
        };
        let name = "fruit-sales";
        let config = QuickstartConfig::new(name, template);
        let root = temp.temp_dir().join(template.as_str());
        let project = QuickstartGenerator::generate(&config, &root)?;
        assert_eq!(project.root_dir, root);
        assert_eq!(project.files.len(), 4);
        let files = QuickstartGenerator::render_files(&config)?;
        for (path, contents) in &files {
            assert_eq!(
                &fs::read_to_string(root.join(path))?,
                contents,
                "{template} {path}"
            );
        }

        // Configuration parses a toml::Table via toml::from_str, then flattens its keys.
        let manifest = Configuration::load_toml(project.manifest_path())?;
        let mut expected = Configuration::new();
        expected.set("package.name", name);
        expected.set("package.version", &config.version);
        expected.set("package.edition", "2021");
        expected.set("package.description", template.description());
        for dependency in dependencies {
            expected.set(
                format!("dependencies.{dependency}"),
                env!("CARGO_PKG_VERSION"),
            );
        }
        assert_eq!(manifest, expected, "{template} Cargo.toml");
        let main = &files["src/main.rs"];
        assert!(main.contains("fn main() -> Result<()>") && main.contains(entry));
        let yaml = &files["conf/config.yaml"];
        assert!(yaml.contains(&format!(r#"pipeline.name: "{name}""#)));
        assert!(yaml.contains("parallelism.default: 1"));
        let readme = &files["README.md"];
        assert!(readme.starts_with(&format!("# {name}\n")));
        assert!(readme.contains(template.as_str()));
        assert!(readme.contains("cargo build") && readme.contains("cargo run"));
    }
    Ok(())
}

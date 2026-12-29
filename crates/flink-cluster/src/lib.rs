//! Cluster process bootstrap and serializable REST status projections.

mod ha;
mod job_graph_execution;
pub use job_graph_execution::JobGraphExecution;
pub mod job_graph_loader;
pub use job_graph_loader::*;
mod jvm_worker_execution;
pub mod memory;
pub mod rest;
mod savepoint_restore_settings;
mod standalone;
pub mod yarn_session_entrypoint;
pub use rest::RestServer;
pub use standalone::StandaloneRpcCluster;
pub use yarn_session_entrypoint::{
    YarnAmEntrypointConfig, YarnAmMode, YarnSessionClusterEntrypoint,
};

use flink_core::{JobID, ResourceID};
use flink_rpc::{RpcService, TcpRpcService};
use flink_runtime_control::{
    ClusterLeaders, DistributedTaskExecutor, JobStatus, StreamingStateConfig,
};
use memory::{spawn_rss_guard, ProcessMemorySettings, RssGuardConfig};
use rh_common_config::Configuration;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use std::{ffi::OsString, sync::Arc, time::Duration};
use tokio::{runtime::Builder, time};

pub(crate) const CHECKPOINT_DIR_CONFIG_KEY: &str = "checkpoint.dir";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct JobOverview {
    #[serde(rename = "jid")]
    pub job_id: JobID,
    pub name: String,
    pub state: JobStatus,
    pub start_time: i64,
    pub end_time: i64,
    pub duration: i64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointStats {
    pub restored: u64,
    pub total: u64,
    pub in_progress: u64,
    pub completed: u64,
    pub failed: u64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BufferPoolStats {
    pub total_segments: usize,
    pub available_segments: usize,
    pub used_segments: usize,
    pub segment_size: usize,
}

#[derive(Debug, Clone, Copy)]
pub enum ProcessRole {
    JobManager,
    TaskManager,
}

/// Load the positional or --config TOML file first, then apply overrides in
/// command-line order, even if some of them preceded the file name.
fn bootstrap_config(mut args: impl Iterator<Item = OsString>) -> Result<(Configuration, bool)> {
    let mut serve = false;
    let mut path = None;
    let mut overrides = Vec::new();
    while let Some(arg) = args.next() {
        let text = arg.to_str().unwrap_or_default();
        let (flag, inline) = text
            .split_once('=')
            .map_or((text, None), |(k, v)| (k, Some(v)));
        let mut value = || {
            inline
                .map(OsString::from)
                .or_else(|| args.next())
                .filter(|s| !s.is_empty() && !s.as_encoded_bytes().starts_with(b"-"))
                .ok_or_else(|| RhError::new(ErrorCode::Config, format!("missing {flag} value")))
        };
        let (option, is_override) = match flag {
            "--serve" if inline.is_none() => {
                serve = true;
                continue;
            }
            "--rest-addr" => {
                overrides.push((
                    "rest.addr".to_owned(),
                    value()?.to_string_lossy().into_owned(),
                ));
                continue;
            }
            "--config" => {
                let item = value()?;
                let assignment = item.as_encoded_bytes().contains(&b'=');
                (item, assignment)
            }
            "-D" if inline.is_none() => (value()?, true),
            _ if text.starts_with("-D") => (OsString::from(&text[2..]), true),
            _ if text.starts_with('-') => {
                return Err(RhError::new(
                    ErrorCode::Config,
                    format!("unknown option {flag}"),
                ));
            }
            _ => (arg, false),
        };
        if is_override {
            let (key, val) = option
                .to_str()
                .and_then(|s| s.split_once('='))
                .filter(|(key, _)| !key.trim().is_empty())
                .ok_or_else(|| {
                    RhError::new(ErrorCode::Config, "expected key=value for -D or --config")
                })?;
            overrides.push((key.trim().to_owned(), val.to_owned()));
        } else if path.replace(option).is_some() {
            return Err(RhError::new(ErrorCode::Config, "multiple TOML paths"));
        }
    }
    let mut config = path
        .map(Configuration::load_toml)
        .transpose()?
        .unwrap_or_default();
    for (key, value) in overrides {
        config.set(key, value);
    }
    Ok((config, serve))
}

/// Accept a TOML path, `--serve`, `--rest-addr HOST:PORT` and repeatable
/// `-Dkey=value`, `-D key=value` or `--config key=value` overrides.
pub fn bootstrap(role: ProcessRole) -> Result<()> {
    let (mut config, serve) = bootstrap_config(std::env::args_os().skip(1))?;
    let memory = ProcessMemorySettings::from_config(role, &config)?;
    let step_delay_ms = step_delay_ms(&config)?;
    // Also validate the WAL policy for a dry run.
    let write_sync_wal = config.get_bool("state.backend.rocksdb.write.sync-wal")?;
    rh_common_telemetry::init_logging(config.get_string("log.level").unwrap_or("info"))?;
    if config.get_string("state.backend.type") == Some("rocksdb") || write_sync_wal.is_some() {
        tracing::info!(
            write_sync_wal = write_sync_wal.unwrap_or(false),
            "RocksDB WAL configuration"
        );
    }
    let budget = &memory.taskmanager;
    let (min_heap, max_heap) = budget.jvm_worker_heap_mb();
    tracing::info!(
        ?role,
        limit_bytes = memory.limit_bytes,
        limit_mib = memory.limit_bytes / (1024 * 1024),
        taskmanager_budget_bytes = ?budget.memory_configuration,
        "Standalone process RSS limit and TaskManager budget, JVM worker -Xms{min_heap}m -Xmx{max_heap}m"
    );
    if !serve && !config.get_bool("cluster.serve")?.unwrap_or(false) {
        // The short-lived process contract includes the readiness message
        // even when the configured tracing filter excludes info events.
        if tracing::enabled!(tracing::Level::INFO) {
            tracing::info!(?role, "Flink M0 bootstrap complete");
        } else {
            eprintln!("{role:?} Flink M0 bootstrap complete");
        }
        return Ok(());
    }
    // Only a serving native YARN worker consumes the AM's launch overrides.
    if matches!(role, ProcessRole::TaskManager) {
        if let Ok(id) = std::env::var("FLINK_TASKMANAGER_RESOURCE_ID") {
            config.set("taskmanager.resource-id", id);
            for (var, key) in [
                ("FLINK_JOBMANAGER_RPC_ADDRESS", "jobmanager.rpc.address"),
                ("FLINK_JOBMANAGER_RPC_PORT", "jobmanager.rpc.port"),
                (
                    "FLINK_TASKMANAGER_NUMBER_OF_TASK_SLOTS",
                    "taskmanager.numberOfTaskSlots",
                ),
                ("NM_HOST", "taskmanager.rpc.address"),
            ] {
                if let Ok(value) = std::env::var(var) {
                    config.set(key, value);
                }
            }
        }
    }
    Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(run(role, &config, memory, step_delay_ms))
}

fn port(config: &Configuration, key: &str, default: u16) -> Result<u16> {
    u16::try_from(config.get_u64(key)?.unwrap_or(default.into()))
        .map_err(|_| RhError::new(ErrorCode::Config, format!("invalid port for {key}")))
}

fn step_delay_ms(config: &Configuration) -> Result<u64> {
    Ok(config
        .get_u64("execution.step-delay-ms")?
        .unwrap_or_default())
}

async fn run(
    role: ProcessRole,
    config: &Configuration,
    memory: ProcessMemorySettings,
    step_delay_ms: u64,
) -> Result<()> {
    configure_backend(config)?;
    let ha = ha::FileSystemHa::configured(config)?;
    match role {
        ProcessRole::JobManager => run_jobmanager(config, ha, memory, step_delay_ms).await,
        ProcessRole::TaskManager => run_taskmanager(config, ha, memory).await,
    }
}

fn configure_backend(config: &Configuration) -> Result<()> {
    let backend = config.get_string("state.backend.type");
    for kind in ["rocksdb", "forst"] {
        if let Some(path) = config.get_string(&format!("state.backend.{kind}.localdir")) {
            let localdir = ha::local_dir(path)?;
            std::fs::create_dir_all(&localdir)?;
            tracing::info!(backend = kind, localdir = %localdir.display(), "State backend local directory ready");
        }
    }
    if let Some(backend) = backend {
        tracing::info!(backend, "State backend configured");
    }
    Ok(())
}

async fn run_jobmanager(
    config: &Configuration,
    ha: Option<ha::FileSystemHa>,
    memory: ProcessMemorySettings,
    step_delay_ms: u64,
) -> Result<()> {
    let guard = Arc::new(spawn_rss_guard(RssGuardConfig::new(
        ProcessRole::JobManager,
        memory.limit_bytes,
    )));
    let host = config
        .get_string("jobmanager.rpc.address")
        .unwrap_or("127.0.0.1");
    let jm_port = port(config, "jobmanager.rpc.port", 6123)?;
    let jvm_worker_max_restarts = config
        .get_u64("jvm.worker.max-restarts")?
        .map(u32::try_from)
        .transpose()
        .map_err(|_| RhError::new(ErrorCode::Config, "invalid jvm.worker.max-restarts"))?;
    let checkpoint_dir = match &ha {
        Some(ha) => Some(ha.checkpoint_dir()),
        None => ha::checkpoint_dir(config)?,
    };
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    let mut standby = false;
    let election = if let Some(ha) = ha {
        loop {
            if let Some(election) = ha.try_elect()? {
                break Some(election);
            }
            if !standby {
                tracing::info!("Flink JobManager standing by");
                standby = true;
            }
            tokio::select! {
                result = &mut shutdown => return result,
                _ = time::sleep(Duration::from_millis(200)) => {}
            }
        }
    } else {
        None
    };
    let cluster = StandaloneRpcCluster::bind_with_guard(
        host,
        jm_port,
        Duration::from_millis(config.get_u64("heartbeat.timeout")?.unwrap_or(3000)),
        checkpoint_dir,
        None,
        Some(guard.clone()),
    )
    .await?;
    let listener = match config.get_string("rest.addr") {
        Some(addr) => tokio::net::TcpListener::bind(addr).await?,
        None => {
            let host = config.get_string("rest.address").unwrap_or("127.0.0.1");
            tokio::net::TcpListener::bind((host, port(config, "rest.port", 8081)?)).await?
        }
    };
    let session = cluster.session_id();
    let mut lease = election
        .map(|e| e.publish(session, cluster.rpc_addr(), listener.local_addr()?))
        .transpose()?;
    let settings = rest::SessionSettings {
        ha: lease.as_ref().map(|lease| lease.session.clone()),
        step_delay_ms,
        jvm_worker_max_restarts,
        rss_guard: Some(guard),
        jvm_worker_heap_mb: Some(memory.taskmanager.jvm_worker_heap_mb()),
    };
    let rest = cluster.serve_rest(listener, settings).await?;
    if standby {
        tracing::info!(%session, "Flink JobManager promoted to Active");
    }
    tracing::info!(role = ?ProcessRole::JobManager, rpc = %cluster.rpc_addr(), rest = %rest.local_addr(), "Flink JobManager ready");
    let result = if let Some(lease) = &mut lease {
        tokio::select! {
            result = &mut shutdown => result,
            result = lease.lost() => result,
        }
    } else {
        shutdown.await
    };
    // Keep renewing while draining accepted operations and suspending jobs.
    result
        .and(rest.shutdown().await)
        .and(cluster.shutdown().await)
}

async fn run_taskmanager(
    config: &Configuration,
    ha: Option<ha::FileSystemHa>,
    memory: ProcessMemorySettings,
) -> Result<()> {
    // Keep a single sampler across leader changes and registration retries.
    let guard = spawn_rss_guard(RssGuardConfig::new(
        ProcessRole::TaskManager,
        memory.limit_bytes,
    ));
    let budget = memory.taskmanager;
    let mut streaming_state = StreamingStateConfig::default();
    if let Some(path) = config.get_string("state.backend.rocksdb.localdir") {
        streaming_state.local_dir = ha::local_dir(path)?;
    }
    streaming_state.sync_wal = config
        .get_bool("state.backend.rocksdb.write.sync-wal")?
        .unwrap_or(false);
    let address = config
        .get_string("taskmanager.rpc.address")
        .unwrap_or("127.0.0.1");
    let tm_port = port(config, "taskmanager.rpc.port", 0)?;
    let slots = u32::try_from(
        config
            .get_u64("taskmanager.numberOfTaskSlots")?
            .unwrap_or(2),
    )
    .map_err(|_| RhError::new(ErrorCode::Config, "invalid taskmanager.numberOfTaskSlots"))?;
    let heartbeat = Duration::from_millis(config.get_u64("heartbeat.interval")?.unwrap_or(250));
    if heartbeat.is_zero() || slots == 0 {
        return Err(RhError::new(
            ErrorCode::Config,
            "heartbeat interval and slot count must be positive",
        ));
    }
    let resource = ResourceID::new(
        config
            .get_string("taskmanager.resource-id")
            .map(str::to_owned)
            .unwrap_or_else(|| JobID::new().to_string()),
    );
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    let mut connected = false;
    loop {
        let (socket, session) = if let Some(ha) = &ha {
            tokio::select! {
                result = &mut shutdown => return result,
                leader = ha.wait_for_leader() => (leader.rpc_addr, Some(leader.session_id)),
            }
        } else {
            let host = config
                .get_string("jobmanager.rpc.address")
                .unwrap_or("127.0.0.1");
            let socket =
                tokio::net::lookup_host((host, port(config, "jobmanager.rpc.port", 6123)?))
                    .await?
                    .next()
                    .ok_or_else(|| RhError::new(ErrorCode::Config, "unknown JobManager address"))?;
            (socket, None)
        };
        let rpc = Arc::new(TcpRpcService::bind(address, tm_port).await?);
        let register = async {
            let deadline = time::Instant::now() + Duration::from_secs(10);
            let leaders = loop {
                match ClusterLeaders::discover(&rpc, socket).await {
                    Ok(leaders) => break leaders,
                    Err(_) if session.is_none() && time::Instant::now() < deadline => {
                        time::sleep(Duration::from_millis(100)).await
                    }
                    Err(error) => return Err(error),
                }
            };
            // The socket may have been reused since the atomic lease read.
            let flink_runtime_control::JobMasterId(flink_runtime_control::LeaderSessionID(bytes)) =
                leaders.job_master_id;
            if session
                .as_ref()
                .is_some_and(|id| *id != JobID::from_bytes(bytes).to_string())
            {
                return Err(RhError::new(ErrorCode::Fencing, "stale JobManager session"));
            }
            let tm = DistributedTaskExecutor::start_with_streaming_state(
                rpc.clone(),
                resource.clone(),
                slots,
                &leaders,
                heartbeat,
                budget.hardware.clone(),
                budget.memory_configuration.clone(),
                guard.pressure_flag(),
                streaming_state.clone(),
            )
            .await?;
            tracing::info!(role = ?ProcessRole::TaskManager, task_executor = %tm.address, resource_manager = %leaders.resource_manager_address, slots, "Flink TaskManager ready");
            Ok(tm)
        };
        let (Some(ha), Some(session)) = (&ha, session.as_deref()) else {
            let tm = register.await?;
            return shutdown
                .await
                .and(tm.shutdown().await)
                .and(rpc.close().await);
        };
        let result = tokio::select! {
            result = &mut shutdown => return result.and(rpc.close().await),
            result = time::timeout(Duration::from_secs(1), register) => result
                .unwrap_or_else(|_| Err(RhError::new(ErrorCode::Network, "registration timed out"))),
        };
        let tm = match result {
            Ok(tm) => tm,
            Err(error) => {
                tracing::warn!(%socket, %error, "Retrying HA TaskManager registration");
                rpc.close().await?;
                time::sleep(Duration::from_millis(300)).await;
                continue;
            }
        };
        if connected {
            tracing::info!(%session, %socket, "Flink TaskManager reconnected to Active JobManager");
        } else {
            tracing::info!(%session, %socket, "Flink TaskManager connected to Active JobManager");
            connected = true;
        }
        let stop = tokio::select! {
            result = &mut shutdown => Some(result),
            _ = ha.wait_for_change(session) => None,
        };
        tm.shutdown().await.and(rpc.close().await)?;
        if let Some(result) = stop {
            return result;
        }
    }
}

pub async fn shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result?,
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}

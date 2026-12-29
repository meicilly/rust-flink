//! Lifecycle and resources for a local JobManager and TaskManager.
//! Tests can attach their own services through [MiniClusterHooks].
use crate::{PortAllocator, PortLease, TempDirGuard};
use rh_common_config::Configuration;
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsPath, LocalFileSystem};
use std::path::Path;
use tokio::sync::watch;

#[derive(Debug, Clone)]
pub struct MiniClusterConfig {
    pub temp_dir_prefix: String,
    pub task_slots: u32,
}

impl Default for MiniClusterConfig {
    fn default() -> Self {
        Self {
            temp_dir_prefix: "flink-mini-cluster".into(),
            task_slots: 2,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MiniClusterPorts {
    pub jobmanager_rpc: u16,
    pub taskmanager_rpc: u16,
    pub rest: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MiniClusterState {
    Created,
    Running,
    Stopped,
}

/// Hooks run synchronously. Resources are available from `after_start`
/// through `before_stop`, which runs after shutdown has been signalled.
pub trait MiniClusterHooks: Send + Sync {
    fn before_start(&self, _cluster: &MiniClusterFixture) -> Result<()> {
        Ok(())
    }

    fn after_start(&self, _cluster: &MiniClusterFixture) -> Result<()> {
        Ok(())
    }

    fn before_stop(&self, _cluster: &MiniClusterFixture) -> Result<()> {
        Ok(())
    }

    fn after_stop(&self, _cluster: &MiniClusterFixture) -> Result<()> {
        Ok(())
    }
}

impl MiniClusterHooks for () {}

struct ClusterResources {
    _leases: Vec<PortLease>,
    ports: MiniClusterPorts,
    work_dir: TempDirGuard,
    config_path: FsPath,
    configuration: Configuration,
}

impl ClusterResources {
    fn prepare(config: &MiniClusterConfig) -> Result<Self> {
        let work_dir = TempDirGuard::new(&config.temp_dir_prefix)?;
        let checkpoints = work_dir.child("checkpoints")?;
        LocalFileSystem.mkdirs(&checkpoints)?;
        let leases = PortAllocator::allocate_many(3)?;
        let ports = MiniClusterPorts {
            jobmanager_rpc: leases[0].port(),
            taskmanager_rpc: leases[1].port(),
            rest: leases[2].port(),
        };

        // Load exactly the TOML that a cluster process would consume.
        let toml = format!(
            "jobmanager.rpc.address = \"127.0.0.1\"\n\
             jobmanager.rpc.port = {}\n\
             taskmanager.rpc.address = \"127.0.0.1\"\n\
             taskmanager.rpc.port = {}\n\
             taskmanager.numberOfTaskSlots = {}\n\
             rest.address = \"127.0.0.1\"\n\
             rest.port = {}\n\
             io.tmp.dirs = {}\n\
             checkpoint.dir = {}\n",
            ports.jobmanager_rpc,
            ports.taskmanager_rpc,
            config.task_slots,
            ports.rest,
            quoted_path(work_dir.path())?,
            quoted_path(checkpoints.as_path())?,
        );
        let config_path = work_dir.write_file("config.toml", toml)?;
        let configuration = Configuration::load_toml(config_path.as_path())?;
        Ok(Self {
            _leases: leases,
            ports,
            work_dir,
            config_path,
            configuration,
        })
    }
}

fn quoted_path(path: &Path) -> Result<String> {
    // JSON string escapes also work in TOML basic strings. TOML additionally
    // requires escaping the DEL character.
    serde_json::to_string(path)
        .map(|s| s.replace('\u{7f}', "\\u007f"))
        .map_err(|error| RhError::new(ErrorCode::Config, error.to_string()))
}

/// A single-use fixture. Stopping or dropping it releases all local resources.
pub struct MiniClusterFixture {
    config: MiniClusterConfig,
    hooks: Box<dyn MiniClusterHooks>,
    running: Option<ClusterResources>,
    shutdown: watch::Sender<bool>,
}

impl MiniClusterFixture {
    pub fn new(config: MiniClusterConfig) -> Self {
        Self::with_hooks(config, ())
    }

    pub fn with_hooks(config: MiniClusterConfig, hooks: impl MiniClusterHooks + 'static) -> Self {
        let (shutdown, _) = watch::channel(false);
        Self {
            config,
            hooks: Box::new(hooks),
            running: None,
            shutdown,
        }
    }

    pub fn state(&self) -> MiniClusterState {
        if self.running.is_some() {
            MiniClusterState::Running
        } else if *self.shutdown.borrow() {
            MiniClusterState::Stopped
        } else {
            MiniClusterState::Created
        }
    }

    pub fn ports(&self) -> Option<MiniClusterPorts> {
        self.running.as_ref().map(|running| running.ports)
    }

    pub fn work_dir(&self) -> Option<&Path> {
        self.running.as_ref().map(|running| running.work_dir.path())
    }

    pub fn config_path(&self) -> Option<&Path> {
        self.running
            .as_ref()
            .map(|running| running.config_path.as_path())
    }

    pub fn configuration(&self) -> Option<&Configuration> {
        self.running.as_ref().map(|running| &running.configuration)
    }

    /// Receivers subscribed before startup or after shutdown see the same signal.
    pub fn shutdown_receiver(&self) -> watch::Receiver<bool> {
        self.shutdown.subscribe()
    }

    pub fn start(&mut self) -> Result<()> {
        if self.state() != MiniClusterState::Created {
            return Err(RhError::new(
                ErrorCode::State,
                "cluster has already started or stopped",
            ));
        }
        if self.config.task_slots == 0 {
            return Err(RhError::new(
                ErrorCode::Config,
                "task_slots must be positive",
            ));
        }
        self.hooks.before_start(self)?;
        self.running = Some(ClusterResources::prepare(&self.config)?);
        if let Err(error) = self.hooks.after_start(self) {
            // Services may already have been launched by the failed hook.
            let _ = self.stop();
            return Err(error);
        }
        Ok(())
    }

    /// Shutdown is terminal. Cleanup and the final hook run even if a hook fails.
    pub fn stop(&mut self) -> Result<()> {
        if *self.shutdown.borrow() {
            return Ok(());
        }
        self.shutdown.send_replace(true);
        if self.running.is_none() {
            return Ok(());
        }
        let result = self.hooks.before_stop(self);
        self.running = None;
        result.and(self.hooks.after_stop(self))
    }
}

impl Drop for MiniClusterFixture {
    fn drop(&mut self) {
        if let Err(error) = self.stop() {
            tracing::warn!(%error, "failed to stop mini cluster");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::port_allocator::is_leased;
    use std::{
        net::TcpListener,
        path::PathBuf,
        sync::{Arc, Mutex},
        time::Duration,
    };

    #[tokio::test]
    async fn start_publishes_configuration_and_stop_releases_resources_once() -> Result<()> {
        let mut cluster = MiniClusterFixture::new(MiniClusterConfig {
            temp_dir_prefix: "flink config".into(),
            task_slots: 5,
        });
        let mut shutdown = cluster.shutdown_receiver();
        assert_eq!(cluster.state(), MiniClusterState::Created);
        assert!(cluster.ports().is_none());
        assert!(!*shutdown.borrow());
        cluster.start()?;
        assert_eq!(cluster.state(), MiniClusterState::Running);
        assert_eq!(cluster.start().unwrap_err().code(), ErrorCode::State);

        let root = cluster.work_dir().unwrap().to_owned();
        let ports = cluster.ports().unwrap();
        let config = cluster.configuration().unwrap();
        assert_eq!(
            config,
            &Configuration::load_toml(cluster.config_path().unwrap())?
        );
        assert_eq!(config.get_string("io.tmp.dirs"), root.to_str());
        assert_eq!(
            config.get_string("checkpoint.dir"),
            root.join("checkpoints").to_str()
        );
        assert!(root.join("checkpoints").is_dir());
        assert_eq!(config.get_usize("taskmanager.numberOfTaskSlots")?, Some(5));
        let mut listeners = Vec::new();
        for (key, port) in [
            ("jobmanager.rpc.port", ports.jobmanager_rpc),
            ("taskmanager.rpc.port", ports.taskmanager_rpc),
            ("rest.port", ports.rest),
        ] {
            assert_eq!(config.get_u64(key)?, Some(u64::from(port)));
            assert!(is_leased(port));
            listeners.push(TcpListener::bind(("127.0.0.1", port))?);
        }

        cluster.stop()?;
        tokio::time::timeout(Duration::from_secs(2), shutdown.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(*shutdown.borrow());
        assert!(*cluster.shutdown_receiver().borrow());
        assert_eq!(cluster.state(), MiniClusterState::Stopped);
        assert!(!root.exists());
        assert!(cluster.ports().is_none());
        assert!(cluster.configuration().is_none());
        for listener in listeners {
            assert!(!is_leased(listener.local_addr()?.port()));
        }
        cluster.stop()?;
        assert!(!shutdown.has_changed().unwrap());
        assert_eq!(cluster.start().unwrap_err().code(), ErrorCode::State);
        Ok(())
    }

    #[derive(Debug)]
    struct Call {
        name: &'static str,
        state: MiniClusterState,
        shutdown: bool,
        work_dir: Option<PathBuf>,
    }

    #[derive(Default, Clone)]
    struct Recorder {
        calls: Arc<Mutex<Vec<Call>>>,
        fail_at: Option<&'static str>,
    }

    impl Recorder {
        fn record(&self, name: &'static str, cluster: &MiniClusterFixture) -> Result<()> {
            self.calls.lock().unwrap().push(Call {
                name,
                state: cluster.state(),
                shutdown: *cluster.shutdown_receiver().borrow(),
                work_dir: cluster.work_dir().map(Path::to_owned),
            });
            if self.fail_at == Some(name) {
                return Err(RhError::new(ErrorCode::Internal, name));
            }
            Ok(())
        }

        fn assert_lifecycle(&self) {
            use MiniClusterState::*;
            let calls = self.calls.lock().unwrap();
            let order: Vec<_> = calls
                .iter()
                .map(|call| (call.name, call.state, call.shutdown))
                .collect();
            assert_eq!(
                order,
                [
                    ("before_start", Created, false),
                    ("after_start", Running, false),
                    ("before_stop", Running, true),
                    ("after_stop", Stopped, true),
                ]
            );
            assert!(calls[0].work_dir.is_none());
            assert_eq!(calls[1].work_dir, calls[2].work_dir);
            assert!(!calls[1].work_dir.as_ref().unwrap().exists());
            assert!(calls[3].work_dir.is_none());
        }
    }

    impl MiniClusterHooks for Recorder {
        fn before_start(&self, cluster: &MiniClusterFixture) -> Result<()> {
            self.record("before_start", cluster)
        }
        fn after_start(&self, cluster: &MiniClusterFixture) -> Result<()> {
            self.record("after_start", cluster)
        }
        fn before_stop(&self, cluster: &MiniClusterFixture) -> Result<()> {
            self.record("before_stop", cluster)
        }
        fn after_stop(&self, cluster: &MiniClusterFixture) -> Result<()> {
            self.record("after_stop", cluster)
        }
    }

    #[test]
    fn drop_signals_shutdown_and_runs_hooks_in_order() -> Result<()> {
        let hooks = Recorder::default();
        let mut cluster =
            MiniClusterFixture::with_hooks(MiniClusterConfig::default(), hooks.clone());
        cluster.start()?;
        let shutdown = cluster.shutdown_receiver();
        drop(cluster);
        assert!(*shutdown.borrow());
        hooks.assert_lifecycle();
        Ok(())
    }

    #[test]
    fn hook_errors_do_not_skip_cleanup_or_repeat_callbacks() -> Result<()> {
        for fail_at in ["after_start", "before_stop", "after_stop"] {
            let hooks = Recorder {
                fail_at: Some(fail_at),
                ..Recorder::default()
            };
            let mut cluster =
                MiniClusterFixture::with_hooks(MiniClusterConfig::default(), hooks.clone());
            let error = cluster.start().and_then(|()| cluster.stop()).unwrap_err();
            assert_eq!(error.message, fail_at);
            assert_eq!(cluster.state(), MiniClusterState::Stopped);
            cluster.stop()?;
            drop(cluster);
            hooks.assert_lifecycle();
        }
        Ok(())
    }

    #[test]
    fn invalid_config_and_stop_before_start_are_safe() -> Result<()> {
        let mut cluster = MiniClusterFixture::new(MiniClusterConfig {
            task_slots: 0,
            ..MiniClusterConfig::default()
        });
        assert_eq!(cluster.start().unwrap_err().code(), ErrorCode::Config);
        assert_eq!(cluster.state(), MiniClusterState::Created);
        assert!(cluster.work_dir().is_none());
        cluster.stop()?;
        cluster.stop()?;
        assert_eq!(cluster.state(), MiniClusterState::Stopped);
        assert!(*cluster.shutdown_receiver().borrow());
        Ok(())
    }
}

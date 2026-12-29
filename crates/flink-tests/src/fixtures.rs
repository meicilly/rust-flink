//! Shared test workspace, URI helpers, and `FaultInjector` transport bridges.

use flink_core::ResultPartitionID;
use flink_network::{InputChannelInfo, NetworkAction, NetworkFaultInjector};
use flink_rpc::{RpcAction, RpcFaultInjector};
use flink_state::FsCheckpointStorage;
use flink_test_utils::{
    ChaosSeed, FaultEvent, FaultInjector, FaultRule, MultiShotLatch, OneShotLatch, PortAllocator,
    PortLease, TempDirGuard,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

/// Convert an absolute local filesystem path into a canonical `file://` URI.
pub fn file_uri(path: &Path) -> Result<String> {
    let text = path
        .to_str()
        .ok_or_else(|| RhError::new(ErrorCode::Config, "temporary path must be valid UTF-8"))?;
    if text.starts_with("file://") {
        return Ok(text.to_owned());
    }
    Ok(format!("file://{text}"))
}

/// Scoped workspace combining [`TempDirGuard`] and [`PortAllocator`] leases.
///
/// Dropping [`TestWorkspace`] recursively deletes its temporary root directory
/// and releases all leased loopback ports back to the process pool.
pub struct TestWorkspace {
    temp_dir: TempDirGuard,
    leases: Vec<PortLease>,
}

impl TestWorkspace {
    /// Allocate a fresh temporary workspace with `port_count` reserved loopback ports.
    pub fn new(prefix: &str, port_count: usize) -> Result<Self> {
        let temp_dir = TempDirGuard::new(prefix)?;
        let leases = PortAllocator::allocate_many(port_count)?;
        Ok(Self { temp_dir, leases })
    }

    /// Underlying [`TempDirGuard`].
    pub fn temp_dir(&self) -> &TempDirGuard {
        &self.temp_dir
    }

    /// Root temporary directory path.
    pub fn root(&self) -> &Path {
        self.temp_dir.path()
    }

    /// Create and return a subdirectory beneath the workspace root.
    pub fn mkdir(&self, relative: impl AsRef<Path>) -> Result<PathBuf> {
        let child = self.temp_dir.child(relative)?;
        fs::create_dir_all(child.as_path())?;
        Ok(child.as_path().to_owned())
    }

    /// Return the `index`-th leased loopback port.
    pub fn port(&self, index: usize) -> Result<u16> {
        self.leases
            .get(index)
            .map(PortLease::port)
            .ok_or_else(|| RhError::new(ErrorCode::Config, "port lease index out of bounds"))
    }

    /// Return `127.0.0.1:<leased_port>` for `index`.
    pub fn loopback_addr(&self, index: usize) -> Result<SocketAddr> {
        Ok(SocketAddr::from(([127, 0, 0, 1], self.port(index)?)))
    }

    /// Build a local `file://`-backed [`FsCheckpointStorage`] rooted inside this workspace.
    pub fn checkpoint_storage(
        &self,
        checkpoint_subdir: &str,
        savepoint_subdir: Option<&str>,
        file_state_threshold: usize,
    ) -> Result<FsCheckpointStorage> {
        let chk_dir = self.mkdir(checkpoint_subdir)?;
        let chk_uri = file_uri(&chk_dir)?;
        let sp_uri = match savepoint_subdir {
            Some(sub) => Some(file_uri(&self.mkdir(sub)?)?),
            None => None,
        };
        FsCheckpointStorage::new(
            Default::default(),
            &chk_uri,
            sp_uri.as_deref(),
            file_state_threshold,
            4096,
        )
    }

    /// Explicitly release all port leases and return the root path for post-drop cleanup checks.
    pub fn into_root_and_cleanup(self) -> PathBuf {
        let root = self.temp_dir.path().to_owned();
        drop(self);
        root
    }
}

/// Adapts [`flink_test_utils::FaultInjector`] to both [`RpcFaultInjector`] and
/// [`NetworkFaultInjector`], optionally signalling latches when faults fire.
#[derive(Debug)]
pub struct FaultBridge {
    injector: Arc<FaultInjector>,
    first_fault: OneShotLatch,
    trigger_counter: MultiShotLatch,
    observed: AtomicUsize,
}

impl FaultBridge {
    /// Create a bridge with a deterministic [`ChaosSeed`].
    pub fn new(seed: u64) -> Self {
        Self::from_injector(Arc::new(FaultInjector::new(ChaosSeed(seed))))
    }

    /// Wrap an existing shared [`FaultInjector`].
    pub fn from_injector(injector: Arc<FaultInjector>) -> Self {
        Self {
            observed: AtomicUsize::new(injector.history().len()),
            injector,
            first_fault: OneShotLatch::new(),
            trigger_counter: MultiShotLatch::new(),
        }
    }

    /// Register a deterministic or probabilistic [`FaultRule`].
    pub fn add_rule(&self, rule: FaultRule) -> Result<()> {
        self.injector.add_rule(rule)
    }

    /// Underlying [`FaultInjector`].
    pub fn injector(&self) -> &Arc<FaultInjector> {
        &self.injector
    }

    /// Recorded fault history so far.
    pub fn history(&self) -> Vec<FaultEvent> {
        self.injector.history()
    }

    /// Latch triggered on the very first injected fault.
    pub fn first_fault_latch(&self) -> &OneShotLatch {
        &self.first_fault
    }

    /// Generation latch incremented every time a fault rule triggers.
    pub fn trigger_latch(&self) -> &MultiShotLatch {
        &self.trigger_counter
    }

    fn inject(&self, target: &str, op: &str) -> Result<()> {
        // maybe_inject already applies a delay. Returning Delay to the
        // transport as well would sleep twice for a single rule.
        let result = self.injector.maybe_inject(target, op);
        let count = self.injector.history().len();
        // Concurrent send, receive and RPC hooks can observe the same events.
        let previous = self.observed.fetch_max(count, Ordering::Relaxed);
        for _ in previous..count {
            self.first_fault.trigger();
            self.trigger_counter.trigger();
        }
        result
    }
}

impl RpcFaultInjector for FaultBridge {
    fn before_call(&self, address: &str, method: &str) -> Result<RpcAction> {
        match self.inject(address, method) {
            Ok(()) => Ok(RpcAction::Pass),
            Err(err) if err.code() == ErrorCode::Network => Ok(RpcAction::Drop),
            Err(err) => Err(err),
        }
    }
}

impl NetworkFaultInjector for FaultBridge {
    fn before_send(
        &self,
        _partition: ResultPartitionID,
        subpartition: u32,
        sequence: i32,
    ) -> Result<NetworkAction> {
        match self.inject(&format!("send:{subpartition}"), &sequence.to_string()) {
            Ok(()) => Ok(NetworkAction::Pass),
            Err(err) if err.code() == ErrorCode::Network => Ok(NetworkAction::Drop),
            Err(err) => Err(err),
        }
    }

    fn before_receive(&self, channel: InputChannelInfo, sequence: i32) -> Result<NetworkAction> {
        let target = format!("recv:{}:{}", channel.gate_index, channel.channel_index);
        match self.inject(&target, &sequence.to_string()) {
            Ok(()) => Ok(NetworkAction::Pass),
            Err(err) if err.code() == ErrorCode::Serialization => Ok(NetworkAction::Duplicate),
            Err(err) if err.code() == ErrorCode::Network => Ok(NetworkAction::Drop),
            Err(err) => Err(err),
        }
    }
}

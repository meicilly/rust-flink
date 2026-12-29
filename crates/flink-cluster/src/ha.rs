//! Filesystem coordination for a standalone session cluster. The shared
//! filesystem must support advisory locks, atomic rename and durable fsync.
use crate::{JobGraphExecution, JobGraphLoader};
use flink_core::JobID;
use rh_common_config::Configuration;
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FsPath, LocalFileSystem};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::mpsc,
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::oneshot;

#[derive(Clone)]
pub(crate) struct FileSystemHa {
    dir: PathBuf,
    checkpoints: PathBuf,
    leader_id: String,
    ttl_ms: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Leader {
    leader_id: String,
    pid: u32,
    pub rpc_addr: SocketAddr,
    rest_addr: SocketAddr,
    pub session_id: String,
    updated_at_ms: u64,
    lease_ttl_ms: u64,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

impl Leader {
    fn fresh(&self) -> bool {
        if now_ms().saturating_sub(self.updated_at_ms) >= self.lease_ttl_ms {
            return false;
        }
        // A PID is meaningful only on this host. For routable remote
        // addresses rely on lease expiry, never on a local PID collision.
        #[cfg(target_os = "linux")]
        if (self.rpc_addr.ip().is_loopback() || self.rpc_addr.ip().is_unspecified())
            && Path::new("/proc/self/stat").exists()
        {
            match fs::read_to_string(format!("/proc/{}/stat", self.pid)) {
                Ok(stat) => {
                    // A killed child may still be waiting for its parent to reap it.
                    return !stat
                        .rsplit_once(") ")
                        .is_some_and(|(_, fields)| fields.starts_with('Z'));
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => return false,
                Err(_) => {}
            }
        }
        true
    }
}

pub(crate) fn local_dir(value: &str) -> Result<PathBuf> {
    let path = value
        .strip_prefix("file://")
        .filter(|s| s.starts_with('/'))
        .unwrap_or(value);
    if path.trim().is_empty() || path.contains("://") {
        return Err(RhError::new(
            ErrorCode::Config,
            format!("expected a local directory, got {value:?}"),
        ));
    }
    Ok(path.into())
}

pub(crate) fn checkpoint_dir(config: &Configuration) -> Result<Option<PathBuf>> {
    config
        .get_string(crate::CHECKPOINT_DIR_CONFIG_KEY)
        .or_else(|| config.get_string("state.checkpoints.dir"))
        .map(local_dir)
        .transpose()
}

fn write_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let bytes = serde_json::to_vec(value)
        .map_err(|e| RhError::new(ErrorCode::Serialization, e.to_string()))?;
    LocalFileSystem.atomic_write(&FsPath::new(path), &bytes)
}

fn remove(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => {
            #[cfg(unix)]
            File::open(path.parent().unwrap())?.sync_all()?;
            Ok(())
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

impl FileSystemHa {
    pub fn configured(config: &Configuration) -> Result<Option<Self>> {
        let dir = match config.get_string("high-availability.storageDir") {
            Some(dir) => local_dir(dir)?,
            None if config.get_string("high-availability.type") == Some("filesystem") => {
                ".flink-ha".into()
            }
            None => return Ok(None),
        };
        let ttl_ms = config
            .get_u64("high-availability.lease-ttl-ms")?
            .unwrap_or(2000);
        if ttl_ms == 0 {
            return Err(RhError::new(
                ErrorCode::Config,
                "high-availability.lease-ttl-ms must be positive",
            ));
        }
        let leader_id = config
            .get_string("high-availability.jobmanager-id")
            .map(str::to_owned)
            .unwrap_or_else(|| format!("jm-{}", std::process::id()));
        Ok(Some(Self {
            checkpoints: checkpoint_dir(config)?.unwrap_or_else(|| dir.join("checkpoints")),
            dir,
            ttl_ms,
            leader_id,
        }))
    }

    pub fn checkpoint_dir(&self) -> PathBuf {
        self.checkpoints.clone()
    }

    fn read(&self) -> Result<Option<Leader>> {
        let path = self.dir.join("leader.json");
        match fs::read(&path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
            Ok(bytes) => serde_json::from_slice(&bytes).map(Some).map_err(|e| {
                RhError::new(ErrorCode::Serialization, format!("{}: {e}", path.display()))
            }),
        }
    }

    pub fn leader(&self) -> Result<Option<Leader>> {
        Ok(self.read()?.filter(Leader::fresh))
    }

    // Never unlink leader.lock. All contenders must lock the same inode,
    // including after a crash. The kernel releases the lock on SIGKILL.
    fn lock(&self, wait: bool) -> Result<Option<File>> {
        let mut open = OpenOptions::new();
        open.create(true).truncate(false).read(true).write(true);
        let path = self.dir.join("leader.lock");
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            unsafe extern "C" {
                fn flock(fd: std::ffi::c_int, operation: std::ffi::c_int) -> std::ffi::c_int;
            }
            const LOCK_EX: i32 = 2;
            const LOCK_NB: i32 = 4;
            let file = open.open(path)?;
            let flags = if wait { LOCK_EX } else { LOCK_EX | LOCK_NB };
            loop {
                // SAFETY: file owns this descriptor until the guard is dropped.
                if unsafe { flock(file.as_raw_fd(), flags) } == 0 {
                    return Ok(Some(file));
                }
                let error = io::Error::last_os_error();
                match error.kind() {
                    io::ErrorKind::Interrupted => continue,
                    io::ErrorKind::WouldBlock if !wait => return Ok(None),
                    _ => return Err(error.into()),
                }
            }
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            loop {
                match open.share_mode(0).open(&path) {
                    Ok(file) => return Ok(Some(file)),
                    Err(error) if error.raw_os_error() == Some(32) => {
                        if !wait {
                            return Ok(None);
                        }
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        }
    }

    pub fn try_elect(&self) -> Result<Option<Election>> {
        fs::create_dir_all(self.dir.join("jobs"))?;
        let Some(lock) = self.lock(false)? else {
            return Ok(None);
        };
        if self.leader()?.is_some() {
            return Ok(None);
        }
        Ok(Some(Election {
            ha: self.clone(),
            _lock: lock,
        }))
    }
}

/// Keep the election serialized until both business listeners have bound.
pub(crate) struct Election {
    ha: FileSystemHa,
    _lock: File,
}

impl Election {
    pub fn publish(
        self,
        session_id: JobID,
        rpc_addr: SocketAddr,
        rest_addr: SocketAddr,
    ) -> Result<ActiveLease> {
        let leader = Leader {
            leader_id: self.ha.leader_id.clone(),
            pid: std::process::id(),
            rpc_addr,
            rest_addr,
            session_id: session_id.to_string(),
            updated_at_ms: now_ms(),
            lease_ttl_ms: self.ha.ttl_ms,
        };
        write_json(&self.ha.dir.join("leader.json"), &leader)?;
        let session = HaSession {
            ha: self.ha,
            id: leader.session_id,
        };
        let renewal = session.clone();
        let (stop, stopped) = mpsc::channel();
        let (failed, failure) = oneshot::channel();
        // A synchronous JVM snapshot can occupy the JM reactor for seconds.
        // Keep renewals independent of barrier and user function latency.
        let task = thread::Builder::new()
            .name("flink-ha-lease".into())
            .spawn(move || {
                let interval = Duration::from_millis(leader.lease_ttl_ms) / 4;
                while let Err(mpsc::RecvTimeoutError::Timeout) = stopped.recv_timeout(interval) {
                    if let Err(error) = renewal.renew() {
                        let _ = failed.send(error);
                        return;
                    }
                }
                if let Err(error) = renewal.release() {
                    tracing::warn!(%error, "Failed to release JobManager lease");
                }
            })?;
        Ok(ActiveLease {
            session,
            failure,
            stop,
            task: Some(task),
        })
    }
}

pub(crate) struct ActiveLease {
    pub session: HaSession,
    failure: oneshot::Receiver<RhError>,
    stop: mpsc::Sender<()>,
    task: Option<thread::JoinHandle<()>>,
}

impl ActiveLease {
    pub async fn lost(&mut self) -> Result<()> {
        Err((&mut self.failure)
            .await
            .unwrap_or_else(|_| RhError::new(ErrorCode::Fencing, "lease renewal stopped")))
    }
}

impl Drop for ActiveLease {
    fn drop(&mut self) {
        let _ = self.stop.send(());
        if let Some(task) = self.task.take() {
            let _ = task.join();
        }
    }
}

#[derive(Clone)]
pub(crate) struct HaSession {
    ha: FileSystemHa,
    id: String,
}

impl HaSession {
    /// Serialize the ownership check and publication against takeover. A
    /// resumed former leader must never overwrite its successor's files.
    pub fn fenced<T>(&self, publish: impl FnOnce() -> Result<T>) -> Result<T> {
        let _guard = self.owned_lease()?;
        publish()
    }

    fn owned_lease(&self) -> Result<(File, Leader)> {
        let lock = self.ha.lock(true)?.expect("blocking lock");
        let leader = self
            .ha
            .leader()?
            .filter(|l| l.session_id == self.id)
            .ok_or_else(|| RhError::new(ErrorCode::Fencing, "lost JobManager leadership"))?;
        Ok((lock, leader))
    }

    fn renew(&self) -> Result<()> {
        let (_lock, mut leader) = self.owned_lease()?;
        leader.updated_at_ms = now_ms();
        write_json(&self.ha.dir.join("leader.json"), &leader)
    }

    fn release(&self) -> Result<()> {
        let _lock = self.ha.lock(true)?;
        if self.ha.read()?.is_some_and(|l| l.session_id == self.id) {
            remove(&self.ha.dir.join("leader.json"))?;
        }
        Ok(())
    }

    fn job_path(&self, id: JobID) -> PathBuf {
        self.ha.dir.join("jobs").join(format!("{id}.json"))
    }

    pub fn save(&self, plan: &JobGraphExecution) -> Result<()> {
        let path = self.job_path(plan.graph.job_id);
        let graph = plan.serialized()?;
        self.fenced(|| {
            if path.try_exists()? {
                return Err(RhError::new(
                    ErrorCode::State,
                    "job already persisted for recovery",
                ));
            }
            write_json(&path, &graph)
        })
    }

    pub fn remove(&self, id: JobID) -> Result<()> {
        self.fenced(|| remove(&self.job_path(id)))
    }

    pub fn jobs(&self) -> Result<Vec<PathBuf>> {
        let mut files = Vec::new();
        for entry in fs::read_dir(self.ha.dir.join("jobs"))? {
            let entry = entry?;
            let path = entry.path();
            if entry.file_type()?.is_file() && path.extension().is_some_and(|ext| ext == "json") {
                files.push(path);
            }
        }
        files.sort();
        Ok(files)
    }

    pub fn load(&self, path: &Path) -> Result<crate::SerializedJobGraph> {
        let mut graph = JobGraphLoader::from_file(path)?;
        let id = graph
            .job_id
            .filter(|id| path == self.job_path(*id))
            .ok_or_else(|| {
                RhError::new(ErrorCode::Config, "HA job ID does not match its file name")
            })?;
        // A job started from a savepoint can have newer recovery checkpoints.
        // Once one exists the original savepoint may already have been disposed.
        if graph.restore_savepoint_path.is_some()
            && self.fenced(|| {
                let store = crate::standalone::open_store(Some(&self.ha.checkpoints), id)?;
                Ok(store.latest_checkpoint().is_some())
            })?
        {
            graph.restore_savepoint_path = None;
        }
        Ok(graph)
    }
}

impl FileSystemHa {
    pub async fn wait_for_leader(&self) -> Leader {
        loop {
            match self.leader() {
                Ok(Some(leader)) => return leader,
                Ok(None) => {}
                Err(error) => tracing::warn!(%error, "Waiting for JobManager lease"),
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }

    pub async fn wait_for_change(&self, session: &str) {
        loop {
            tokio::time::sleep(Duration::from_millis(300)).await;
            match self.leader() {
                Ok(Some(leader)) if leader.session_id == session => {}
                Ok(_) => return,
                Err(error) => tracing::warn!(%error, "Cannot read JobManager lease"),
            }
        }
    }
}

#[cfg(test)]
mod tests;

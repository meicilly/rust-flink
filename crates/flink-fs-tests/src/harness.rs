//! Reusable filesystem conformance runners, temporary directories, and fault wrappers.
//!
//! All [`FileSystem`] calls inside the async runners execute on Tokio's blocking pool
//! (`tokio::task::spawn_blocking`) so synchronous remote clients never deadlock an
//! in-process loopback mock server running on a single-threaded Tokio runtime.

use flink_filesystems::{FileStatus, FileSystem, Path, WriteMode};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::FsPath;
use std::{
    collections::VecDeque,
    fs,
    future::Future,
    path::{Path as NativePath, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Barrier;
use WriteMode::{NoOverwrite, Overwrite};

/// Default concurrency used by [`run_all_conformance_suites`].
pub const DEFAULT_CONCURRENCY: usize = 8;

/// Isolated temporary directory that deletes itself recursively on [`Drop`].
#[derive(Debug)]
pub struct ScopedTempDir {
    path: PathBuf,
    persist: bool,
}

impl ScopedTempDir {
    /// Create a new temporary directory with the default prefix.
    pub fn new() -> Result<Self> {
        Self::with_prefix("flink-fs-tests")
    }

    /// Create a new temporary directory under `std::env::temp_dir()` using `prefix`.
    pub fn with_prefix(prefix: &str) -> Result<Self> {
        Self::create_in(&std::env::temp_dir(), prefix)
    }

    /// Create a scoped directory inside a caller-owned scratch directory.
    pub fn new_in(parent: impl AsRef<NativePath>) -> Result<Self> {
        Self::create_in(parent.as_ref(), ".flink-fs-tests")
    }

    fn create_in(parent: &NativePath, prefix: &str) -> Result<Self> {
        if NativePath::new(prefix).file_name() != Some(prefix.as_ref()) {
            return Err(RhError::new(
                ErrorCode::Config,
                "expected a single directory name",
            ));
        }
        let path = parent.join(unique_name(prefix));
        // Exclusive creation ensures Drop never removes an existing directory.
        fs::create_dir(&path)?;
        Ok(Self {
            path,
            persist: false,
        })
    }

    /// Native filesystem path of this directory.
    pub fn path(&self) -> &NativePath {
        &self.path
    }

    /// Join a relative native path beneath this directory.
    pub fn join(&self, rel: impl AsRef<NativePath>) -> PathBuf {
        self.path.join(rel)
    }

    /// Canonical `file://` URI string for this directory.
    pub fn file_uri(&self) -> String {
        #[cfg(windows)]
        {
            format!(
                "file:///{}",
                self.path.display().to_string().replace('\\', "/")
            )
        }
        #[cfg(not(windows))]
        {
            format!("file://{}", self.path.display())
        }
    }

    /// Convert this directory into a [`flink_filesystems::Path`].
    pub fn root_path(&self) -> Result<Path> {
        Path::parse(&self.file_uri())
    }

    /// Convert this directory into a [`rh_common_fs::FsPath`].
    pub fn fs_path(&self) -> FsPath {
        FsPath::new(&self.path)
    }

    /// Disarm automatic cleanup and return the directory path.
    pub fn persist(mut self) -> PathBuf {
        self.persist = true;
        self.path.clone()
    }
}

impl Drop for ScopedTempDir {
    fn drop(&mut self) {
        if !self.persist {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

/// Logical [`FileSystem`] operation matched by [`FsFaultController`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FsOperation {
    Exists,
    Stat,
    Read,
    Write,
    WriteAtomic,
    RenameAtomic,
    Delete,
    Mkdirs,
    ListStatus,
}

#[derive(Debug, Clone)]
struct InjectedFsFault {
    op: Option<FsOperation>,
    code: ErrorCode,
    message: String,
}

/// Thread-safe FIFO fault queue for [`FaultInjectingFileSystem`].
#[derive(Debug, Clone, Default)]
pub struct FsFaultController {
    queue: Arc<Mutex<VecDeque<InjectedFsFault>>>,
}

impl FsFaultController {
    /// Create an empty controller.
    pub fn new() -> Self {
        Self::default()
    }

    /// Enqueue `count` transient failures for a specific operation.
    pub fn fail_next(
        &self,
        op: FsOperation,
        count: usize,
        code: ErrorCode,
        message: impl Into<String>,
    ) {
        let message = message.into();
        let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        for _ in 0..count {
            queue.push_back(InjectedFsFault {
                op: Some(op),
                code,
                message: message.clone(),
            });
        }
    }

    /// Enqueue `count` failures matching any operation.
    pub fn fail_any(&self, count: usize, code: ErrorCode, message: impl Into<String>) {
        let message = message.into();
        let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        for _ in 0..count {
            queue.push_back(InjectedFsFault {
                op: None,
                code,
                message: message.clone(),
            });
        }
    }

    /// Clear all queued faults.
    pub fn clear(&self) {
        self.queue.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    /// Number of remaining queued faults.
    pub fn remaining(&self) -> usize {
        self.queue.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    fn take(&self, op: FsOperation) -> Option<RhError> {
        let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        let pos = queue
            .iter()
            .position(|entry| entry.op.is_none() || entry.op == Some(op))?;
        let fault = queue.remove(pos)?;
        Some(RhError::new(fault.code, fault.message))
    }
}

/// [`FileSystem`] wrapper that injects deterministic transient faults.
pub struct FaultInjectingFileSystem {
    inner: Arc<dyn FileSystem>,
    faults: FsFaultController,
}

impl FaultInjectingFileSystem {
    /// Wrap a concrete [`FileSystem`] implementation.
    pub fn new<F: FileSystem + 'static>(inner: Arc<F>) -> Self {
        Self::from_arc(inner)
    }

    /// Wrap a type-erased [`FileSystem`] handle.
    pub fn from_arc(inner: Arc<dyn FileSystem>) -> Self {
        Self {
            inner,
            faults: FsFaultController::new(),
        }
    }

    /// Access the fault controller for this wrapper.
    pub fn faults(&self) -> FsFaultController {
        self.faults.clone()
    }

    fn check(&self, op: FsOperation) -> Result<()> {
        if let Some(err) = self.faults.take(op) {
            return Err(err);
        }
        Ok(())
    }
}

impl FileSystem for FaultInjectingFileSystem {
    fn scheme(&self) -> &str {
        self.inner.scheme()
    }

    fn exists(&self, path: &Path) -> Result<bool> {
        self.check(FsOperation::Exists)?;
        self.inner.exists(path)
    }

    fn stat(&self, path: &Path) -> Result<FileStatus> {
        self.check(FsOperation::Stat)?;
        self.inner.stat(path)
    }

    fn read(&self, path: &Path) -> Result<Vec<u8>> {
        self.check(FsOperation::Read)?;
        self.inner.read(path)
    }

    fn write(&self, path: &Path, data: &[u8], mode: WriteMode) -> Result<()> {
        self.check(FsOperation::Write)?;
        self.inner.write(path, data, mode)
    }

    fn write_atomic(&self, path: &Path, data: &[u8], mode: WriteMode) -> Result<()> {
        self.check(FsOperation::WriteAtomic)?;
        self.inner.write_atomic(path, data, mode)
    }

    fn rename_atomic(&self, src: &Path, dst: &Path, mode: WriteMode) -> Result<()> {
        self.check(FsOperation::RenameAtomic)?;
        self.inner.rename_atomic(src, dst, mode)
    }

    fn delete(&self, path: &Path, recursive: bool) -> Result<()> {
        self.check(FsOperation::Delete)?;
        self.inner.delete(path, recursive)
    }

    fn mkdirs(&self, path: &Path) -> Result<()> {
        self.check(FsOperation::Mkdirs)?;
        self.inner.mkdirs(path)
    }

    fn list_status(&self, path: &Path) -> Result<Vec<FileStatus>> {
        self.check(FsOperation::ListStatus)?;
        self.inner.list_status(path)
    }
}

/// Retry an async operation when it fails with a transient [`ErrorCode::Network`] or
/// [`ErrorCode::Io`] error, up to `max_attempts` total attempts.
pub async fn retry_transient<T, Fut, Op>(
    max_attempts: usize,
    delay: Duration,
    mut op: Op,
) -> Result<T>
where
    Op: FnMut(usize) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let mut attempt = 1;
    loop {
        match op(attempt).await {
            Err(err)
                if attempt < max_attempts
                    && matches!(err.code, ErrorCode::Network | ErrorCode::Io) =>
            {
                attempt += 1;
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
            }
            outcome => return outcome,
        }
    }
}

fn is_object_store(scheme: &str) -> bool {
    matches!(scheme, "s3" | "s3a" | "oss")
}

// Object clients distinguish deletion of a directory marker from deletion of a key.
fn directory(fs: &(impl FileSystem + ?Sized), path: &Path) -> Result<Path> {
    if is_object_store(fs.scheme()) {
        Path::parse(&format!("{path}/"))
    } else {
        Ok(path.clone())
    }
}

fn unique_name(label: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{label}-{}-{nanos}-{id}", std::process::id())
}

fn payload(index: usize, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| ((i.wrapping_mul(31) ^ (i >> 3)) as u8).wrapping_add(index as u8))
        .collect()
}

fn task_error(err: tokio::task::JoinError) -> RhError {
    RhError::new(
        ErrorCode::Internal,
        format!("filesystem task failed: {err}"),
    )
}

async fn blocking<F, T>(fs: &Arc<F>, op: impl FnOnce(&F) -> Result<T> + Send + 'static) -> Result<T>
where
    F: FileSystem + ?Sized + 'static,
    T: Send + 'static,
{
    let fs = Arc::clone(fs);
    tokio::task::spawn_blocking(move || op(&fs))
        .await
        .map_err(task_error)?
}

async fn in_directory<F: FileSystem + ?Sized + 'static>(
    fs: Arc<F>,
    root: &Path,
    label: &str,
    checks: impl FnOnce(&F, &Path) -> Result<()> + Send + 'static,
) -> Result<()> {
    let dir = root.join(&unique_name(label))?;
    blocking(&fs, move |fs| {
        fs.mkdirs(&dir)?;
        let result = checks(fs, &dir);
        result.and(fs.delete(&dir, true))
    })
    .await
}

// A broken connection or worker failure must never count as an expected conflict.
#[track_caller]
fn expect_io<T>(result: Result<T>) -> Result<()> {
    match result {
        Err(err) if err.code == ErrorCode::Io => Ok(()),
        Err(err) => Err(err),
        Ok(_) => Err(RhError::new(
            ErrorCode::Internal,
            format!(
                "expected an I/O failure at {}",
                std::panic::Location::caller()
            ),
        )),
    }
}

/// Check whole-file writes, immediate visibility, status/list consistency and deletion boundaries.
pub async fn run_consistency_suite<F: FileSystem + ?Sized + 'static>(
    fs: Arc<F>,
    root: &Path,
) -> Result<()> {
    in_directory(fs, root, "consistency", |fs, dir| {
        let tree = dir.join("tree")?;
        let branch = tree.join("a")?;
        let empty_dir = branch.join("sub")?;
        fs.mkdirs(&empty_dir)?;
        fs.mkdirs(&empty_dir)?;
        for path in [&tree, &branch, &empty_dir] {
            let status = fs.stat(path)?;
            assert!(
                fs.exists(path)? && status.is_dir && status.len == 0,
                "{path}"
            );
            assert_eq!(&status.path, path);
        }
        assert!(fs.list_status(&empty_dir)?.is_empty());

        let file = tree.join("b +& data.bin")?;
        let data = b"\0\xffflink\x7f\x80";
        assert!(!fs.exists(&file)?);
        fs.write(&file, data, NoOverwrite)?;
        assert!(fs.exists(&file)?);
        assert_eq!(fs.read(&file)?, data);
        let status = fs.stat(&file)?;
        assert_eq!(status.path, file);
        assert!(!status.is_dir && status.modified_time_ms > 0);
        assert_eq!(status.len, data.len() as u64);
        expect_io(fs.write(&file, b"conflict", NoOverwrite))?;
        assert_eq!(fs.read(&file)?, data);
        fs.write(&file, b"new", Overwrite)?;
        assert_eq!(fs.read(&file)?, b"new");
        assert_eq!(fs.stat(&file)?.len, 3);

        let empty = tree.join("empty.bin")?;
        fs.write(&empty, &[], NoOverwrite)?;
        assert!(fs.read(&empty)?.is_empty());
        let empty_status = fs.stat(&empty)?;
        assert!(!empty_status.is_dir && empty_status.len == 0);
        assert_eq!(fs.list_status(&empty)?, [empty_status]);

        let atomic = tree.join("atomic.bin")?;
        fs.write_atomic(&atomic, b"first", NoOverwrite)?;
        assert_eq!(fs.read(&atomic)?, b"first");
        expect_io(fs.write_atomic(&atomic, b"conflict", NoOverwrite))?;
        assert_eq!(fs.read(&atomic)?, b"first");
        fs.write_atomic(&atomic, data, Overwrite)?;
        assert_eq!(fs.read(&atomic)?, data);
        assert_eq!(fs.stat(&atomic)?.len, data.len() as u64);

        // A shared textual prefix must not extend the scope of listing or deletion.
        let sibling = dir.join("tree-sibling")?;
        fs.write(&sibling, b"keep", NoOverwrite)?;
        let deep = branch.join("implicit/child")?;
        fs.write(&deep, data, NoOverwrite)?;
        assert!(fs.stat(&branch.join("implicit")?)?.is_dir);
        assert_eq!(
            fs.list_status(&tree)?,
            [
                fs.stat(&branch)?,
                fs.stat(&atomic)?,
                fs.stat(&file)?,
                fs.stat(&empty)?
            ]
        );

        fs.delete(&empty, false)?;
        assert!(!fs.exists(&empty)?);
        expect_io(fs.delete(&directory(fs, &tree)?, false))?;
        assert_eq!(fs.read(&deep)?, data);
        assert_eq!(fs.read(&file)?, b"new");
        fs.delete(&directory(fs, &empty_dir)?, false)?;
        assert!(!fs.exists(&empty_dir)?);
        fs.delete(&tree, true)?;
        for path in [&tree, &branch, &deep, &file, &atomic] {
            assert!(!fs.exists(path)?, "recursive delete left {path}");
        }
        assert_eq!(fs.read(&sibling)?, b"keep");
        assert_eq!(fs.list_status(dir)?, [fs.stat(&sibling)?]);
        Ok(())
    })
    .await
}

/// Check publication and failure isolation for files, and subtree moves where supported.
pub async fn run_atomic_rename_suite<F: FileSystem + ?Sized + 'static>(
    fs: Arc<F>,
    root: &Path,
) -> Result<()> {
    in_directory(fs, root, "rename", |fs, dir| {
        let src = dir.join("source +&.bin")?;
        let dst = dir.join("target.bin")?;
        let original = payload(1, 2048);
        let replacement = payload(2, 1025);
        fs.write(&src, &original, NoOverwrite)?;
        fs.rename_atomic(&src, &dst, NoOverwrite)?;
        assert!(!fs.exists(&src)?);
        assert_eq!(fs.read(&dst)?, original);

        fs.write(&src, &replacement, NoOverwrite)?;
        expect_io(fs.rename_atomic(&src, &dst, NoOverwrite))?;
        assert_eq!(fs.read(&src)?, replacement);
        assert_eq!(fs.read(&dst)?, original);
        fs.rename_atomic(&src, &dst, Overwrite)?;
        assert!(!fs.exists(&src)?);
        assert_eq!(fs.read(&dst)?, replacement);
        let absent = dir.join("absent")?;
        for mode in [NoOverwrite, Overwrite] {
            expect_io(fs.rename_atomic(&src, &dst, mode))?;
            expect_io(fs.rename_atomic(&src, &absent, mode))?;
            assert_eq!(fs.read(&dst)?, replacement);
            assert!(!fs.exists(&absent)?);
        }

        let from = dir.join("from")?;
        let to = dir.join("to")?;
        let child = from.join("deep/part")?;
        fs.write(&child, &original, NoOverwrite)?;
        if is_object_store(fs.scheme()) {
            // Prefixes have no atomic CopyObject operation. Neither spelling may
            // turn a directory rename into an empty file or drop its descendants.
            expect_io(fs.rename_atomic(&from, &to, NoOverwrite))?;
            expect_io(fs.rename_atomic(&directory(fs, &from)?, &directory(fs, &to)?, Overwrite))?;
            assert_eq!(fs.read(&child)?, original);
            assert!(!fs.exists(&to)?);
        } else {
            expect_io(fs.rename_atomic(&from, &from.join("deep/cycle")?, Overwrite))?;
            assert_eq!(fs.read(&child)?, original);
            fs.rename_atomic(&from, &to, NoOverwrite)?;
            assert!(!fs.exists(&from)? && !fs.exists(&child)?);
            assert!(fs.stat(&to)?.is_dir);
            let moved = to.join("deep/part")?;
            assert_eq!(fs.read(&moved)?, original);
            fs.mkdirs(&from)?;
            expect_io(fs.rename_atomic(&from, &to, Overwrite))?;
            assert!(fs.stat(&from)?.is_dir);
            assert_eq!(fs.read(&moved)?, original);
        }
        Ok(())
    })
    .await
}

// Keep the barrier on the async side so a large group cannot exhaust the
// blocking pool waiting for its last participant. Drain all jobs before cleanup.
async fn parallel<F, T>(
    fs: &Arc<F>,
    dir: &Path,
    count: usize,
    task: impl Fn(&F, &Path, usize) -> Result<T> + Send + Sync + 'static,
) -> Result<Vec<T>>
where
    F: FileSystem + ?Sized + 'static,
    T: Send + 'static,
{
    let barrier = Arc::new(Barrier::new(count));
    let task = Arc::new(task);
    let mut jobs = Vec::with_capacity(count);
    for i in 0..count {
        let (fs, dir) = (Arc::clone(fs), dir.clone());
        let (barrier, task) = (Arc::clone(&barrier), Arc::clone(&task));
        jobs.push(tokio::spawn(async move {
            barrier.wait().await;
            blocking(&fs, move |fs| task(fs, &dir, i)).await
        }));
    }
    let mut results = Vec::with_capacity(count);
    for job in jobs {
        results.push(job.await.map_err(task_error).and_then(|outcome| outcome));
    }
    results.into_iter().collect()
}

fn won_race(result: Result<()>) -> Result<bool> {
    match result {
        Ok(()) => Ok(true),
        Err(err) if err.code == ErrorCode::Io => Ok(false),
        Err(err) => Err(err),
    }
}

async fn concurrent_checks<F: FileSystem + ?Sized + 'static>(
    fs: &Arc<F>,
    dir: &Path,
    n: usize,
) -> Result<()> {
    let worker = |dir: &Path, i| dir.join(&format!("worker-{i}"));
    parallel(fs, dir, n, move |fs, dir, i| {
        let path = worker(dir, i)?;
        let data = payload(i, 4096 + i);
        if i % 2 == 0 {
            fs.write(&path, &data, NoOverwrite)?;
        } else {
            fs.write_atomic(&path, &data, NoOverwrite)?;
        }
        assert!(fs.read(&path)? == data, "initial contents of {path}");
        Ok(())
    })
    .await?;

    // Readers run in the same group as the replacing writers. Neither an
    // absent destination nor a mixture of the two versions is a valid read.
    parallel(fs, dir, 2 * n, move |fs, dir, job| {
        let i = job / 2;
        let path = worker(dir, i)?;
        let new = payload(i + 1, 8193 + i);
        if job % 2 == 0 {
            fs.write_atomic(&path, &new, Overwrite)?;
        } else {
            let old = payload(i, 4096 + i);
            for _ in 0..3 {
                let observed = fs.read(&path)?;
                assert!(observed == old || observed == new, "partial read of {path}");
            }
        }
        Ok(())
    })
    .await?;
    parallel(fs, dir, n, move |fs, dir, i| {
        let path = worker(dir, i)?;
        assert!(
            fs.read(&path)? == payload(i + 1, 8193 + i),
            "final contents of {path}"
        );
        Ok(())
    })
    .await?;

    let outcomes = parallel(fs, dir, n, |fs, dir, i| {
        won_race(fs.write_atomic(&dir.join("winner")?, &payload(i, 1024 + i), NoOverwrite))
    })
    .await?;
    let winners: Vec<_> = outcomes
        .iter()
        .enumerate()
        .filter_map(|(i, &won)| won.then_some(i))
        .collect();
    assert_eq!(winners.len(), 1, "exclusive create winners: {winners:?}");
    let winner = winners[0];
    let root = dir.clone();
    blocking(fs, move |fs| {
        assert!(fs.read(&root.join("winner")?)? == payload(winner, 1024 + winner));
        assert_eq!(fs.list_status(&root)?.len(), n + 1, "staging files leaked");
        for i in 0..n {
            fs.write(
                &root.join(&format!("src-{i}"))?,
                &payload(i, 2051),
                NoOverwrite,
            )?;
            fs.write(
                &root.join(&format!("dst-{i}"))?,
                &payload(i, 513),
                NoOverwrite,
            )?;
        }
        Ok(())
    })
    .await?;

    // A pre-existing destination guarantees the racing reader must get real
    // bytes even when deletion wins and the source disappears immediately.
    let results = parallel(fs, dir, 3 * n, |fs, dir, job| {
        let i = job / 3;
        let src = dir.join(&format!("src-{i}"))?;
        let dst = dir.join(&format!("dst-{i}"))?;
        match job % 3 {
            0 => won_race(fs.rename_atomic(&src, &dst, Overwrite)),
            1 => won_race(fs.delete(&src, false)),
            _ => {
                let bytes = fs.read(&dst)?;
                assert!(
                    bytes == payload(i, 513) || bytes == payload(i, 2051),
                    "torn read of {dst}"
                );
                Ok(true)
            }
        }
    })
    .await?;

    let root = dir.clone();
    blocking(fs, move |fs| {
        for (i, group) in results.chunks_exact(3).enumerate() {
            let (renamed, deleted) = (group[0], group[1]);
            if is_object_store(fs.scheme()) {
                // DELETE is idempotent, including after a successful copy.
                assert!(deleted);
            } else {
                assert_ne!(renamed, deleted, "expected one winner for source {i}");
            }
            assert!(!fs.exists(&root.join(&format!("src-{i}"))?)?);
            let dst = root.join(&format!("dst-{i}"))?;
            let expected = payload(i, if renamed { 2051 } else { 513 });
            assert!(
                fs.read(&dst)? == expected,
                "incorrect race outcome for {dst}"
            );
        }
        assert_eq!(fs.list_status(&root)?.len(), 2 * n + 1);
        Ok(())
    })
    .await
}

/// Run distinct writers, simultaneous replacement and reads, exclusive creates,
/// and rename/delete/read races with at least two workers.
pub async fn run_concurrent_write_suite<F: FileSystem + ?Sized + 'static>(
    fs: Arc<F>,
    root: &Path,
    concurrency: usize,
) -> Result<()> {
    let dir = root.join(&unique_name("concurrent"))?;
    let setup = dir.clone();
    blocking(&fs, move |fs| fs.mkdirs(&setup)).await?;
    let outcome = concurrent_checks(&fs, &dir, concurrency.max(2)).await;
    outcome.and(blocking(&fs, move |fs| fs.delete(&dir, true)).await)
}

/// Check missing paths, failed publication, staging cleanup and subsequent reuse.
pub async fn run_error_recovery_suite<F: FileSystem + ?Sized + 'static>(
    fs: Arc<F>,
    root: &Path,
) -> Result<()> {
    in_directory(fs, root, "recovery", |fs, dir| {
        let missing = dir.join("missing/part")?;
        assert!(!fs.exists(&missing)?);
        expect_io(fs.read(&missing))?;
        expect_io(fs.stat(&missing))?;
        expect_io(fs.list_status(&missing))?;

        let committed = dir.join("committed")?;
        fs.write(&committed, b"durable", NoOverwrite)?;
        if is_object_store(fs.scheme()) {
            // Copying to a new prefix creates the implicit directory.
            fs.rename_atomic(&committed, &missing, NoOverwrite)?;
            assert!(fs.stat(&dir.join("missing")?)?.is_dir);
            assert_eq!(fs.read(&missing)?, b"durable");
            fs.rename_atomic(&missing, &committed, NoOverwrite)?;
        } else {
            expect_io(fs.rename_atomic(&committed, &missing, Overwrite))?;
            assert!(!fs.exists(&missing)?);
            assert_eq!(fs.read(&committed)?, b"durable");
            expect_io(fs.write(&committed.join("child")?, b"bad", NoOverwrite))?;
        }
        expect_io(fs.write_atomic(&committed, b"conflict", NoOverwrite))?;
        assert_eq!(fs.read(&committed)?, b"durable");
        assert_eq!(fs.list_status(dir)?, [fs.stat(&committed)?]);

        fs.write_atomic(&committed, b"recovered", Overwrite)?;
        assert_eq!(fs.read(&committed)?, b"recovered");
        assert_eq!(fs.list_status(dir)?, [fs.stat(&committed)?]);
        fs.write(&missing, b"parents created", NoOverwrite)?;
        assert_eq!(fs.read(&missing)?, b"parents created");
        Ok(())
    })
    .await
}

/// Run all four suites in independent subdirectories of the same root.
pub async fn run_all_conformance_suites<F: FileSystem + ?Sized + 'static>(
    fs: Arc<F>,
    root: &Path,
) -> Result<()> {
    run_consistency_suite(Arc::clone(&fs), root).await?;
    run_atomic_rename_suite(Arc::clone(&fs), root).await?;
    run_concurrent_write_suite(Arc::clone(&fs), root, DEFAULT_CONCURRENCY).await?;
    run_error_recovery_suite(fs, root).await
}

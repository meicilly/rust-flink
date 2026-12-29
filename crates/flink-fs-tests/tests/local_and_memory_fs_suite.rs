use flink_filesystems::{
    FileSystem, FileSystemRegistry, LocalFileSystem, MemoryFileSystem, Path, WriteMode::NoOverwrite,
};
use flink_fs_tests::{
    harness::{retry_transient, FaultInjectingFileSystem, FsOperation},
    run_atomic_rename_suite, run_concurrent_write_suite, run_consistency_suite,
    run_error_recovery_suite, ScopedTempDir, DEFAULT_CONCURRENCY,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem as _, LocalFileSystem as LocalStreams};
use std::{fs, sync::Arc, time::Duration};

fn scratch() -> Result<ScopedTempDir> {
    ScopedTempDir::new_in(env!("CARGO_MANIFEST_DIR"))
}

#[tokio::test]
async fn local_consistency() -> Result<()> {
    let dir = scratch()?;
    run_consistency_suite(Arc::new(LocalFileSystem), &dir.root_path()?).await
}

#[tokio::test]
async fn local_atomic_rename() -> Result<()> {
    let dir = scratch()?;
    run_atomic_rename_suite(Arc::new(LocalFileSystem), &dir.root_path()?).await
}

#[tokio::test]
async fn local_concurrent_writes() -> Result<()> {
    let dir = scratch()?;
    run_concurrent_write_suite(
        Arc::new(LocalFileSystem),
        &dir.root_path()?,
        DEFAULT_CONCURRENCY,
    )
    .await
}

#[tokio::test]
async fn local_error_recovery() -> Result<()> {
    let dir = scratch()?;
    run_error_recovery_suite(Arc::new(LocalFileSystem), &dir.root_path()?).await
}

fn memory() -> Arc<MemoryFileSystem> {
    Arc::new(MemoryFileSystem::default())
}

#[tokio::test]
async fn memory_consistency() -> Result<()> {
    run_consistency_suite(memory(), &Path::parse("mem://job/root")?).await
}

#[tokio::test]
async fn memory_atomic_rename() -> Result<()> {
    run_atomic_rename_suite(memory(), &Path::parse("mem://job/root")?).await
}

#[tokio::test]
async fn memory_concurrent_writes() -> Result<()> {
    run_concurrent_write_suite(
        memory(),
        &Path::parse("mem://job/root")?,
        DEFAULT_CONCURRENCY,
    )
    .await
}

#[tokio::test]
async fn memory_error_recovery() -> Result<()> {
    run_error_recovery_suite(memory(), &Path::parse("mem://job/root")?).await
}

#[test]
fn registry_routes_local_uris_and_isolates_memory_namespaces() -> Result<()> {
    let registry = FileSystemRegistry::with_defaults();
    let dir = scratch()?;
    let (local, file) = registry.resolve(&format!("{}/state", dir.file_uri()))?;
    assert_eq!(local.scheme(), "file");
    local.write_atomic(&file, b"disk", NoOverwrite)?;
    let (bare, path) = registry.resolve(&dir.join("state").to_string_lossy())?;
    assert_eq!(bare.read(&path)?, b"disk");

    let (mem, key) = registry.resolve("MEM://job/state")?;
    assert_eq!(mem.scheme(), "mem");
    mem.write(&key, b"ram", NoOverwrite)?;
    assert_eq!(registry.get_for_uri("mem://job/")?.read(&key)?, b"ram");
    assert!(!mem.exists(&Path::parse("mem://another/state")?)?);
    assert!(!FileSystemRegistry::new()
        .get_for_uri("mem://job/")?
        .exists(&key)?);
    assert_eq!(local.read(&key).unwrap_err().code, ErrorCode::Config);
    assert_eq!(mem.read(&file).unwrap_err().code, ErrorCode::Config);
    assert!(registry.resolve("s3://bucket/unregistered").is_err());
    assert!(registry.resolve("file://remote-host/path").is_err());
    Ok(())
}

#[test]
fn scoped_directories_remove_only_their_own_tree() -> Result<()> {
    let parent = scratch()?;
    let child = ScopedTempDir::new_in(parent.path())?;
    let path = child.path().to_owned();
    fs::create_dir(child.join("nested"))?;
    fs::write(child.join("nested/file"), b"data")?;
    fs::write(parent.join("keep"), b"outside")?;
    drop(child);
    assert!(!path.try_exists()?);
    assert_eq!(fs::read(parent.join("keep"))?, b"outside");
    Ok(())
}

#[test]
fn local_partial_stream_failure_cleans_staging_and_preserves_committed_bytes() -> Result<()> {
    let dir = scratch()?;
    let dest = dir.fs_path().join("state");
    assert!(LocalStreams
        .create(&dir.fs_path().join("absent/part"), false)
        .is_err());
    for existing in [false, true] {
        if existing {
            LocalStreams.atomic_write(&dest, b"previous")?;
        }
        let err = LocalStreams
            .write_atomically(&dest, |writer| {
                writer.write_all(b"partial\0\xff")?;
                writer.sync()?;
                assert_eq!(writer.position()?, 9);
                assert_eq!(fs::read_dir(dir.path())?.count(), usize::from(existing) + 1);
                Err(RhError::new(
                    ErrorCode::Cancelled,
                    "interrupted before commit",
                ))
            })
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Cancelled);
        assert_eq!(fs::read_dir(dir.path())?.count(), usize::from(existing));
        assert_eq!(LocalStreams.exists(&dest)?, existing);
        if existing {
            assert_eq!(fs::read(dest.as_path())?, b"previous");
        }
    }
    LocalStreams.atomic_write(&dest, b"complete\0\xff")?;
    assert_eq!(
        LocalFileSystem.read(&dir.root_path()?.join("state")?)?,
        b"complete\0\xff"
    );
    Ok(())
}

#[tokio::test]
async fn memory_retries_transient_writes_but_stops_on_configuration_errors() -> Result<()> {
    let fs = FaultInjectingFileSystem::new(memory());
    let path = Path::parse("mem://job/retry")?;
    let faults = fs.faults();
    faults.fail_next(
        FsOperation::WriteAtomic,
        2,
        ErrorCode::Network,
        "interrupted",
    );
    let mut attempts = 0;
    retry_transient(3, Duration::ZERO, |attempt| {
        attempts = attempt;
        std::future::ready(fs.write_atomic(&path, b"complete", NoOverwrite))
    })
    .await?;
    assert_eq!(attempts, 3);
    assert_eq!(fs.read(&path)?, b"complete");
    faults.fail_next(FsOperation::Read, 1, ErrorCode::Config, "bad credential");
    let error = retry_transient(3, Duration::ZERO, |_| std::future::ready(fs.read(&path)))
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Config);
    assert_eq!(faults.remaining(), 0);
    assert_eq!(fs.read(&path)?, b"complete");
    Ok(())
}

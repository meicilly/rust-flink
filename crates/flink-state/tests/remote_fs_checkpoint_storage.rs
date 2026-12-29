mod support;

use flink_core::{state::v1, IntSerializer, JobID, OperatorID, SubtaskIndex};
use flink_filesystems::{
    FileStatus, FileSystem, FileSystemFactory, FileSystemRegistry, MemoryFileSystem, Path,
    WriteMode,
};
use flink_state::{
    decode_checkpoint_metadata_with_type, BarrierOptions, CheckpointBarrier,
    CheckpointStorageAccess, CheckpointStorageLocation, CheckpointStreamFactory, CheckpointType,
    CheckpointedStateScope::{self, Exclusive, Shared},
    CompletedCheckpointPayload, DefaultOperatorStateBackend, FsCheckpointStorage,
    FsStateOutputStream, OperatorStateBackend, OperatorStateHandle, OperatorSubtaskState,
    SnapshotResult, SnapshotStrategy, StreamStateHandle,
};
use rh_common_error::{ErrorCode, Result};
use rh_common_fs::{FsDataOutputStream, FsPath, LocalFileSystem};
use std::{
    io::Write,
    sync::{Arc, Mutex},
};
use support::Directory;

const OP: OperatorID = OperatorID::from_bytes([1; 16]);
const SUBTASK: SubtaskIndex = SubtaskIndex(0);

fn uri(path: &FsPath) -> &str {
    path.as_path().to_str().unwrap()
}

fn file(handle: &StreamStateHandle) -> &str {
    let StreamStateHandle::File { path, .. } = handle else {
        panic!("expected a file handle")
    };
    uri(path)
}

fn state(
    factory: &dyn CheckpointStreamFactory,
    scope: CheckpointedStateScope,
    data: &[u8],
) -> Result<StreamStateHandle> {
    let mut stream = factory.create_checkpoint_state_output_stream(scope)?;
    stream.write_all(data)?;
    Ok(stream.close_and_get_handle()?.unwrap())
}

fn payload(id: u64, handles: Vec<OperatorStateHandle>) -> CompletedCheckpointPayload {
    let state = OperatorSubtaskState {
        managed_operator_state: handles,
        ..Default::default()
    };
    CompletedCheckpointPayload {
        job_id: JobID::from_bytes([2; 16]),
        checkpoint_id: id,
        timestamp: 10,
        completion_timestamp: 11,
        operator_states: [(OP, [(SUBTASK, state)].into())].into(),
    }
}

#[test]
fn state_publishes_only_on_successful_close_and_rejects_later_writes() -> Result<()> {
    let registry = FileSystemRegistry::new();
    let (fs, path) = registry.resolve("mem://bucket/job/chk-11/state")?;
    let stream = || FsStateOutputStream::new(fs.clone(), path.clone(), 4, 2);
    assert!(stream().close_and_get_handle()?.is_none());
    let mut small = stream();
    small.write_all(b"ab")?;
    small.flush()?;
    small.write_all(b"cd")?;
    small.sync()?;
    assert_eq!(small.pos()?, 4);
    assert!(
        matches!(small.close_and_get_handle()?, Some(StreamStateHandle::Inline(data)) if data == b"abcd"[..])
    );
    assert!(small.write_all(b"again").is_err());
    assert!(!fs.exists(&path)?);

    let mut abandoned = stream();
    abandoned.write_all(b"drop me")?;
    drop(abandoned);
    let mut aborted = stream();
    aborted.write_all(b"abort me")?;
    aborted.close_and_abort()?;
    assert!(aborted.write_all(b"x").is_err());
    assert!(aborted.close_and_get_handle().is_err());
    assert!(!fs.exists(&path)?);

    let mut writer = stream();
    writer.write_all(b"abcd")?;
    writer.write_all(b"e")?;
    writer.sync()?;
    assert_eq!(writer.position()?, 5);
    assert!(!fs.exists(&path)?);
    let published = writer.close_and_get_handle()?.unwrap();
    assert_eq!(file(&published), path.to_string());
    assert_eq!(published.state_size(), 5);
    assert!(writer.write_all(b"x").is_err());
    assert!(writer.flush().is_err());
    assert!(writer.sync().is_err());
    assert!(writer.close_and_get_handle().is_err());

    let mut contender = stream();
    contender.write_all(b"second")?;
    assert!(contender.close_and_get_handle().is_err());
    assert!(contender.write_all(b"retry").is_err());
    drop(contender);
    assert_eq!(fs.read(&path)?, b"abcde");
    Ok(())
}

#[test]
fn mem_scopes_threshold_and_failure_cleanup_preserve_independent_state() -> Result<()> {
    let registry = Arc::new(FileSystemRegistry::new());
    let base = "mem://job/checkpoints";
    let storage = FsCheckpointStorage::new(registry.clone(), base, None, 4, 2)?;
    let access = storage.create_access();
    assert!(access.supports_highly_available_storage());
    access.initialize_base_locations_for_checkpoint()?;
    let (fs, root) = registry.resolve(base)?;
    for path in [root.clone(), root.join("shared")?, root.join("taskowned")?] {
        assert!(fs.stat(&path)?.is_dir);
    }
    let dir = access.initialize_location_for_checkpoint(42)?;
    assert_eq!(uri(&dir), "mem://job/checkpoints/chk-42");
    let factory = access.resolve_checkpoint_storage_location(42, &FsPath::new(""))?;
    let location = access.storage_location(42, &dir)?;
    assert_eq!(location.location_reference(), dir);
    let small = state(factory.as_ref(), Shared, b"1234")?;
    assert!(matches!(small, StreamStateHandle::Inline(_)));
    assert_eq!(storage.read_state_handle(&small)?, b"1234"[..]);
    let live = state(factory.as_ref(), Exclusive, b"12345")?;
    assert!(file(&live).starts_with("mem://job/checkpoints/chk-42/"));
    let shared = state(&location, Shared, b"shared state")?;
    assert!(file(&shared).starts_with("mem://job/checkpoints/shared/"));
    let mut owned = access.create_task_owned_state_stream()?;
    owned.write_all(b"task owned")?;
    let owned = owned.close_and_get_handle()?.unwrap();
    assert!(file(&owned).starts_with("mem://job/checkpoints/taskowned/"));

    let mut aborted = factory.create_checkpoint_state_output_stream(Exclusive)?;
    aborted.write_all(b"uncommitted")?;
    aborted.close_and_abort()?;
    assert_eq!(fs.list_status(&root.join("chk-42")?)?.len(), 1);
    let copies = factory.duplicate(&[small, live.clone()], Shared)?;
    assert!(matches!(copies[0], StreamStateHandle::Inline(_)));
    assert_ne!(file(&copies[1]), file(&live));
    location.dispose_on_failure()?;
    location.dispose_on_failure()?;
    assert!(!fs.exists(&root.join("chk-42")?)?);
    assert!(storage.read_state_handle(&live).is_err());
    assert_eq!(storage.read_state_handle(&copies[1])?, b"12345"[..]);
    assert_eq!(storage.read_state_handle(&shared)?, b"shared state"[..]);
    assert_eq!(storage.read_state_handle(&owned)?, b"task owned"[..]);
    assert_eq!(
        access
            .initialize_location_for_savepoint(1, None)
            .unwrap_err()
            .code,
        ErrorCode::Config
    );
    Ok(())
}

#[test]
fn opaque_savepoint_metadata_is_nonempty_atomic_and_write_once() -> Result<()> {
    let registry = Arc::new(FileSystemRegistry::new());
    let storage = FsCheckpointStorage::new(
        registry.clone(),
        "mem://job/checkpoints",
        Some("mem://other/default"),
        1024,
        4,
    )?;
    let access = storage.create_access();
    let first = access.initialize_location_for_savepoint(5, None)?;
    let second = access.initialize_location_for_savepoint(5, None)?;
    assert_ne!(first, second);
    assert!(uri(&first).starts_with("mem://other/default/savepoint-5-"));
    let dir =
        access.initialize_location_for_savepoint(5, Some(&FsPath::new("mem://custom/dir")))?;
    assert!(uri(&dir).starts_with("mem://custom/dir/savepoint-5-"));
    let (fs, path) = registry.resolve(uri(&dir))?;
    let location = access.storage_location(5, &dir)?;
    let create = || location.create_metadata_output_stream();
    assert!(create()?.close_and_finalize_checkpoint().is_err());
    let mut aborted = create()?;
    aborted.write_all(b"abort")?;
    aborted.close_and_abort()?;
    assert!(aborted.write_all(b"more").is_err());
    assert!(aborted.close_and_finalize_checkpoint().is_err());
    let mut dropped = create()?;
    dropped.write_all(b"abandoned")?;
    drop(dropped);
    assert!(fs.list_status(&path)?.is_empty());

    let mut writer = create()?;
    writer.write_all(b"opaque")?;
    writer.flush()?;
    writer.sync()?;
    assert_eq!(writer.position()?, 6);
    assert!(access.resolve_checkpoint(uri(&dir)).is_err());
    let handle = writer.close_and_finalize_checkpoint()?;
    assert!(writer.write_all(b"x").is_err());
    assert!(writer.close_and_finalize_checkpoint().is_err());
    assert_eq!(file(&handle), format!("{}/_metadata", uri(&dir)));
    let mut second = create()?;
    second.write_all(b"other")?;
    assert!(second.close_and_finalize_checkpoint().is_err());
    assert!(location.dispose_on_failure().is_err());
    for pointer in [uri(&dir), file(&handle)] {
        let resolved = access.resolve_checkpoint(pointer)?;
        assert_eq!(file(&resolved), file(&handle));
        assert_eq!(storage.read_state_handle(&resolved)?, b"opaque"[..]);
    }
    assert!(storage.restore_checkpoint(uri(&dir)).is_err());
    storage.delete_snapshot(file(&handle))?;
    assert!(!fs.exists(&path)?);
    Ok(())
}

#[test]
fn resolution_rejects_damaged_metadata_and_wrong_checkpoint_ids() -> Result<()> {
    let registry = Arc::new(FileSystemRegistry::new());
    let storage = FsCheckpointStorage::new(
        registry.clone(),
        "mem://job/checkpoints",
        Some("mem://job/exports"),
        0,
        8,
    )?;
    let access = storage.create_access();
    let dir = access.initialize_location_for_checkpoint(7)?;
    let completed = access
        .storage_location(7, &dir)?
        .finalize_checkpoint(payload(7, vec![]), CheckpointType::Checkpoint)?;
    let original = storage.read_state_handle(&completed.metadata_handle)?;
    let (fs, metadata) = registry.resolve(file(&completed.metadata_handle))?;
    let wrong = Path::parse("mem://job/checkpoints/chk-8/_metadata")?;
    fs.write(&wrong, &original, WriteMode::NoOverwrite)?;
    let err = access.resolve_checkpoint(&wrong.to_string()).unwrap_err();
    assert!(err.message.contains("ID"));
    let mut damaged = original.to_vec();
    damaged[8] ^= 1;
    for bytes in [
        &[][..],
        &original[..5],
        &original[..original.len() - 1],
        &damaged,
    ] {
        fs.write(&metadata, bytes, WriteMode::Overwrite)?;
        assert_eq!(
            access.resolve_checkpoint(uri(&dir)).unwrap_err().code,
            ErrorCode::Checkpoint
        );
        assert!(storage.delete_snapshot(uri(&dir)).is_err());
    }
    for invalid in [
        "",
        "mem://job/checkpoints/chk-7/_metadata.tmp",
        "mem://job/checkpoints/chk-07",
        "mem://job/checkpoints/chk-7/..",
    ] {
        assert_eq!(
            access.resolve_checkpoint(invalid).unwrap_err().code,
            ErrorCode::Checkpoint
        );
    }
    let savepoint = access.initialize_location_for_savepoint(9, None)?;
    let saved = access
        .storage_location(9, &savepoint)?
        .finalize_checkpoint(payload(9, vec![]), CheckpointType::Savepoint)?;
    let mut bytes = storage.read_state_handle(&saved.metadata_handle)?.to_vec();
    // A typed savepoint may be moved into a checkpoint-shaped directory.
    fs.write(&wrong, &bytes, WriteMode::Overwrite)?;
    assert!(access.resolve_checkpoint(&wrong.to_string()).is_ok());
    let saved_path = Path::parse(file(&saved.metadata_handle))?;
    bytes[8] ^= 1;
    for bad in [&bytes[..], &[]] {
        fs.write(&saved_path, bad, WriteMode::Overwrite)?;
        assert!(access.resolve_checkpoint(uri(&savepoint)).is_err());
    }
    Ok(())
}

#[test]
fn state_length_and_crc_are_checked_on_read_duplicate_and_restore() -> Result<()> {
    let registry = Arc::new(FileSystemRegistry::new());
    let storage = FsCheckpointStorage::new(registry.clone(), "mem://job/checkpoints", None, 0, 1)?;
    let access = storage.create_access();
    let dir = access.initialize_location_for_checkpoint(1)?;
    let location = access.storage_location(1, &dir)?;
    let live = state(&location, Exclusive, b"live")?;
    let part = state(&location, Exclusive, b"payload")?;
    let handle = OperatorStateHandle {
        state_name_to_partition_offsets: Default::default(),
        delegate: part.clone(),
    };
    location.finalize_checkpoint(payload(1, vec![handle]), CheckpointType::Checkpoint)?;
    let (fs, path) = registry.resolve(file(&part))?;
    let shared = Path::parse("mem://job/checkpoints/shared")?;
    for size in [6, 8, u64::MAX] {
        let wrong = StreamStateHandle::File {
            path: FsPath::new(file(&part)),
            size,
        };
        assert!(storage.read_state_handle(&wrong).is_err());
    }
    for bad in [&b"pay"[..], b"payload-more", b"payloAd"] {
        fs.write(&path, bad, WriteMode::Overwrite)?;
        assert_eq!(
            storage.read_state_handle(&part).unwrap_err().code,
            ErrorCode::Checkpoint
        );
        assert!(storage.restore_checkpoint(uri(&dir)).is_err());
        assert!(location
            .duplicate(&[live.clone(), part.clone()], Shared)
            .is_err());
        assert!(fs.list_status(&shared)?.is_empty());
        assert_eq!(storage.read_state_handle(&live)?, b"live"[..]);
    }
    Ok(())
}

async fn snapshot_round_trip(
    registry: Arc<FileSystemRegistry>,
    checkpoint_base: &str,
    savepoint_base: &str,
) -> Result<()> {
    let storage = FsCheckpointStorage::new(
        registry.clone(),
        checkpoint_base,
        Some(savepoint_base),
        2,
        8,
    )?;
    let access = storage.create_access();
    access.initialize_base_locations_for_checkpoint()?;
    let descriptor = v1::ListStateDescriptor::new("orders", Arc::new(IntSerializer));
    for (id, kind) in [
        (21, CheckpointType::Checkpoint),
        (22, CheckpointType::Savepoint),
    ] {
        let dir = if kind.is_savepoint() {
            access.initialize_location_for_savepoint(id, None)?
        } else {
            access.initialize_location_for_checkpoint(id)?
        };
        let location = access.storage_location(id, &dir)?;
        let worker =
            access.resolve_checkpoint_storage_location(id, &location.location_reference())?;
        let mut backend = DefaultOperatorStateBackend::default();
        let list = backend.get_list_state(&descriptor)?;
        list.update(vec![17, 25, -9])?;
        let frozen = backend.sync_prepare_resources(id)?;
        list.add(999)?;
        let barrier = CheckpointBarrier {
            id,
            timestamp: 10,
            options: BarrierOptions::Aligned,
        };
        let SnapshotResult::Snapshot {
            job_manager_owned_snapshot: handle,
            ..
        } = backend
            .async_snapshot(frozen, barrier, worker.clone())
            .await?
        else {
            panic!("expected operator state")
        };
        assert!(file(&handle.delegate).starts_with(&format!("{}/", uri(&dir))));
        let original = storage.read_state_handle(&handle.delegate)?;
        let shared = state(worker.as_ref(), Shared, b"shared")?;
        if kind.is_savepoint() {
            assert!(file(&shared).starts_with(&format!("{}/", uri(&dir))));
        } else {
            assert!(file(&shared).starts_with(&format!("{checkpoint_base}/shared/")));
        }
        let completed = location.finalize_checkpoint(payload(id, vec![handle]), kind)?;
        assert_eq!(completed.external_pointer, uri(&dir));
        let pointer = file(&completed.metadata_handle);
        let (fs, path) = registry.resolve(uri(&dir))?;
        assert!(fs
            .list_status(&path)?
            .iter()
            .all(|entry| !entry.path.path().ends_with(".tmp")));
        assert!(location
            .finalize_checkpoint(payload(id, vec![]), kind)
            .is_err());
        for input in [uri(&dir), pointer, &format!("{}/", uri(&dir))] {
            let metadata = access.resolve_checkpoint(input)?;
            assert_eq!(file(&metadata), pointer);
            let bytes = storage.read_state_handle(&metadata)?;
            assert_eq!(
                metadata.state_size(),
                completed.metadata_handle.state_size()
            );
            let (decoded_kind, decoded) = decode_checkpoint_metadata_with_type(&bytes)?;
            assert_eq!((decoded_kind, decoded.checkpoint_id), (kind, id));
            let stored = &decoded.operator_states[&OP][&SUBTASK].managed_operator_state[0];
            assert_eq!(storage.read_state_handle(&stored.delegate)?, original);
        }
        // Re-open via a fresh storage configuration with no location cache.
        let reopened = FsCheckpointStorage::new(registry.clone(), checkpoint_base, None, 0, 8)?;
        let (restored_kind, restored) = reopened.restore_checkpoint(pointer)?;
        assert_eq!(restored_kind, kind);
        let handles = restored.operator_states[&OP][&SUBTASK]
            .managed_operator_state
            .clone();
        assert!(
            matches!(&handles[0].delegate, StreamStateHandle::Inline(data) if data == &original)
        );
        let mut backend = DefaultOperatorStateBackend::new(Arc::new(LocalFileSystem), handles)?;
        assert_eq!(backend.get_list_state(&descriptor)?.get()?, [17, 25, -9]);
        reopened.delete_snapshot(uri(&dir))?;
        assert!(!fs.exists(&path)?);
        assert!(access.resolve_checkpoint(pointer).is_err());
        assert_eq!(
            storage.read_state_handle(&shared).is_err(),
            kind.is_savepoint()
        );
    }
    Ok(())
}

#[tokio::test]
async fn memory_checkpoint_and_savepoint_restore_operator_state() -> Result<()> {
    snapshot_round_trip(
        Arc::new(FileSystemRegistry::new()),
        "mem://job/checkpoints",
        "mem://exports/savepoints",
    )
    .await
}

#[tokio::test]
async fn file_uri_checkpoint_and_savepoint_restore_operator_state() -> Result<()> {
    let temp = Directory::new();
    let base = format!("file://{}", temp.0.as_path().display());
    snapshot_round_trip(
        Arc::new(FileSystemRegistry::new()),
        &format!("{base}/checkpoints"),
        &format!("{base}/savepoints"),
    )
    .await
}

struct MockS3 {
    inner: MemoryFileSystem,
    publications: Mutex<Vec<Path>>,
}

impl FileSystem for MockS3 {
    fn scheme(&self) -> &str {
        self.inner.scheme()
    }
    fn exists(&self, path: &Path) -> Result<bool> {
        self.inner.exists(path)
    }
    fn stat(&self, path: &Path) -> Result<FileStatus> {
        self.inner.stat(path)
    }
    fn read(&self, path: &Path) -> Result<Vec<u8>> {
        self.inner.read(path)
    }
    fn write(&self, _: &Path, _: &[u8], _: WriteMode) -> Result<()> {
        panic!("non-atomic remote write")
    }
    fn write_atomic(&self, path: &Path, data: &[u8], mode: WriteMode) -> Result<()> {
        assert_eq!(mode, WriteMode::NoOverwrite);
        self.inner.write_atomic(path, data, mode)?;
        self.publications.lock().unwrap().push(path.clone());
        Ok(())
    }
    fn rename_atomic(&self, _: &Path, _: &Path, _: WriteMode) -> Result<()> {
        panic!("storage must use the filesystem's atomic publication primitive")
    }
    fn delete(&self, path: &Path, recursive: bool) -> Result<()> {
        self.inner.delete(path, recursive)
    }
    fn mkdirs(&self, path: &Path) -> Result<()> {
        self.inner.mkdirs(path)
    }
    fn list_status(&self, path: &Path) -> Result<Vec<FileStatus>> {
        self.inner.list_status(path)
    }
}

struct S3Factory(Arc<MockS3>);

impl FileSystemFactory for S3Factory {
    fn create(&self, path: &Path) -> Result<Arc<dyn FileSystem>> {
        assert_eq!(path.scheme(), "s3");
        assert!(matches!(path.authority(), Some("Checkpoints" | "Exports")));
        Ok(self.0.clone())
    }
}

#[tokio::test]
async fn plugin_routes_by_uri_for_atomic_checkpoint_savepoint_and_cross_scheme_copy() -> Result<()>
{
    let registry = Arc::new(FileSystemRegistry::new());
    let remote = Arc::new(MockS3 {
        inner: MemoryFileSystem::with_scheme("s3")?,
        publications: Mutex::default(),
    });
    registry.register_factory("s3", Arc::new(S3Factory(remote.clone())))?;
    snapshot_round_trip(registry.clone(), "s3://Checkpoints/job", "s3://Exports/job").await?;
    {
        let published = remote.publications.lock().unwrap();
        // Each snapshot published one private file, one shared file and metadata, in order.
        assert_eq!(published.len(), 6);
        for (files, authority) in published.chunks_exact(3).zip(["Checkpoints", "Exports"]) {
            assert!(files.iter().all(|path| path.authority() == Some(authority)));
            assert!(files[2].path().ends_with("/_metadata"));
        }
    }

    let storage = FsCheckpointStorage::new(registry.clone(), "mem://job/checkpoints", None, 0, 16)?;
    let access = storage.create_access();
    let checkpoint = access.initialize_location_for_checkpoint(8)?;
    let source = access.storage_location(8, &checkpoint)?;
    let original = state(&source, Shared, b"cross-scheme")?;
    let dir =
        access.initialize_location_for_savepoint(8, Some(&FsPath::new("s3://Exports/custom")))?;
    let target = access.storage_location(8, &dir)?;
    let copies = target.duplicate(&[original], Shared)?;
    assert!(file(&copies[0]).starts_with("s3://Exports/custom/savepoint-8-"));
    let (fs, root) = registry.resolve("mem://job/checkpoints")?;
    fs.delete(&root, true)?;
    assert_eq!(storage.read_state_handle(&copies[0])?, b"cross-scheme"[..]);
    let path = Path::parse(file(&copies[0]))?;
    remote
        .inner
        .write(&path, b"cross-schemE", WriteMode::Overwrite)?;
    assert!(storage.read_state_handle(&copies[0]).is_err());
    target.dispose_on_failure()?;
    assert!(!remote.exists(&path)?);
    Ok(())
}

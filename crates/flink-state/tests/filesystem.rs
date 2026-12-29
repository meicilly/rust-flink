mod support;

use flink_core::JobID;
use flink_state::{
    CheckpointStorageAccess, CheckpointStreamFactory,
    CheckpointedStateScope::{Exclusive, Shared},
    CompletedCheckpointPayload, FsCheckpointStorageAccess, FsCheckpointStreamFactory,
    FsCompletedCheckpointStore, StreamStateHandle,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsDataInputStream, FsDataOutputStream, FsPath, LocalFileSystem};
use std::{
    fs,
    io::{self, Write},
    sync::{Arc, Mutex},
};
use support::Directory;

fn file(handle: &StreamStateHandle) -> &FsPath {
    let StreamStateHandle::File { path, .. } = handle else {
        panic!("expected file handle")
    };
    path
}

#[test]
fn inline_boundary_spill_scopes_and_independent_duplicates() -> Result<()> {
    let dir = Directory::new();
    let storage = FsCheckpointStorageAccess::new(
        Arc::new(LocalFileSystem),
        dir.0.clone(),
        Some(dir.0.join("savepoints")),
        2,
        4,
    );
    assert!(storage.supports_highly_available_storage());
    storage.initialize_base_locations_for_checkpoint()?;
    let location = storage.initialize_location_for_checkpoint(17)?;
    assert_eq!(location, dir.0.join("chk-17"));
    let factory = storage.resolve_checkpoint_storage_location(17, &location)?;
    let empty = factory.create_checkpoint_state_output_stream(Exclusive)?;
    assert!(empty.close_and_get_handle()?.is_none());
    let mut small = factory.create_checkpoint_state_output_stream(Exclusive)?;
    small.write_all(b"ab")?;
    small.flush()?;
    small.write_all(b"cd")?;
    small.sync()?;
    assert_eq!(small.position()?, 4);
    let small = small.close_and_get_handle()?.unwrap();
    assert!(matches!(&small, StreamStateHandle::Inline(data) if data.as_ref() == b"abcd"));
    assert_eq!(fs::read_dir(location.as_path())?.count(), 0);
    let mut large = factory.create_checkpoint_state_output_stream(Exclusive)?;
    large.write_all(b"abc")?;
    large.write_all(b"de")?;
    large.write_all(b"fg")?;
    assert_eq!(large.position()?, 7);
    let entries = fs::read_dir(location.as_path())?.collect::<io::Result<Vec<_>>>()?;
    assert_eq!(entries.len(), 1);
    assert!(entries[0].file_name().to_string_lossy().ends_with(".tmp"));
    let large = large.close_and_get_handle()?.unwrap();
    assert_eq!(large.state_size(), 7);
    assert!(file(&large).as_path().starts_with(location.as_path()));
    assert!(!entries[0].path().exists());
    let copies = factory.duplicate(&[small, large.clone()], Shared)?;
    assert!(matches!(&copies[0], StreamStateHandle::Inline(data) if data.as_ref() == b"abcd"));
    assert!(file(&copies[1])
        .as_path()
        .starts_with(dir.0.join("shared").as_path()));
    LocalFileSystem.delete(file(&large), false)?;
    assert_eq!(fs::read(file(&copies[1]).as_path())?, b"abcdefg");
    // A later copy failure must clean up any new files in this call.
    assert!(factory
        .duplicate(&[copies[1].clone(), large], Exclusive)
        .is_err());
    assert_eq!(fs::read_dir(location.as_path())?.count(), 0);
    let mut task = storage.create_task_owned_state_stream()?;
    task.write_all(b"owned")?;
    assert!(file(&task.close_and_get_handle()?.unwrap())
        .as_path()
        .starts_with(dir.0.join("taskowned").as_path()));
    Ok(())
}

#[test]
fn checkpoint_pointer_and_self_contained_savepoint() -> Result<()> {
    let dir = Directory::new();
    let base = dir.0.join("savepoints");
    let access = FsCheckpointStorageAccess::new(
        Arc::new(LocalFileSystem),
        dir.0.clone(),
        Some(base.clone()),
        8,
        0,
    );
    let default = access.resolve_checkpoint_storage_location(13, &FsPath::new(""))?;
    let mut stream = default.create_checkpoint_state_output_stream(Exclusive)?;
    stream.write_all(b"x")?;
    assert!(file(&stream.close_and_get_handle()?.unwrap())
        .as_path()
        .starts_with(dir.0.join("chk-13").as_path()));
    let path = access.initialize_location_for_savepoint(1, None)?;
    assert!(path.as_path().starts_with(base.as_path()));
    let external = dir.0.join("other");
    let custom = access.initialize_location_for_savepoint(1, Some(&external))?;
    assert!(custom.as_path().starts_with(external.as_path()));
    let factory = access.resolve_checkpoint_storage_location(1, &path)?;
    let mut shared = factory.create_checkpoint_state_output_stream(Shared)?;
    shared.write_all(b"shared")?;
    assert!(file(&shared.close_and_get_handle()?.unwrap())
        .as_path()
        .starts_with(path.as_path()));
    assert!(access
        .resolve_checkpoint(path.as_path().to_str().unwrap())
        .is_err());
    let metadata = path.join("_metadata");
    LocalFileSystem.atomic_write(&metadata, b"metadata")?;
    for pointer in [&metadata, &path] {
        let resolved = access.resolve_checkpoint(pointer.as_path().to_str().unwrap())?;
        assert_eq!(file(&resolved), &metadata);
        assert_eq!(resolved.state_size(), 8);
    }
    assert!(access.resolve_checkpoint("").is_err());
    Ok(())
}

#[test]
fn checkpoint_storage_cleanup_sweeps_crash_tmp_files_and_rejects_incomplete_pointers() -> Result<()>
{
    let dir = Directory::new();
    let fs = Arc::new(LocalFileSystem);
    let access = FsCheckpointStorageAccess::new(fs.clone(), dir.0.clone(), None, 8, 0);
    access.initialize_base_locations_for_checkpoint()?;
    let job_id = JobID::new();
    FsCompletedCheckpointStore::new(fs, dir.0.clone(), job_id, 1)?
        .add_checkpoint_and_subsume_oldest_one(CompletedCheckpointPayload {
            job_id,
            checkpoint_id: 1,
            timestamp: 0,
            completion_timestamp: 1,
            operator_states: Default::default(),
        })?;
    let complete = dir.0.join("chk-1");
    let metadata = complete.join("_metadata");
    let original = fs::read(metadata.as_path())?;
    let incomplete = access.initialize_location_for_checkpoint(2)?;
    let committed = ["shared/part", "taskowned/part", "chk-1/state"];
    for name in committed {
        fs::write(dir.0.join(name).as_path(), b"committed")?;
    }
    let temps = [
        "._index.crash.tmp",
        "shared/part.tmp",
        "taskowned/.part.tmp",
        "chk-1/.state.tmp",
        "chk-2/_metadata.tmp",
    ];
    for name in temps {
        let path = dir.0.join(name);
        fs::write(path.as_path(), &original)?;
        let error = access
            .resolve_checkpoint(path.as_path().to_str().unwrap())
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Checkpoint);
    }

    assert_eq!(access.cleanup_temp_files()?, temps.len());
    assert_eq!(access.cleanup_temp_files()?, 0);
    for name in temps {
        assert!(!dir.0.join(name).as_path().exists(), "{name}");
    }
    for name in committed {
        assert_eq!(fs::read(dir.0.join(name).as_path())?, b"committed");
    }
    assert_eq!(fs::read(metadata.as_path())?, original);
    for pointer in [&complete, &metadata] {
        let resolved = access.resolve_checkpoint(pointer.as_path().to_str().unwrap())?;
        assert_eq!(file(&resolved), &metadata);
        assert_eq!(resolved.state_size(), original.len() as u64);
    }
    assert!(incomplete.as_path().is_dir());
    let error = access
        .resolve_checkpoint(incomplete.as_path().to_str().unwrap())
        .unwrap_err();
    assert!(matches!(error.code, ErrorCode::Checkpoint | ErrorCode::Io));
    // Neither a truncated record nor a valid record for another ID completes chk-2.
    for bytes in [&original[..5], &original] {
        fs::write(incomplete.join("_metadata").as_path(), bytes)?;
        let error = access
            .resolve_checkpoint(incomplete.as_path().to_str().unwrap())
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Checkpoint);
    }
    Ok(())
}

#[test]
fn cleanup_preserves_open_state_streams_and_unrelated_directories() -> Result<()> {
    let dir = Directory::new();
    let fs = Arc::new(LocalFileSystem);
    let base = FsPath::new(format!("file://{}", dir.0.as_path().display()));
    let access = FsCheckpointStorageAccess::new(fs.clone(), base, None, 8, 0);
    let location = access.initialize_location_for_checkpoint(7)?;
    let factory = access.resolve_checkpoint_storage_location(7, &location)?;
    let mut stream = factory.create_checkpoint_state_output_stream(Exclusive)?;
    stream.write_all(b"live")?;
    let unrelated = dir.0.join("savepoint-7/keep.tmp");
    LocalFileSystem.mkdirs(&dir.0.join("savepoint-7"))?;
    fs::write(unrelated.as_path(), b"unrelated")?;
    #[cfg(unix)]
    std::os::unix::fs::symlink("savepoint-7", dir.0.join("chk-8").as_path())?;
    fs::write(dir.0.join("chk-7/orphan.tmp").as_path(), b"partial")?;
    assert_eq!(access.cleanup_temp_files()?, 1);
    let store = FsCompletedCheckpointStore::new(fs, dir.0.clone(), JobID::new(), 1)?;
    assert!(store.cleanup_expired_checkpoints()?.is_empty());
    let handle = stream.close_and_get_handle()?.unwrap();
    assert!(LocalFileSystem.exists(file(&handle))?);
    assert_eq!(fs::read(unrelated.as_path())?, b"unrelated");
    Ok(())
}

#[derive(Default)]
struct FailingPublish(Arc<Mutex<Vec<&'static str>>>);

struct Output {
    stream: Box<dyn FsDataOutputStream>,
    log: Arc<Mutex<Vec<&'static str>>>,
}

impl Write for Output {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.stream.write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

impl FsDataOutputStream for Output {
    fn position(&mut self) -> io::Result<u64> {
        self.stream.position()
    }
    fn sync(&mut self) -> io::Result<()> {
        self.stream.sync()?;
        self.log.lock().unwrap().push("sync");
        Ok(())
    }
}

impl FileSystem for FailingPublish {
    fn open(&self, path: &FsPath) -> Result<Box<dyn FsDataInputStream>> {
        LocalFileSystem.open(path)
    }
    fn create(&self, path: &FsPath, overwrite: bool) -> Result<Box<dyn FsDataOutputStream>> {
        self.0.lock().unwrap().push("create");
        Ok(Box::new(Output {
            stream: LocalFileSystem.create(path, overwrite)?,
            log: self.0.clone(),
        }))
    }
    fn exists(&self, path: &FsPath) -> Result<bool> {
        LocalFileSystem.exists(path)
    }
    fn mkdirs(&self, path: &FsPath) -> Result<()> {
        LocalFileSystem.mkdirs(path)
    }
    fn rename(&self, _src: &FsPath, _dst: &FsPath) -> Result<()> {
        self.0.lock().unwrap().push("rename");
        Err(RhError::new(ErrorCode::Io, "injected rename failure"))
    }
    fn delete(&self, path: &FsPath, recursive: bool) -> Result<()> {
        self.0.lock().unwrap().push("delete");
        LocalFileSystem.delete(path, recursive)
    }
}

#[test]
fn abort_and_failed_rename_both_clean_temporary_files() -> Result<()> {
    let dir = Directory::new();
    let fs = Arc::new(FailingPublish::default());
    let factory = FsCheckpointStreamFactory::new(fs.clone(), dir.0.clone(), dir.0.clone(), 8, 1);
    let mut stream = factory.create_checkpoint_state_output_stream(Exclusive)?;
    stream.write_all(b"abort")?;
    drop(stream);
    assert_eq!(*fs.0.lock().unwrap(), ["create", "delete"]);
    assert_eq!(fs::read_dir(dir.0.as_path())?.count(), 0);
    fs.0.lock().unwrap().clear();
    let mut stream = factory.create_checkpoint_state_output_stream(Shared)?;
    stream.write_all(b"attempt")?;
    assert!(stream.close_and_get_handle().is_err());
    assert_eq!(
        *fs.0.lock().unwrap(),
        ["create", "sync", "rename", "delete"]
    );
    assert_eq!(fs::read_dir(dir.0.as_path())?.count(), 0);
    Ok(())
}

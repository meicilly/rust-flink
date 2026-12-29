mod support;

use bytes::Bytes;
use flink_core::{JobID, KeyGroupRange, OperatorID, SubtaskIndex};
use flink_network::{InputChannelInfo, ResultSubpartitionInfo};
use flink_state::{
    encode_checkpoint_metadata, load_checkpoint_metadata, CompletedCheckpointPayload,
    DistributionMode, FsCompletedCheckpointStore, HandleAndLocalPath,
    IncrementalRemoteKeyedStateHandle, InputChannelStateHandle, KeyGroupsStateHandle,
    OperatorStateHandle, OperatorSubtaskState, ResultSubpartitionStateHandle, StateMetaInfo,
    StreamStateHandle,
};
use parking_lot::Mutex;
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsDataInputStream, FsDataOutputStream, FsPath, LocalFileSystem};
use std::{
    fs,
    io::{self, Write},
    sync::Arc,
};
use support::Directory;

const JOB: JobID = JobID::from_bytes([7; 16]);
const OPERATOR: OperatorID = OperatorID::from_bytes([9; 16]);
const SUBTASK: SubtaskIndex = SubtaskIndex(3);

fn open(dir: &Directory, limit: usize) -> Result<FsCompletedCheckpointStore> {
    FsCompletedCheckpointStore::new(Arc::new(LocalFileSystem), dir.0.clone(), JOB, limit)
}

fn ids(store: &FsCompletedCheckpointStore) -> Vec<u64> {
    store
        .all_checkpoints()
        .iter()
        .map(|c| c.checkpoint_id)
        .collect()
}

fn payload(id: u64) -> CompletedCheckpointPayload {
    CompletedCheckpointPayload {
        job_id: JOB,
        checkpoint_id: id,
        timestamp: -42,
        completion_timestamp: 1_700_000_000_123,
        operator_states: Default::default(),
    }
}

fn inline(bytes: &'static [u8]) -> StreamStateHandle {
    StreamStateHandle::Inline(Bytes::from_static(bytes))
}

fn file(path: &str, size: u64) -> StreamStateHandle {
    StreamStateHandle::File {
        path: FsPath::new(path),
        size,
    }
}

fn stateful_payload(id: u64) -> CompletedCheckpointPayload {
    let state = OperatorSubtaskState {
        managed_operator_state: vec![OperatorStateHandle {
            state_name_to_partition_offsets: [
                (
                    "split".into(),
                    StateMetaInfo {
                        distribution_mode: DistributionMode::SplitDistribute,
                        offsets: vec![1, 5],
                    },
                ),
                (
                    "union".into(),
                    StateMetaInfo {
                        distribution_mode: DistributionMode::Union,
                        offsets: vec![9],
                    },
                ),
            ]
            .into(),
            delegate: file("operator/data", 27),
        }],
        raw_operator_state: vec![OperatorStateHandle {
            state_name_to_partition_offsets: [(
                "broadcast".into(),
                StateMetaInfo {
                    distribution_mode: DistributionMode::Broadcast,
                    offsets: vec![0],
                },
            )]
            .into(),
            delegate: inline(b"raw"),
        }],
        managed_keyed_state: vec![Arc::new(KeyGroupsStateHandle {
            range: KeyGroupRange::new(4, 5).unwrap(),
            offsets: vec![0, 1 << 33],
            delegate: file("keyed/snapshot", 1 << 34),
        })],
        raw_keyed_state: vec![Arc::new(IncrementalRemoteKeyedStateHandle {
            backend_identifier: [0x12; 16],
            range: KeyGroupRange::new(8, 11).unwrap(),
            checkpoint_id: id,
            shared_state: vec![HandleAndLocalPath {
                handle: file("shared/part", 37),
                local_path: "00001.sst".into(),
            }],
            private_state: vec![HandleAndLocalPath {
                handle: inline(b"\0\xff"),
                local_path: "MANIFEST".into(),
            }],
            meta_state_handle: inline(b"meta"),
            persisted_size_of_this_checkpoint: 6,
        })],
        input_channel_state: vec![InputChannelStateHandle {
            subtask_index: SUBTASK,
            info: InputChannelInfo {
                gate_index: 4,
                channel_index: 2,
            },
            delegate: inline(b"input"),
            offsets: vec![0, 3],
            size: 5,
        }],
        result_subpartition_state: vec![ResultSubpartitionStateHandle {
            subtask_index: SUBTASK,
            info: ResultSubpartitionInfo {
                partition_index: 11,
                subpartition_index: 7,
            },
            delegate: file("output", 43),
            offsets: vec![5, 13],
            size: 17,
        }],
    };
    let mut checkpoint = payload(id);
    checkpoint.operator_states.insert(
        OPERATOR,
        [
            (SUBTASK, state),
            (SubtaskIndex(0), OperatorSubtaskState::default()),
        ]
        .into(),
    );
    checkpoint
}

fn assert_file(handle: &StreamStateHandle, expected_path: &FsPath, expected_size: u64) {
    let StreamStateHandle::File { path, size } = handle else {
        panic!("expected file")
    };
    assert_eq!(path, expected_path);
    assert_eq!(*size, expected_size);
}

fn assert_inline(handle: &StreamStateHandle, expected: &[u8]) {
    assert!(matches!(handle, StreamStateHandle::Inline(bytes) if bytes.as_ref() == expected));
}

#[test]
fn published_metadata_round_trips_every_state_handle() -> Result<()> {
    let dir = Directory::new();
    let store = open(&dir, 2)?;
    let id = (1 << 35) + 1;
    store.add_checkpoint_and_subsume_oldest_one(stateful_payload(id))?;
    let location = dir.0.join(format!("chk-{id}"));
    let path = location.join("_metadata");
    let bytes = fs::read(path.as_path())?;
    assert_eq!(fs::read_dir(location.as_path())?.count(), 1);
    assert_eq!(fs::read_dir(dir.0.as_path())?.count(), 2);
    assert_eq!(
        bytes,
        encode_checkpoint_metadata(&store.latest_checkpoint().unwrap())?
    );
    let loaded = load_checkpoint_metadata(&LocalFileSystem, &path)?;
    assert_eq!(loaded.job_id, JOB);
    assert_eq!(loaded.checkpoint_id, id);
    assert_eq!(loaded.timestamp, -42);
    assert_eq!(loaded.completion_timestamp, 1_700_000_000_123);
    assert_eq!(
        loaded.external_pointer,
        location.as_path().to_str().unwrap()
    );
    assert_file(&loaded.metadata_handle, &path, bytes.len() as u64);
    assert_eq!(encode_checkpoint_metadata(&loaded)?, bytes);

    let subtasks = &loaded.operator_states[&OPERATOR];
    assert_eq!(subtasks.len(), 2);
    let state = &subtasks[&SUBTASK];
    let managed = &state.managed_operator_state[0];
    assert_file(&managed.delegate, &FsPath::new("operator/data"), 27);
    let split = &managed.state_name_to_partition_offsets["split"];
    assert_eq!(split.distribution_mode, DistributionMode::SplitDistribute);
    assert_eq!(split.offsets, [1, 5]);
    let union = &managed.state_name_to_partition_offsets["union"];
    assert_eq!(union.distribution_mode, DistributionMode::Union);
    assert_eq!(union.offsets, [9]);
    let raw = &state.raw_operator_state[0];
    assert_inline(&raw.delegate, b"raw");
    let broadcast = &raw.state_name_to_partition_offsets["broadcast"];
    assert_eq!(broadcast.distribution_mode, DistributionMode::Broadcast);
    assert_eq!(broadcast.offsets, [0]);

    let full = state.managed_keyed_state[0].as_key_groups().unwrap();
    assert_eq!(full.range, KeyGroupRange::new(4, 5)?);
    assert_eq!(full.offsets, [0, 1 << 33]);
    assert_file(&full.delegate, &FsPath::new("keyed/snapshot"), 1 << 34);
    let remote = state.raw_keyed_state[0].as_incremental_remote().unwrap();
    assert_eq!(remote.backend_identifier, [0x12; 16]);
    assert_eq!(remote.range, KeyGroupRange::new(8, 11)?);
    assert_eq!(remote.checkpoint_id, id);
    assert_eq!(remote.shared_state[0].local_path, "00001.sst");
    assert_file(
        &remote.shared_state[0].handle,
        &FsPath::new("shared/part"),
        37,
    );
    assert_eq!(remote.private_state[0].local_path, "MANIFEST");
    assert_inline(&remote.private_state[0].handle, b"\0\xff");
    assert_inline(&remote.meta_state_handle, b"meta");
    assert_eq!(remote.persisted_size_of_this_checkpoint, 6);

    let input = &state.input_channel_state[0];
    assert_eq!(
        input.info,
        InputChannelInfo {
            gate_index: 4,
            channel_index: 2
        }
    );
    assert_eq!(input.subtask_index, SUBTASK);
    assert_inline(&input.delegate, b"input");
    assert_eq!(input.offsets, [0, 3]);
    assert_eq!(input.size, 5);
    let output = &state.result_subpartition_state[0];
    assert_eq!(
        output.info,
        ResultSubpartitionInfo {
            partition_index: 11,
            subpartition_index: 7
        }
    );
    assert_eq!(output.subtask_index, SUBTASK);
    assert_file(&output.delegate, &FsPath::new("output"), 43);
    assert_eq!(output.offsets, [5, 13]);
    assert_eq!(output.size, 17);
    Ok(())
}

#[test]
fn restart_restores_exact_checkpoints_in_id_order() -> Result<()> {
    let dir = Directory::new();
    let store = open(&dir, 3)?;
    for id in [20, 1, 9] {
        store.add_checkpoint_and_subsume_oldest_one(stateful_payload(id))?;
    }
    let expected = store.all_checkpoints();
    drop(store);
    let reopened = open(&dir, 3)?;
    assert_eq!(ids(&reopened), [1, 9, 20]);
    for (before, after) in expected.iter().zip(reopened.all_checkpoints()) {
        assert_eq!(
            encode_checkpoint_metadata(before)?,
            encode_checkpoint_metadata(&after)?
        );
    }
    assert_eq!(
        encode_checkpoint_metadata(&reopened.latest_checkpoint().unwrap())?,
        encode_checkpoint_metadata(&expected[2])?
    );
    Ok(())
}

#[test]
fn rejects_zero_retention_and_foreign_payloads_before_writing() -> Result<()> {
    let dir = Directory::new();
    assert_eq!(open(&dir, 0).err().unwrap().code, ErrorCode::Config);
    assert!(!dir.0.as_path().exists());
    let store = open(&dir, 1)?;
    assert!(store.latest_checkpoint().is_none());
    let mut foreign = payload(1);
    foreign.job_id = JobID::new();
    let err = store
        .add_checkpoint_and_subsume_oldest_one(foreign)
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Checkpoint);
    assert_eq!(fs::read_dir(dir.0.as_path())?.count(), 0);
    Ok(())
}

#[test]
fn retention_subsumes_and_recursively_removes_oldest_in_order() -> Result<()> {
    let dir = Directory::new();
    let store = open(&dir, 3)?;
    assert_eq!(store.max_number_of_retained_checkpoints(), 3);
    for id in 1..=5 {
        LocalFileSystem.mkdirs(&dir.0.join(format!("chk-{id}/data/parts")))?;
        let old = store.add_checkpoint_and_subsume_oldest_one(payload(id))?;
        let expected = if id > 3 { Some(id - 3) } else { None };
        assert_eq!(old.map(|c| c.checkpoint_id), expected);
        if let Some(old) = expected {
            assert!(!dir.0.join(format!("chk-{old}")).as_path().exists());
        }
    }
    assert_eq!(ids(&store), [3, 4, 5]);
    for id in 3..=5 {
        assert!(dir
            .0
            .join(format!("chk-{id}/_metadata"))
            .as_path()
            .is_file());
    }
    drop(store);
    let smaller = open(&dir, 2)?;
    assert_eq!(ids(&smaller), [4, 5]);
    assert!(!dir.0.join("chk-3").as_path().exists());
    Ok(())
}

#[test]
fn concurrent_adds_retain_the_highest_ids() -> Result<()> {
    let dir = Directory::new();
    let store = open(&dir, 3)?;
    std::thread::scope(|scope| {
        for id in (1..=8).rev() {
            let store = &store;
            scope.spawn(move || {
                store
                    .add_checkpoint_and_subsume_oldest_one(payload(id))
                    .unwrap()
            });
        }
    });
    assert_eq!(ids(&store), [6, 7, 8]);
    assert_eq!(fs::read_dir(dir.0.as_path())?.count(), 4);
    drop(store);
    assert_eq!(ids(&open(&dir, 3)?), [6, 7, 8]);
    Ok(())
}

#[test]
fn recovery_reconciles_stale_missing_and_corrupt_indexes_on_file_uris() -> Result<()> {
    let dir = Directory::new();
    let base = FsPath::new(format!("file://{}", dir.0.as_path().display()));
    let reopen =
        || FsCompletedCheckpointStore::new(Arc::new(LocalFileSystem), base.clone(), JOB, 3);
    let store = reopen()?;
    let index = dir.0.join("_index");
    store.add_checkpoint_and_subsume_oldest_one(payload(3))?;
    let stale = fs::read(index.as_path())?;
    store.add_checkpoint_and_subsume_oldest_one(payload(10))?;
    let current = fs::read(index.as_path())?;
    assert_ne!(stale, current);
    drop(store);

    let mut corrupt = current.clone();
    *corrupt.last_mut().unwrap() ^= 1;
    for data in [Some(stale), None, Some(corrupt)] {
        if let Some(data) = data {
            fs::write(index.as_path(), data)?;
        } else {
            fs::remove_file(index.as_path())?;
        }
        let recovered = reopen()?;
        assert_eq!(ids(&recovered), [3, 10]);
        assert_eq!(fs::read(index.as_path())?, current);
    }
    Ok(())
}

#[test]
fn crash_recovery_falls_back_from_corrupted_latest_metadata_and_cleans_tmp_files() -> Result<()> {
    let dir = Directory::new();
    let store = open(&dir, 2)?;
    for id in 1..=2 {
        store.add_checkpoint_and_subsume_oldest_one(stateful_payload(id))?;
        fs::write(dir.0.join(format!("chk-{id}/state")).as_path(), [id as u8])?;
    }
    let expected = store.all_checkpoints();
    let index = dir.0.join("_index");
    let original = fs::read(index.as_path())?;
    drop(store);

    LocalFileSystem.mkdirs(&dir.0.join("chk-3"))?;
    fs::write(dir.0.join("chk-3/_metadata").as_path(), b"FCPM\0")?;
    fs::write(index.as_path(), &original[..5])?;
    let temps = [
        "._index.crash.tmp",
        "orphan.tmp",
        "chk-2/.state.tmp",
        "chk-3/._metadata.crash.tmp",
    ];
    for name in temps {
        fs::write(dir.0.join(name).as_path(), b"partial")?;
    }

    let recovered = open(&dir, 2)?;
    assert_eq!(ids(&recovered), [1, 2]);
    let latest = recovered.latest_checkpoint().unwrap();
    assert_eq!(latest.checkpoint_id, 2);
    assert_eq!(
        encode_checkpoint_metadata(&latest)?,
        encode_checkpoint_metadata(&expected[1])?
    );
    assert_eq!(fs::read(index.as_path())?, original);
    for checkpoint in expected {
        let id = checkpoint.checkpoint_id;
        let path = dir.0.join(format!("chk-{id}"));
        assert_eq!(
            fs::read(path.join("_metadata").as_path())?,
            encode_checkpoint_metadata(&checkpoint)?
        );
        assert_eq!(fs::read(path.join("state").as_path())?, [id as u8]);
    }
    for name in temps {
        assert!(!dir.0.join(name).as_path().exists(), "{name}");
    }
    Ok(())
}

#[test]
fn expiry_reconciles_missing_latest_metadata_and_sweeps_retained_directories() -> Result<()> {
    let dir = Directory::new();
    let store = open(&dir, 2)?;
    let index = dir.0.join("_index");
    store.add_checkpoint_and_subsume_oldest_one(payload(1))?;
    let original = fs::read(index.as_path())?;
    store.add_checkpoint_and_subsume_oldest_one(payload(2))?;
    fs::remove_file(dir.0.join("chk-2/_metadata").as_path())?;
    fs::write(index.as_path(), b"broken")?;
    fs::write(dir.0.join("index.tmp").as_path(), b"partial")?;
    fs::write(dir.0.join("chk-1/data.tmp").as_path(), b"partial")?;

    assert_eq!(store.cleanup_expired_checkpoints()?, [2]);
    assert_eq!(store.latest_checkpoint().unwrap().checkpoint_id, 1);
    assert_eq!(fs::read(index.as_path())?, original);
    assert!(!dir.0.join("index.tmp").as_path().exists());
    assert!(!dir.0.join("chk-1/data.tmp").as_path().exists());
    assert!(dir.0.join("chk-1/_metadata").as_path().is_file());
    Ok(())
}

#[test]
fn recovery_repairs_a_corrupt_index_when_no_checkpoint_survives() -> Result<()> {
    let dir = Directory::new();
    let store = open(&dir, 1)?;
    store.add_checkpoint_and_subsume_oldest_one(payload(1))?;
    fs::remove_file(dir.0.join("chk-1/_metadata").as_path())?;
    assert!(store.recover()?.is_none());
    let index = dir.0.join("_index");
    let empty = fs::read(index.as_path())?;
    fs::write(index.as_path(), b"FCPI")?;
    assert!(store.recover()?.is_none());
    assert_eq!(fs::read(index.as_path())?, empty);
    Ok(())
}

#[test]
fn recovery_skips_incomplete_corrupt_and_misidentified_metadata() -> Result<()> {
    let dir = Directory::new();
    let store = open(&dir, 6)?;
    for id in 1..=6 {
        store.add_checkpoint_and_subsume_oldest_one(payload(id))?;
    }
    fs::remove_file(dir.0.join("chk-2/_metadata").as_path())?;
    let bad = dir.0.join("chk-3/_metadata");
    let mut bytes = fs::read(bad.as_path())?;
    bytes[10] ^= 0x20;
    fs::write(bad.as_path(), bytes)?;
    let error = load_checkpoint_metadata(&LocalFileSystem, &bad).unwrap_err();
    assert_eq!(error.code, ErrorCode::Checkpoint);
    assert!(error.message.contains("CRC32"));

    let foreign_path = dir.0.join("chk-4/_metadata");
    let mut foreign = load_checkpoint_metadata(&LocalFileSystem, &foreign_path)?;
    foreign.job_id = JobID::new();
    fs::write(
        foreign_path.as_path(),
        encode_checkpoint_metadata(&foreign)?,
    )?;
    fs::copy(
        dir.0.join("chk-1/_metadata").as_path(),
        dir.0.join("chk-5/_metadata").as_path(),
    )?;
    LocalFileSystem.delete(&dir.0.join("chk-6"), true)?;
    fs::write(dir.0.join("chk-6").as_path(), b"not a directory")?;
    LocalFileSystem.mkdirs(&dir.0.join("chk-7/_metadata"))?;
    LocalFileSystem.mkdirs(&dir.0.join("chk-8"))?;
    fs::write(dir.0.join("chk-8/.failed.tmp").as_path(), b"partial")?;
    assert_eq!(store.recover()?.unwrap().checkpoint_id, 1);
    assert_eq!(ids(&store), [1]);
    drop(store);
    assert_eq!(ids(&open(&dir, 6)?), [1]);
    Ok(())
}

#[test]
fn cleanup_and_shutdown_preserve_shared_task_owned_and_unrelated_files() -> Result<()> {
    let dir = Directory::new();
    let store = open(&dir, 2)?;
    for name in [
        "shared",
        "taskowned",
        "savepoint-2",
        "chk-invalid",
        "chk-1",
        "chk-12",
        "chk-3",
    ] {
        let path = dir.0.join(name);
        LocalFileSystem.mkdirs(&path.join("nested"))?;
        fs::write(path.join("nested/data").as_path(), b"contents")?;
    }
    store.add_checkpoint_and_subsume_oldest_one(payload(2))?;
    store.add_checkpoint_and_subsume_oldest_one(payload(4))?;
    assert!(!store.cleanup_aborted_checkpoint(2)?);
    assert!(store.cleanup_aborted_checkpoint(1)?);
    assert!(!store.cleanup_aborted_checkpoint(1)?);
    assert_eq!(store.cleanup_expired_checkpoints()?, [3, 12]);
    assert!(store.cleanup_expired_checkpoints()?.is_empty());
    assert_eq!(ids(&store), [2, 4]);
    for id in [1, 3, 12] {
        assert!(!dir.0.join(format!("chk-{id}")).as_path().exists());
    }
    store.shutdown(true)?;
    drop(store);
    assert!(dir.0.join("_index").as_path().is_file());
    let reopened = open(&dir, 2)?;
    assert_eq!(ids(&reopened), [2, 4]);
    reopened.shutdown(false)?;
    assert!(reopened.all_checkpoints().is_empty());
    assert!(reopened.latest_checkpoint().is_none());
    for name in ["chk-2", "chk-4", "_index"] {
        assert!(!dir.0.join(name).as_path().exists());
    }
    for name in ["shared", "taskowned", "savepoint-2", "chk-invalid"] {
        assert_eq!(
            fs::read(dir.0.join(name).join("nested/data").as_path())?,
            b"contents"
        );
    }
    Ok(())
}

// Map a non-local URI onto an isolated directory. Recovery must use the index
// here, and both publications must sync the exact temporary file they rename.
const BASE: &str = "test://job";

#[derive(Clone, Copy, PartialEq)]
enum Fault {
    ReadMetadata,
    Write,
    Sync,
    Rename(&'static str),
}

struct TestFs {
    root: FsPath,
    fault: Option<Fault>,
    synced: Arc<Mutex<Option<FsPath>>>,
}

impl TestFs {
    fn store(dir: &Directory, fault: Option<Fault>) -> Result<FsCompletedCheckpointStore> {
        let fs = Self {
            root: dir.0.clone(),
            fault,
            synced: Arc::default(),
        };
        FsCompletedCheckpointStore::new(Arc::new(fs), FsPath::new(BASE), JOB, 1)
    }

    fn local(&self, path: &FsPath) -> FsPath {
        self.root.join(path.as_path().strip_prefix(BASE).unwrap())
    }
}

struct TestOutput {
    stream: Box<dyn FsDataOutputStream>,
    path: FsPath,
    fault: Option<Fault>,
    synced: Arc<Mutex<Option<FsPath>>>,
}

impl Write for TestOutput {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.fault == Some(Fault::Write) {
            self.stream.write_all(&buf[..buf.len() / 2])?;
            return Err(io::Error::other("partial write"));
        }
        self.stream.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

impl FsDataOutputStream for TestOutput {
    fn position(&mut self) -> io::Result<u64> {
        self.stream.position()
    }

    fn sync(&mut self) -> io::Result<()> {
        if self.fault == Some(Fault::Sync) {
            return Err(io::Error::other("sync failed"));
        }
        self.stream.sync()?;
        *self.synced.lock() = Some(self.path.clone());
        Ok(())
    }
}

impl FileSystem for TestFs {
    fn open(&self, path: &FsPath) -> Result<Box<dyn FsDataInputStream>> {
        if self.fault == Some(Fault::ReadMetadata) && path.as_path().ends_with("_metadata") {
            return Err(RhError::new(ErrorCode::Io, "temporary read failure"));
        }
        LocalFileSystem.open(&self.local(path))
    }

    fn create(&self, path: &FsPath, overwrite: bool) -> Result<Box<dyn FsDataOutputStream>> {
        assert!(!overwrite);
        assert_eq!(path.as_path().extension().unwrap(), "tmp");
        Ok(Box::new(TestOutput {
            stream: LocalFileSystem.create(&self.local(path), overwrite)?,
            path: path.clone(),
            fault: self.fault,
            synced: self.synced.clone(),
        }))
    }

    fn exists(&self, path: &FsPath) -> Result<bool> {
        LocalFileSystem.exists(&self.local(path))
    }

    fn mkdirs(&self, path: &FsPath) -> Result<()> {
        LocalFileSystem.mkdirs(&self.local(path))
    }

    fn rename(&self, src: &FsPath, dst: &FsPath) -> Result<()> {
        assert_eq!(self.synced.lock().take().as_ref(), Some(src));
        assert_eq!(src.as_path().parent(), dst.as_path().parent());
        if matches!(self.fault, Some(Fault::Rename(name)) if dst.as_path().ends_with(name)) {
            return Err(RhError::new(ErrorCode::Io, "rename failed"));
        }
        LocalFileSystem.rename(&self.local(src), &self.local(dst))
    }

    fn delete(&self, path: &FsPath, recursive: bool) -> Result<()> {
        LocalFileSystem.delete(&self.local(path), recursive)
    }
}

#[test]
fn failed_publication_cleans_temps_and_preserves_previous_checkpoint() -> Result<()> {
    let dir = Directory::new();
    TestFs::store(&dir, None)?.add_checkpoint_and_subsume_oldest_one(payload(1))?;
    let index = dir.0.join("_index");
    let original = fs::read(index.as_path())?;
    for fault in [
        Fault::Write,
        Fault::Sync,
        Fault::Rename("_metadata"),
        Fault::Rename("_index"),
    ] {
        let store = TestFs::store(&dir, Some(fault))?;
        assert_eq!(ids(&store), [1]);
        let error = store
            .add_checkpoint_and_subsume_oldest_one(payload(2))
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Io);
        assert_eq!(ids(&store), [1]);
        assert_eq!(fs::read(index.as_path())?, original);
        assert!(dir.0.join("chk-1/_metadata").as_path().is_file());
        assert_eq!(fs::read_dir(dir.0.join("chk-2").as_path())?.count(), 0);
        assert_eq!(fs::read_dir(dir.0.as_path())?.count(), 3);
    }
    assert_eq!(ids(&TestFs::store(&dir, None)?), [1]);
    Ok(())
}

#[test]
fn failed_reads_and_replacements_leave_committed_metadata_recoverable() -> Result<()> {
    let dir = Directory::new();
    TestFs::store(&dir, None)?.add_checkpoint_and_subsume_oldest_one(stateful_payload(7))?;
    let path = dir.0.join("chk-7/_metadata");
    let original = fs::read(path.as_path())?;
    let error = TestFs::store(&dir, Some(Fault::ReadMetadata))
        .err()
        .unwrap();
    assert_eq!(error.code, ErrorCode::Io);
    let store = TestFs::store(&dir, Some(Fault::Rename("_metadata")))?;
    assert!(store
        .add_checkpoint_and_subsume_oldest_one(payload(7))
        .is_err());
    assert_eq!(fs::read(path.as_path())?, original);
    assert_eq!(fs::read_dir(dir.0.join("chk-7").as_path())?.count(), 1);
    assert_eq!(
        encode_checkpoint_metadata(&store.latest_checkpoint().unwrap())?,
        original
    );
    drop(store);

    let store = TestFs::store(&dir, None)?;
    assert_eq!(
        encode_checkpoint_metadata(&store.latest_checkpoint().unwrap())?,
        original
    );
    assert!(store
        .add_checkpoint_and_subsume_oldest_one(payload(7))?
        .is_none());
    assert_eq!(ids(&store), [7]);
    assert!(store.recover()?.unwrap().operator_states.is_empty());
    Ok(())
}

#[test]
fn index_only_recovery_validates_crc_and_job_id() -> Result<()> {
    let dir = Directory::new();
    TestFs::store(&dir, None)?.add_checkpoint_and_subsume_oldest_one(payload(7))?;
    let path = dir.0.join("_index");
    let mut data = fs::read(path.as_path())?;
    *data.last_mut().unwrap() ^= 1;
    fs::write(path.as_path(), data)?;
    assert!(TestFs::store(&dir, None)?.latest_checkpoint().is_none());

    let other = Directory::new();
    let mut foreign = payload(7);
    foreign.job_id = JobID::new();
    FsCompletedCheckpointStore::new(
        Arc::new(LocalFileSystem),
        other.0.clone(),
        foreign.job_id,
        1,
    )?
    .add_checkpoint_and_subsume_oldest_one(foreign)?;
    fs::copy(other.0.join("_index").as_path(), path.as_path())?;
    assert!(TestFs::store(&dir, None)?.latest_checkpoint().is_none());
    Ok(())
}

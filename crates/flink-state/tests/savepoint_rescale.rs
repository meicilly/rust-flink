mod support;

use flink_core::{
    state::v1, IntSerializer, JobID, KeyGroupRange, KeyGroupRangeAssignment as Assignment,
    OperatorID, SubtaskIndex,
};
use flink_state::*;
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsDataInputStream, FsDataOutputStream, FsPath, LocalFileSystem};
use std::{
    collections::{HashMap, HashSet},
    fs,
    sync::Arc,
};
use support::Directory;

const JOB: JobID = JobID::from_bytes([1; 16]);
const OP: OperatorID = OperatorID::from_bytes([2; 16]);
const MAX: u16 = 13;
const KEYS: std::ops::Range<i32> = -100..100;

fn payload(id: u64) -> CompletedCheckpointPayload {
    CompletedCheckpointPayload {
        job_id: JOB,
        checkpoint_id: id,
        timestamp: 10,
        completion_timestamp: 20,
        operator_states: Default::default(),
    }
}

fn open(base: &FsPath, retained: usize) -> Result<FsCompletedCheckpointStore> {
    FsCompletedCheckpointStore::new(Arc::new(LocalFileSystem), base.clone(), JOB, retained)
}

#[test]
fn savepoint_is_atomic_typed_and_loadable_without_an_index() -> Result<()> {
    let dir = Directory::new();
    let base = dir.0.join("checkpoints");
    let target = dir.0.join("exports/chk-42");
    let path = target.join("_metadata");
    let store = open(&base, 1)?;
    let saved = store.save_savepoint(payload(7), &target)?;
    assert_eq!(saved.external_pointer, target.as_path().to_str().unwrap());
    let mut bytes = fs::read(path.as_path())?;
    assert!(
        matches!(saved.metadata_handle, StreamStateHandle::File { path: p, size }
        if p == path && size == bytes.len() as u64)
    );
    assert_eq!(fs::read_dir(target.as_path())?.count(), 1);
    assert_eq!(&bytes[..8], b"FCPM\0\0\0\x02");
    let (kind, decoded) = decode_checkpoint_metadata_with_type(&bytes)?;
    assert!(kind.is_savepoint());
    assert_eq!(encode_checkpoint_metadata_with_type(&decoded, kind)?, bytes);
    assert!(store.save_savepoint(payload(8), &target).is_err());
    drop(store);
    assert!(!base.join("_index").as_path().exists());
    assert!(open(&base, 1)?.latest_checkpoint().is_none());
    let loaded = load_savepoint(&LocalFileSystem, &target)?;
    assert_eq!(loaded.checkpoint_id, 7);
    assert_eq!(loaded.job_id, JOB);
    assert_eq!(loaded.external_pointer, saved.external_pointer);
    let access = FsCheckpointStorageAccess::new(Arc::new(LocalFileSystem), base, None, 128, 0);
    let resolved = access.resolve_checkpoint(&loaded.external_pointer)?;
    assert_eq!(resolved.state_size(), bytes.len() as u64);

    bytes[8] ^= 1; // Even the type tag is covered by the checksum.
    fs::write(path.as_path(), bytes)?;
    let error = load_savepoint(&LocalFileSystem, &target).unwrap_err();
    assert_eq!(error.code, ErrorCode::Checkpoint);
    assert!(error.message.contains("CRC32"));
    assert!(dispose_savepoint(&LocalFileSystem, &target).is_err());
    assert!(path.as_path().exists());
    Ok(())
}

#[test]
fn savepoint_is_exempt_from_all_periodic_checkpoint_cleanup() -> Result<()> {
    let dir = Directory::new();
    // Exercise discovery as well as retention by using a checkpoint-shaped name.
    let target = dir.0.join("chk-99");
    let store = open(&dir.0, 2)?;
    store.save_savepoint(payload(99), &target)?;
    assert!(store.all_checkpoints().is_empty());
    for id in 1..=5 {
        let old = store.add_checkpoint_and_subsume_oldest_one(payload(id))?;
        assert_eq!(old.map(|c| c.checkpoint_id), (id > 2).then(|| id - 2));
        assert_eq!(load_savepoint(&LocalFileSystem, &target)?.checkpoint_id, 99);
    }
    let periodic = dir.0.join("chk-5");
    let bytes = fs::read(periodic.join("_metadata").as_path())?;
    assert_eq!(&bytes[..8], b"FCPM\0\0\0\x01");
    assert_eq!(CheckpointType::default(), CheckpointType::Checkpoint);
    assert_eq!(
        decode_checkpoint_metadata_with_type(&bytes)?.0,
        CheckpointType::Checkpoint
    );
    assert!(load_savepoint(&LocalFileSystem, &periodic).is_err());
    assert!(dispose_savepoint(&LocalFileSystem, &periodic).is_err());
    drop(store);

    let store = open(&dir.0, 2)?;
    assert_eq!(store.latest_checkpoint().unwrap().checkpoint_id, 5);
    assert_eq!(store.all_checkpoints().len(), 2);
    assert!(store.cleanup_expired_checkpoints()?.is_empty());
    assert!(!store.cleanup_aborted_checkpoint(99)?);
    assert!(store
        .add_checkpoint_and_subsume_oldest_one(payload(99))
        .is_err());
    let metadata = target.join("_metadata");
    let original = fs::read(metadata.as_path())?;
    let mut damaged = original.clone();
    *damaged.last_mut().unwrap() ^= 1;
    fs::write(metadata.as_path(), damaged)?;
    assert!(load_savepoint(&LocalFileSystem, &target).is_err());
    assert!(store.cleanup_expired_checkpoints()?.is_empty());
    assert!(metadata.as_path().exists());
    fs::write(metadata.as_path(), original)?;
    store.shutdown(false)?;
    assert!(!periodic.as_path().exists());
    assert!(!dir.0.join("_index").as_path().exists());
    assert_eq!(load_savepoint(&LocalFileSystem, &target)?.checkpoint_id, 99);
    dispose_savepoint(&LocalFileSystem, &target)?;
    assert!(!target.as_path().exists());
    Ok(())
}

#[test]
fn invalid_savepoint_targets_and_foreign_jobs_do_not_change_the_store() -> Result<()> {
    let dir = Directory::new();
    let store = open(&dir.0, 1)?;
    for target in [
        dir.0.clone(),
        dir.0.join("_index"),
        dir.0.join("chk-7/nested"),
    ] {
        assert_eq!(
            store.save_savepoint(payload(1), &target).unwrap_err().code,
            ErrorCode::Config
        );
    }
    let mut foreign = payload(1);
    foreign.job_id = JobID::new();
    assert!(store.save_savepoint(foreign, &dir.0.join("sp")).is_err());
    assert_eq!(fs::read_dir(dir.0.as_path())?.count(), 0);
    #[cfg(unix)]
    {
        store.add_checkpoint_and_subsume_oldest_one(payload(7))?;
        std::os::unix::fs::symlink("chk-7", dir.0.join("alias").as_path())?;
        let nested = dir.0.join("alias/savepoint");
        assert_eq!(
            store.save_savepoint(payload(8), &nested).unwrap_err().code,
            ErrorCode::Config
        );
        assert!(!nested.as_path().exists());
    }
    Ok(())
}

struct FailMetadataRename;

impl FileSystem for FailMetadataRename {
    fn open(&self, path: &FsPath) -> Result<Box<dyn FsDataInputStream>> {
        LocalFileSystem.open(path)
    }
    fn create(&self, path: &FsPath, overwrite: bool) -> Result<Box<dyn FsDataOutputStream>> {
        assert!(!overwrite);
        assert_eq!(path.as_path().extension().unwrap(), "tmp");
        LocalFileSystem.create(path, overwrite)
    }
    fn exists(&self, path: &FsPath) -> Result<bool> {
        LocalFileSystem.exists(path)
    }
    fn mkdirs(&self, path: &FsPath) -> Result<()> {
        LocalFileSystem.mkdirs(path)
    }
    fn rename(&self, src: &FsPath, dst: &FsPath) -> Result<()> {
        assert_eq!(src.as_path().parent(), dst.as_path().parent());
        if dst.as_path().ends_with("_metadata") {
            assert!(load_checkpoint_metadata_with_type(self, src)?
                .0
                .is_savepoint());
            return Err(RhError::new(ErrorCode::Io, "failed to publish metadata"));
        }
        LocalFileSystem.rename(src, dst)
    }
    fn delete(&self, path: &FsPath, recursive: bool) -> Result<()> {
        LocalFileSystem.delete(path, recursive)
    }
}

#[test]
fn failed_publication_removes_temporary_and_copied_files_only() -> Result<()> {
    let dir = Directory::new();
    let store =
        FsCompletedCheckpointStore::new(Arc::new(FailMetadataRename), dir.0.clone(), JOB, 1)?;
    let original = dir.0.join("original");
    fs::write(original.as_path(), b"data")?;
    let target = dir.0.join("sp");
    let mut report = payload(7);
    let state = OperatorSubtaskState {
        raw_operator_state: vec![OperatorStateHandle {
            state_name_to_partition_offsets: Default::default(),
            delegate: StreamStateHandle::File {
                path: original.clone(),
                size: 4,
            },
        }],
        ..Default::default()
    };
    report
        .operator_states
        .insert(OP, [(SubtaskIndex(0), state)].into());
    assert_eq!(
        store.save_savepoint(report, &target).unwrap_err().code,
        ErrorCode::Io
    );
    assert_eq!(fs::read_dir(target.as_path())?.count(), 0);
    assert_eq!(fs::read(original.as_path())?, b"data");
    Ok(())
}

fn range(p: u16, index: u16) -> Result<KeyGroupRange> {
    Assignment::compute_key_group_range_for_operator_index(MAX.into(), p.into(), index.into())
}

fn heap(
    key_group_range: KeyGroupRange,
    restore_handles: Vec<Arc<dyn KeyedStateHandle>>,
) -> Result<HashMapKeyedStateBackend<i32>> {
    HashMapStateBackend::default().create_keyed_state_backend(KeyedBackendParameters {
        operator_id: OP,
        key_group_range,
        max_parallelism: MAX.into(),
        key_serializer: Arc::new(IntSerializer),
        memory_manager: Arc::new(MemoryManager::new(1024)),
        restore_handles,
    })
}

async fn snapshot<B: SnapshotStrategy>(
    backend: &mut B,
    factory: Arc<dyn CheckpointStreamFactory>,
) -> Result<B::Handle> {
    let barrier = CheckpointBarrier {
        id: 7,
        timestamp: 10,
        options: BarrierOptions::Aligned,
    };
    let frozen = backend.sync_prepare_resources(barrier.id)?;
    match backend.async_snapshot(frozen, barrier, factory).await? {
        SnapshotResult::Snapshot {
            job_manager_owned_snapshot,
            ..
        } => Ok(job_manager_owned_snapshot),
        SnapshotResult::Empty => panic!("expected a nonempty snapshot"),
    }
}

async fn verify_rescale(old: u16, new: u16) -> Result<()> {
    let dir = Directory::new();
    let store = open(&dir.0, 1)?;
    let original = dir.0.join("chk-7");
    let target = dir.0.join("savepoint-7");
    let factory = Arc::new(FsCheckpointStreamFactory::new(
        Arc::new(LocalFileSystem),
        original.clone(),
        dir.0.join("shared"),
        128,
        0,
    ));
    let int = || Arc::new(IntSerializer);
    let values = v1::ValueStateDescriptor::new("values", int());
    let split = v1::ListStateDescriptor::new("split", int());
    let union = v1::ListStateDescriptor::new("union", int());
    let broadcast = v1::MapStateDescriptor::new("broadcast", int(), int());
    let mut report = payload(7);
    for index in (0..old).rev() {
        let source = range(old, index)?;
        let mut keyed = heap(source, vec![])?;
        let value = keyed.get_value_state(0, int(), &values)?;
        for key in KEYS {
            if source.contains(Assignment::assign_to_key_group(&key, MAX.into())?) {
                keyed.set_current_key(key)?;
                value.update(3 * key + 1)?;
            }
        }
        let mut operator = DefaultOperatorStateBackend::default();
        let i = i32::from(index);
        operator
            .get_list_state(&split)?
            .update(vec![2 * i, 2 * i + 1])?;
        operator.get_union_list_state(&union)?.add(i)?;
        operator.get_broadcast_state(&broadcast)?.put(i, 100 + i)?;
        let keyed = snapshot(&mut keyed, factory.clone()).await?;
        let operator = snapshot(&mut operator, factory.clone()).await?;
        let state = OperatorSubtaskState {
            managed_keyed_state: vec![keyed.clone()],
            raw_keyed_state: vec![keyed],
            managed_operator_state: vec![operator.clone()],
            raw_operator_state: vec![operator],
            ..Default::default()
        };
        report
            .operator_states
            .entry(OP)
            .or_default()
            .insert(SubtaskIndex(index.into()), state);
    }
    // A second, unkeyed operator has its own parallelism.
    let other = OperatorID::from_bytes([3; 16]);
    report.operator_states.insert(other, Default::default());
    store.add_checkpoint_and_subsume_oldest_one(report.clone())?;
    store.save_savepoint(report, &target)?;
    store.add_checkpoint_and_subsume_oldest_one(payload(8))?;
    store.shutdown(false)?;
    drop(store);
    assert!(!original.as_path().exists());
    // Managed and raw handles to the same files share the savepoint's copies.
    assert_eq!(
        fs::read_dir(target.as_path())?.count(),
        2 * usize::from(old) + 1
    );
    let loaded = load_savepoint(&LocalFileSystem, &target)?;
    let targets = rescale_operator_states(
        &loaded.operator_states,
        MAX,
        &[(OP, new), (other, 1)].into(),
    )?;
    assert_eq!(targets[&other].len(), 1);
    assert_eq!(targets[&OP].len(), usize::from(new));
    let mut seen = HashSet::new();
    let mut groups = Vec::new();
    for index in 0..new {
        let state = &targets[&OP][&SubtaskIndex(index.into())];
        let expected = range(new, index)?;
        for handles in [&state.managed_keyed_state, &state.raw_keyed_state] {
            assert!(handles
                .iter()
                .flat_map(|h| h.key_group_range().iter())
                .eq(expected.iter()));
        }
        groups.extend(expected.iter());
        let mut restored = heap(expected, state.managed_keyed_state.clone())?;
        let value = restored.get_value_state(0, int(), &values)?;
        for key in KEYS {
            let owner = Assignment::assign_key_to_parallel_operator(&key, MAX.into(), new.into())?;
            if owner == i32::from(index) {
                restored.set_current_key(key)?;
                assert_eq!(value.value()?, Some(3 * key + 1));
                assert!(seen.insert(key));
            } else {
                assert!(restored.set_current_key(key).is_err());
            }
        }

        let expected_split: Vec<_> = (0..old)
            .filter(|i| i % new == index)
            .map(i32::from)
            .flat_map(|i| [2 * i, 2 * i + 1])
            .collect();
        for handles in [&state.managed_operator_state, &state.raw_operator_state] {
            let mut restored =
                DefaultOperatorStateBackend::new(Arc::new(LocalFileSystem), handles.clone())?;
            assert_eq!(restored.get_list_state(&split)?.get()?, expected_split);
            assert!(restored
                .get_union_list_state(&union)?
                .get()?
                .into_iter()
                .eq(0..i32::from(old)));
            assert!(restored
                .get_broadcast_state(&broadcast)?
                .entries()?
                .into_iter()
                .eq((0..i32::from(old)).map(|i| (i, 100 + i))));
        }
    }
    assert!(groups.into_iter().eq(0..i32::from(MAX)));
    assert_eq!(seen.len(), KEYS.len());
    dispose_savepoint(&LocalFileSystem, &target)?;
    assert!(!target.as_path().exists());
    Ok(())
}

#[tokio::test]
async fn scale_up_restores_every_key_and_mixed_operator_modes() -> Result<()> {
    verify_rescale(2, 4).await
}

#[tokio::test]
async fn scale_down_restores_every_key_and_mixed_operator_modes() -> Result<()> {
    verify_rescale(4, 2).await
}

#[tokio::test]
async fn uneven_rescale_splits_and_combines_source_ranges() -> Result<()> {
    verify_rescale(3, 5).await
}

fn sources(handles: Vec<Arc<dyn KeyedStateHandle>>) -> HashMap<SubtaskIndex, OperatorSubtaskState> {
    handles
        .into_iter()
        .enumerate()
        .map(|(i, h)| {
            let state = OperatorSubtaskState {
                managed_keyed_state: vec![h],
                ..Default::default()
            };
            (SubtaskIndex(i as u32), state)
        })
        .collect()
}

#[test]
fn incremental_files_retain_manifest_ranges_and_cover_each_target_once() -> Result<()> {
    let mut handles = Vec::new();
    for i in 0..2 {
        let handle = IncrementalRemoteKeyedStateHandle {
            backend_identifier: [i as u8; 16],
            range: range(2, i)?,
            checkpoint_id: 7,
            shared_state: vec![HandleAndLocalPath {
                handle: StreamStateHandle::Inline(b"segment".as_slice().into()),
                local_path: "file.sst".into(),
            }],
            private_state: vec![],
            meta_state_handle: StreamStateHandle::Inline(b"manifest".as_slice().into()),
            persisted_size_of_this_checkpoint: 8,
        };
        handles.push(Arc::new(handle) as Arc<dyn KeyedStateHandle>);
    }
    let remapped = rescale_operator_state(&sources(handles), MAX, 3)?;
    for i in 0..3 {
        let target = range(3, i)?;
        let mut groups = Vec::new();
        for part in &remapped[&SubtaskIndex(i.into())].managed_keyed_state {
            let remote = part.as_incremental_remote().unwrap();
            let original = range(2, remote.backend_identifier[0].into())?;
            assert_eq!(remote.range, original);
            assert_eq!(remote.shared_state[0].local_path, "file.sst");
            let selected = original.intersection(target);
            assert!(!selected.is_empty());
            groups.extend(selected.iter());
        }
        assert!(groups.into_iter().eq(target.iter()));
    }
    Ok(())
}

#[test]
fn invalid_parallelism_and_missing_operator_targets_are_configuration_errors() {
    for (max, p) in [(0, 1), (MAX, 0), (MAX, MAX + 1), (u16::MAX, 1)] {
        let error = rescale_operator_state(&HashMap::new(), max, p).unwrap_err();
        assert_eq!(error.code, ErrorCode::Config);
    }
    let states = [(OP, HashMap::new())].into();
    for targets in [HashMap::new(), [(OperatorID::new(), 1)].into()] {
        let error = rescale_operator_states(&states, MAX, &targets).unwrap_err();
        assert_eq!(error.code, ErrorCode::Config);
    }
}

#[test]
fn invalid_or_partial_source_coverage_is_rejected_before_restore() -> Result<()> {
    let full = |start, end| -> Arc<dyn KeyedStateHandle> {
        Arc::new(KeyGroupsStateHandle {
            range: KeyGroupRange::new(start, end).unwrap(),
            offsets: (start..=end).map(|i| i as u64).collect(),
            delegate: StreamStateHandle::Inline(Default::default()),
        })
    };
    let malformed = Arc::new(KeyGroupsStateHandle {
        range: range(1, 0)?,
        offsets: vec![0],
        delegate: StreamStateHandle::Inline(Default::default()),
    });
    for handles in [
        vec![full(0, 13)],
        vec![full(0, 7), full(7, 12)],
        vec![full(0, 12), full(0, 12)],
        vec![full(0, 4), full(6, 12)],
        vec![full(0, 11)],
        vec![malformed],
    ] {
        let error = rescale_operator_state(&sources(handles), MAX, 4).unwrap_err();
        assert_eq!(error.code, ErrorCode::Checkpoint);
    }
    let mut raw = sources(vec![full(0, 12)]);
    raw.get_mut(&SubtaskIndex(0)).unwrap().raw_keyed_state = vec![full(0, 12), full(0, 12)];
    assert_eq!(
        rescale_operator_state(&raw, MAX, 4).unwrap_err().code,
        ErrorCode::Checkpoint
    );
    Ok(())
}

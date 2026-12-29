use flink_core::{
    IntSerializer, JobID, KeyGroupRange, KeyGroupRangeAssignment as Assignment,
    ListStateDescriptor, MapStateDescriptor, OperatorID, Serializer, SubtaskIndex,
    ValueStateDescriptor,
};
use flink_state::{
    load_savepoint,
    storage::{deserialize, StateData},
    BarrierOptions, CheckpointBarrier, CheckpointStreamFactory, CompletedCheckpointPayload,
    DefaultOperatorStateBackend, FsCheckpointStreamFactory, FsCompletedCheckpointStore,
    HashMapStateBackend, KeyedBackendParameters, KeyedStateBackend, KeyedStateHandle,
    MemoryManager, OperatorStateBackend, OperatorSubtaskState, SnapshotResult, SnapshotStrategy,
    StateBackend, StreamStateHandle,
};
use flink_state_processing_api::{
    api::{
        functions::{KeyedStateContext, KeyedStateReaderFunction},
        runtime::{OperatorState, SavepointLoader},
    },
    OperatorIdentifier, SavepointReader, SavepointWriter,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{fs, sync::Arc};

const MAX: i32 = 8;
const JOB: JobID = JobID::from_bytes([5; 16]);
const KEYS: [i32; 4] = [-1, 0, 1, 42];

struct Directory(FsPath);

impl Directory {
    fn new() -> Result<Self> {
        let path = FsPath::new(env!("CARGO_MANIFEST_DIR")).join(format!(".test-{}", JobID::new()));
        fs::create_dir(path.as_path())?;
        Ok(Self(path))
    }

    fn store(&self) -> Result<FsCompletedCheckpointStore> {
        FsCompletedCheckpointStore::new(
            Arc::new(LocalFileSystem),
            self.0.join("checkpoints"),
            JOB,
            1,
        )
    }

    fn factory(&self, inline: bool) -> Arc<dyn CheckpointStreamFactory> {
        Arc::new(FsCheckpointStreamFactory::new(
            Arc::new(LocalFileSystem),
            self.0.join("source"),
            self.0.join("shared"),
            1024,
            if inline { usize::MAX } else { 0 },
        ))
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(self.0.as_path());
    }
}

fn int() -> Serializer<i32> {
    Arc::new(IntSerializer)
}

fn payload(id: OperatorID, state: OperatorState) -> CompletedCheckpointPayload {
    CompletedCheckpointPayload {
        job_id: JOB,
        checkpoint_id: 7,
        timestamp: 100,
        completion_timestamp: 105,
        operator_states: [(id, state)].into(),
    }
}

async fn snapshot<B: SnapshotStrategy>(
    backend: &mut B,
    factory: Arc<dyn CheckpointStreamFactory>,
) -> Result<B::Handle> {
    let barrier = CheckpointBarrier {
        id: 7,
        timestamp: 100,
        options: BarrierOptions::Aligned,
    };
    let resources = backend.sync_prepare_resources(barrier.id)?;
    match backend.async_snapshot(resources, barrier, factory).await? {
        SnapshotResult::Snapshot {
            job_manager_owned_snapshot,
            ..
        } => Ok(job_manager_owned_snapshot),
        SnapshotResult::Empty => panic!("expected state"),
    }
}

async fn keyed_snapshot(
    id: OperatorID,
    range: KeyGroupRange,
    factory: Arc<dyn CheckpointStreamFactory>,
) -> Result<Arc<dyn KeyedStateHandle>> {
    let mut backend =
        HashMapStateBackend::default().create_keyed_state_backend(KeyedBackendParameters {
            operator_id: id,
            key_group_range: range,
            max_parallelism: MAX,
            key_serializer: int(),
            memory_manager: Arc::new(MemoryManager::new(1024)),
            restore_handles: vec![],
        })?;
    let desc = ValueStateDescriptor::new("count", int());
    let first = backend.get_value_state(0, int(), &desc)?;
    let second = backend.get_value_state(1, int(), &desc)?;
    let list = backend.get_list_state(0, int(), &ListStateDescriptor::new("history", int()))?;
    let map = backend.get_map_state(0, int(), &MapStateDescriptor::new("lookup", int(), int()))?;
    for key in KEYS {
        if range.contains(Assignment::assign_to_key_group(&key, MAX)?) {
            backend.set_current_key(key)?;
            first.update(2 * key)?;
            second.update(3 * key)?;
            list.update(vec![key, key + 1])?;
            map.put(key, key + 2)?;
        }
    }
    snapshot(&mut backend, factory).await
}

async fn subtasks(dir: &Directory, id: OperatorID) -> Result<OperatorState> {
    let mut subtasks = OperatorState::new();
    for index in [1, 0] {
        let factory = dir.factory(index == 0);
        let range = Assignment::compute_key_group_range_for_operator_index(MAX, 2, index)?;
        let keyed = keyed_snapshot(id, range, factory.clone()).await?;
        let mut backend = DefaultOperatorStateBackend::default();
        backend
            .get_list_state(&ListStateDescriptor::new("list", int()))?
            .update(vec![index, 999, index + 2])?;
        backend
            .get_union_list_state(&ListStateDescriptor::new("union", int()))?
            .update(vec![4, index + 5])?;
        backend
            .get_broadcast_state(&MapStateDescriptor::new("rules", int(), int()))?
            .put_all(vec![(7, 8), (1, 2)])?;
        let mut operator = snapshot(&mut backend, factory).await?;
        // Only two of the three split partitions belong to this subtask.
        operator
            .state_name_to_partition_offsets
            .get_mut("list")
            .unwrap()
            .offsets
            .remove(1);
        subtasks.insert(
            SubtaskIndex(index as u32),
            OperatorSubtaskState {
                managed_keyed_state: vec![keyed.clone()],
                managed_operator_state: vec![operator.clone()],
                raw_keyed_state: vec![keyed],
                raw_operator_state: vec![operator],
                ..Default::default()
            },
        );
    }
    Ok(subtasks)
}

struct Counts;

impl KeyedStateReaderFunction<(i32, i32)> for Counts {
    fn read_key(
        &mut self,
        key: &[u8],
        ctx: &KeyedStateContext,
        out: &mut Vec<(i32, i32)>,
    ) -> Result<()> {
        let key = deserialize(&int(), key)?;
        assert_eq!(ctx.key_group, Assignment::assign_to_key_group(&key, MAX)?);
        assert_eq!(ctx.entries.len(), 4);
        let namespace = 0i32.to_be_bytes();
        let Some(StateData::Scalar(Some(count))) = ctx.get("count", &namespace) else {
            panic!()
        };
        let Some(StateData::Scalar(Some(other))) = ctx.get("count", &1i32.to_be_bytes()) else {
            panic!()
        };
        let Some(StateData::List(history)) = ctx.get("history", &namespace) else {
            panic!()
        };
        let Some(StateData::Map(lookup)) = ctx.get("lookup", &namespace) else {
            panic!()
        };
        assert_eq!(deserialize(&int(), other)?, 3 * key);
        assert_eq!(deserialize(&int(), &history[1])?, key + 1);
        assert_eq!(
            deserialize(&int(), &lookup[key.to_be_bytes().as_slice()])?,
            key + 2
        );
        out.push((key, deserialize(&int(), count)?));
        Ok(())
    }
}

#[tokio::test]
async fn reads_native_savepoint_by_uid_and_hash_across_subtasks() -> Result<()> {
    let dir = Directory::new()?;
    let uid = OperatorIdentifier::for_uid("running-counts");
    let id = uid.get_operator_id();
    let hash = OperatorIdentifier::for_uid_hash(id.to_string())?;
    let target = dir.0.join("savepoint");
    dir.store()?
        .save_savepoint(payload(id, subtasks(&dir, id).await?), &target)?;
    let reader = SavepointReader::read(format!("file://{}", target.as_path().display()))?;
    assert_eq!(reader.metadata().get_max_parallelism(), MAX);
    let state = reader.get_operator_state(&hash)?;
    assert!(matches!(
        state[&SubtaskIndex(0)].managed_operator_state[0].delegate,
        StreamStateHandle::Inline(_)
    ));
    assert!(matches!(
        state[&SubtaskIndex(1)].managed_operator_state[0].delegate,
        StreamStateHandle::File { .. }
    ));
    let mut counts = reader.read_keyed_state(&uid, Counts)?;
    counts.sort_unstable();
    assert_eq!(counts, KEYS.map(|k| (k, 2 * k)));
    let list = ListStateDescriptor::new("list", int());
    let union = ListStateDescriptor::new("union", int());
    let rules = MapStateDescriptor::new("rules", int(), int());
    assert_eq!(reader.read_list_state(&hash, &list)?, [0, 2, 1, 3]);
    assert_eq!(reader.read_union_state(&uid, &union)?, [4, 5, 4, 6]);
    assert_eq!(
        reader.read_broadcast_state(&hash, &rules)?,
        [(1, 2), (7, 8)]
    );
    assert!(reader.read_list_state(&uid, &union).is_err());
    assert!(reader.read_union_state(&uid, &list).is_err());
    assert!(reader
        .read_broadcast_state(&uid, &MapStateDescriptor::new("list", int(), int()))
        .is_err());
    Ok(())
}

#[tokio::test]
async fn bootstrap_and_rename_copy_state_and_preserve_checkpoint_identity() -> Result<()> {
    let dir = Directory::new()?;
    let old = OperatorIdentifier::for_uid("old");
    let new = OperatorIdentifier::for_uid_hash("abcdef0123456789abcdef0123456789")?;
    let original = dir.0.join("original");
    let target = dir.0.join("renamed");
    let mut writer = SavepointWriter::new_savepoint(MAX)?;
    writer.with_operator(&old, subtasks(&dir, old.get_operator_id()).await?)?;
    assert_eq!(writer.metadata().get_new_operators().len(), 1);
    writer.write(original.as_path())?;
    let original_checkpoint = load_savepoint(&LocalFileSystem, &original)?;
    fs::remove_dir_all(dir.0.join("source").as_path())?;
    assert_eq!(
        SavepointReader::read(original.as_path())?
            .read_keyed_state(&old, Counts)?
            .len(),
        KEYS.len()
    );

    let mut edit = SavepointWriter::from_existing_savepoint(original.as_path())?;
    edit.change_operator_identifier(&old, &new)?
        .write(target.as_path())?;
    assert!(edit.write(target.as_path()).is_err());
    fs::remove_dir_all(original.as_path())?;
    let saved = load_savepoint(&LocalFileSystem, &target)?;
    assert_eq!(saved.job_id, original_checkpoint.job_id);
    assert_eq!(saved.checkpoint_id, original_checkpoint.checkpoint_id);
    assert_eq!(saved.external_pointer, target.as_path().to_str().unwrap());
    assert_eq!(
        saved.metadata_handle.state_size(),
        fs::metadata(target.join("_metadata").as_path())?.len()
    );
    assert_eq!(saved.operator_states.len(), 1);
    let reader = SavepointReader::read(target.as_path())?;
    assert!(reader.get_operator_state(&old).is_err());
    let mut counts = reader.read_keyed_state(&new, Counts)?;
    counts.sort_unstable();
    assert_eq!(counts, KEYS.map(|k| (k, 2 * k)));
    assert_eq!(
        reader.read_list_state(&new, &ListStateDescriptor::new("list", int()))?,
        [0, 2, 1, 3]
    );
    let state = &reader.get_operator_state(&new)?[&SubtaskIndex(1)];
    assert_eq!(state.raw_keyed_state.len(), 1);
    assert_eq!(state.raw_operator_state.len(), 1);
    Ok(())
}

#[test]
fn removal_can_write_an_empty_savepoint_and_leaves_the_source_unchanged() -> Result<()> {
    let dir = Directory::new()?;
    let uid = OperatorIdentifier::for_uid("remove-me");
    let hash = OperatorIdentifier::for_uid_hash(uid.get_operator_id().to_string())?;
    let source = dir.0.join("original");
    let target = dir.0.join("edited");
    dir.store()?.save_savepoint(
        payload(uid.get_operator_id(), OperatorState::new()),
        &source,
    )?;
    let mut writer = SavepointWriter::from_existing_savepoint(source.as_path())?;
    writer.remove_operator(&hash)?;
    assert!(writer
        .metadata()
        .get_removed_operators()
        .contains(&uid.get_operator_id()));
    assert!(writer.metadata().get_existing_operators().is_empty());
    writer.write(target.as_path())?;
    let reader = SavepointReader::read(target.as_path())?;
    assert_eq!(
        reader.read_keyed_state(&uid, Counts).unwrap_err().code,
        ErrorCode::State
    );
    let saved = load_savepoint(&LocalFileSystem, &target)?;
    assert!(saved.operator_states.is_empty());
    assert_eq!(
        (
            saved.job_id,
            saved.checkpoint_id,
            saved.timestamp,
            saved.completion_timestamp
        ),
        (JOB, 7, 100, 105)
    );
    SavepointLoader::load_savepoint_metadata(source.as_path())?.get_operator_state(&uid)?;
    Ok(())
}

#[tokio::test]
async fn a_missing_state_file_blocks_publication_until_its_operator_is_removed() -> Result<()> {
    let dir = Directory::new()?;
    let broken = OperatorIdentifier::for_uid("broken");
    let keep = OperatorIdentifier::for_uid("keep");
    let source = dir.0.join("original");
    let target = dir.0.join("recovered");
    let id = broken.get_operator_id();
    let mut checkpoint = payload(id, subtasks(&dir, id).await?);
    checkpoint
        .operator_states
        .insert(keep.get_operator_id(), OperatorState::new());
    let saved = dir.store()?.save_savepoint(checkpoint, &source)?;
    let subtask = &saved.operator_states[&id][&SubtaskIndex(1)];
    let StreamStateHandle::File { path, .. } = &subtask.managed_operator_state[0].delegate else {
        panic!("expected file-backed state")
    };
    fs::remove_file(path.as_path())?;
    let unrelated = dir.0.join("unrelated.tmp");
    fs::write(unrelated.as_path(), b"keep")?;
    let mut writer = SavepointWriter::from_existing_savepoint(source.as_path())?;
    assert!(writer.write(target.as_path()).is_err());
    assert!(!target.join("_metadata").as_path().exists());
    writer.remove_operator(&broken)?.write(target.as_path())?;
    let reader = SavepointReader::read(target.as_path())?;
    assert!(reader.get_operator_state(&broken).is_err());
    assert!(reader.get_operator_state(&keep)?.is_empty());
    assert_eq!(fs::read(unrelated.as_path())?, b"keep");
    Ok(())
}

#[test]
fn duplicate_identifiers_fail_and_simultaneous_renames_can_swap() -> Result<()> {
    let dir = Directory::new()?;
    let a = OperatorIdentifier::for_uid("a");
    let b = OperatorIdentifier::for_uid("b");
    let target = dir.0.join("swap");
    let mut writer = SavepointWriter::new_savepoint(2)?;
    writer.with_operator(
        &a,
        [(SubtaskIndex(0), OperatorSubtaskState::default())].into(),
    )?;
    let hash = OperatorIdentifier::for_uid_hash(a.get_operator_id().to_string())?;
    assert!(writer.with_operator(&hash, OperatorState::new()).is_err());
    writer
        .with_operator(&b, OperatorState::new())?
        .change_operator_identifier(&hash, &b)?;
    assert!(writer.write(target.as_path()).is_err());
    assert!(!target.as_path().exists());
    writer
        .change_operator_identifier(&b, &a)?
        .write(target.as_path())?;
    let reader = SavepointReader::read(target.as_path())?;
    assert!(reader.get_operator_state(&a)?.is_empty());
    assert_eq!(reader.get_operator_state(&b)?.len(), 1);
    Ok(())
}

#[test]
fn rejects_missing_paths_operators_and_periodic_checkpoints() -> Result<()> {
    let dir = Directory::new()?;
    let missing = dir.0.join("missing");
    assert!(SavepointReader::read(missing.as_path()).is_err());
    assert!(SavepointWriter::from_existing_savepoint(missing.as_path()).is_err());
    let uid = OperatorIdentifier::for_uid("absent");
    let mut writer = SavepointWriter::new_savepoint(8)?;
    assert!(writer.remove_operator(&uid).is_err());
    assert!(writer
        .change_operator_identifier(&uid, &OperatorIdentifier::for_uid("other"))
        .is_err());
    let saved = dir.0.join("empty");
    writer.write(saved.as_path())?;
    let reader = SavepointReader::read(saved.as_path())?;
    let err = reader
        .read_list_state(&uid, &ListStateDescriptor::new("list", int()))
        .unwrap_err();
    assert!(err.message.contains("absent"));

    dir.store()?.add_checkpoint_and_subsume_oldest_one(payload(
        uid.get_operator_id(),
        OperatorState::new(),
    ))?;
    let checkpoint = dir.0.join("checkpoints/chk-7");
    assert_eq!(
        SavepointReader::read(checkpoint.as_path())
            .unwrap_err()
            .code,
        ErrorCode::Checkpoint
    );
    assert!(SavepointWriter::from_existing_savepoint(checkpoint.as_path()).is_err());
    Ok(())
}

#[test]
fn max_parallelism_bounds_are_inclusive() -> Result<()> {
    for max in [1, 32_768] {
        assert_eq!(
            SavepointWriter::new_savepoint(max)?
                .metadata()
                .get_max_parallelism(),
            max
        );
    }
    for max in [-1, 0, 32_769] {
        assert_eq!(
            SavepointWriter::new_savepoint(max).unwrap_err().code,
            ErrorCode::Config
        );
    }
    Ok(())
}

fn keyed_only(handle: Arc<dyn KeyedStateHandle>) -> OperatorState {
    [(
        SubtaskIndex(0),
        OperatorSubtaskState {
            managed_keyed_state: vec![handle],
            ..Default::default()
        },
    )]
    .into()
}

#[tokio::test]
async fn intersected_handles_limit_keys_and_callback_errors_propagate() -> Result<()> {
    let dir = Directory::new()?;
    let uid = OperatorIdentifier::for_uid("subset");
    let full = keyed_snapshot(
        uid.get_operator_id(),
        KeyGroupRange::new(0, MAX - 1)?,
        dir.factory(true),
    )
    .await?;
    let group = Assignment::assign_to_key_group(&0, MAX)?;
    assert_eq!(group, 6);
    let subset = full
        .intersection(KeyGroupRange::new(group, group)?)
        .unwrap();
    let path = dir.0.join("subset");
    SavepointWriter::new_savepoint(MAX)?
        .with_operator(&uid, keyed_only(subset))?
        .write(path.as_path())?;
    let reader = SavepointReader::read(path.as_path())?;
    assert_eq!(reader.read_keyed_state(&uid, Counts)?, [(0, 0), (1, 2)]);
    let result = reader.read_keyed_state(
        &uid,
        |key: &[u8], _: &KeyedStateContext, out: &mut Vec<i32>| {
            if deserialize(&int(), key)? == 1 {
                out.extend([10, 11]);
            }
            Ok(())
        },
    )?;
    assert_eq!(result, [10, 11]);
    let error = reader
        .read_keyed_state(&uid, |_: &[u8], _: &KeyedStateContext, _: &mut Vec<()>| {
            Err(RhError::new(ErrorCode::Cancelled, "stop"))
        })
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Cancelled);
    Ok(())
}

#[tokio::test]
async fn invalid_offsets_and_damaged_keyed_snapshots_fail_before_callbacks() -> Result<()> {
    let dir = Directory::new()?;
    let uid = OperatorIdentifier::for_uid("corrupt");
    let handle = keyed_snapshot(
        uid.get_operator_id(),
        KeyGroupRange::new(0, MAX - 1)?,
        dir.factory(true),
    )
    .await?;
    let mut offsets = handle.as_key_groups().unwrap().clone();
    offsets.offsets[0] += 1;
    let mut corrupt = handle.as_key_groups().unwrap().clone();
    let StreamStateHandle::Inline(bytes) = corrupt.delegate else {
        panic!()
    };
    let mut bytes = bytes.to_vec();
    *bytes.last_mut().unwrap() ^= 1;
    corrupt.delegate = StreamStateHandle::Inline(bytes.into());
    for (case, broken) in [("offsets", offsets), ("crc", corrupt)] {
        let target = dir.0.join(case);
        SavepointWriter::new_savepoint(MAX)?
            .with_operator(&uid, keyed_only(Arc::new(broken)))?
            .write(target.as_path())?;
        let reader = SavepointReader::read(target.as_path())?;
        let error = reader
            .read_keyed_state(&uid, |_: &[u8], _: &KeyedStateContext, _: &mut Vec<()>| {
                panic!("corrupt snapshot reached user code")
            })
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Checkpoint);
    }
    Ok(())
}

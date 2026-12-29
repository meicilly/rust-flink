mod common;

use common::{int, Directory};
use flink_core::{
    state::v2, JobID, KeyGroupRangeAssignment as Assignment, ListState, ListStateDescriptor,
    MapState, MapStateDescriptor, OperatorID, SubtaskIndex, ValueState, ValueStateDescriptor,
};
use flink_state::{
    rescale_operator_state,
    storage::{deserialize, StateData},
    AsyncKeyedStateBackend, AsyncStateBackend, BarrierOptions, Bytes, CheckpointBarrier,
    CheckpointListener, CompletedCheckpointPayload, EpochId, FsCheckpointStreamFactory,
    FsCompletedCheckpointStore, HashMapStateBackend, KeyedBackendParameters, KeyedStateBackend,
    KeyedStateHandle, MemoryManager, OperatorSubtaskState, RecordContext, SnapshotResult,
    SnapshotStrategy, StateBackend, StateExecutor, StateRequest, StateRequestHandler,
    StreamStateHandle,
};
use flink_state_forst::{
    ForStStateBackend, ForStStateExecutor, ForStStorage, LocalForStFactory,
    LocalForStKeyedStateBackend,
};
use flink_state_processing_api::{
    api::runtime::OperatorState, KeyedStateAction, KeyedStateContext, OperatorIdentifier,
    SavepointReader, SavepointWriter, SnapshotUtils,
};
use flink_state_rocksdb::{RocksDBOptions, RocksDBStateBackend};
use flink_statebackend_heap_spillable::{SpillableOptions, SpillableStateBackend};
use rh_common_error::{ErrorCode, Result};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{fs, sync::Arc};

const MAX: i32 = 8;
const ORIGINAL: [i32; 5] = [-42, -1, 0, 42, 123456789];
type Handle = Arc<dyn KeyedStateHandle>;

fn parameters(
    id: OperatorID,
    index: i32,
    handles: Vec<Handle>,
) -> Result<KeyedBackendParameters<i32>> {
    Ok(KeyedBackendParameters {
        operator_id: id,
        key_group_range: Assignment::compute_key_group_range_for_operator_index(MAX, 2, index)?,
        max_parallelism: MAX,
        key_serializer: int(),
        memory_manager: Arc::new(MemoryManager::new(4096)),
        restore_handles: handles,
    })
}

async fn checkpoint<B: SnapshotStrategy<Handle = Handle> + CheckpointListener>(
    backend: &mut B,
    root: &FsPath,
    id: u64,
) -> Result<Handle> {
    let factory = Arc::new(FsCheckpointStreamFactory::new(
        Arc::new(LocalFileSystem),
        root.join(format!("chk-{id}")),
        root.join("shared"),
        64,
        0,
    ));
    let cut = backend.sync_prepare_resources(id)?;
    let barrier = CheckpointBarrier {
        id,
        timestamp: 100,
        options: BarrierOptions::Aligned,
    };
    let SnapshotResult::Snapshot {
        job_manager_owned_snapshot,
        ..
    } = backend.async_snapshot(cut, barrier, factory).await?
    else {
        panic!("empty snapshot")
    };
    backend.notify_checkpoint_complete(id)?;
    Ok(job_manager_owned_snapshot)
}

#[derive(Clone, Copy)]
enum Step {
    Populate,
    Delta,
    Verify,
}

// Exercise the same typed state operations on V1 and ForSt's V2 views.
fn visit(
    step: Step,
    key: i32,
    count: &(impl ValueState<i32> + ?Sized),
    other: &(impl ValueState<i32> + ?Sized),
    list: &(impl ListState<i32> + ?Sized),
    map: &(impl MapState<i32, i32> + ?Sized),
) -> Result<()> {
    match step {
        Step::Populate => {
            count.update(key)?;
            other.update(key + 100)?;
            list.update(vec![key, 3, 3])?;
            map.put_all(vec![(0, key), (4, 9)])?;
        }
        Step::Delta => {
            if matches!(key, -1 | 0) {
                count.update(key + 7)?;
                list.add(77)?;
                map.remove(&4)?;
                map.put(9, key)?;
            } else if key == 42 {
                other.clear()?;
            }
        }
        Step::Verify => match key {
            -1 | 42 => {
                assert_eq!(count.value()?, None);
                assert_eq!(other.value()?, None);
                assert!(list.get()?.is_empty());
                assert!(map.is_empty()?);
            }
            0 => {
                assert_eq!(count.value()?, Some(900));
                assert_eq!(other.value()?, Some(100));
                assert_eq!(list.get()?, [8, 8, 1]);
                assert_eq!(map.entries()?, [(1, 11), (2, 22)]);
            }
            1 => {
                // The complete state of -1 moved from group 0 to group 6.
                assert_eq!(count.value()?, Some(6));
                assert_eq!(other.value()?, Some(99));
                assert_eq!(list.get()?, [-1, 3, 3, 77]);
                assert_eq!(map.entries()?, [(0, -1), (9, -1)]);
            }
            _ => {
                let expected = (key != 123456789).then_some(key);
                assert_eq!(count.value()?, expected);
                assert_eq!(other.value()?, Some(key + 100));
                assert_eq!(list.get()?, [key, 3, 3]);
                assert_eq!(map.entries()?, [(0, key), (4, 9)]);
            }
        },
    }
    Ok(())
}

fn visit_sync<B: KeyedStateBackend<i32>>(backend: &mut B, key: i32, step: Step) -> Result<()> {
    backend.set_current_key(key)?;
    let desc = ValueStateDescriptor::new("count", int());
    visit(
        step,
        key,
        backend.get_value_state(0, int(), &desc)?.as_ref(),
        backend.get_value_state(1, int(), &desc)?.as_ref(),
        backend
            .get_list_state(0, int(), &ListStateDescriptor::new("log", int()))?
            .as_ref(),
        backend
            .get_map_state(0, int(), &MapStateDescriptor::new("index", int(), int()))?
            .as_ref(),
    )
}

struct Dispatch(ForStStateExecutor<i32>);

impl StateRequestHandler<i32> for Dispatch {
    fn handle_request_sync(&self, request: StateRequest<i32>) -> Result<()> {
        self.0.execute_request_sync(request)
    }

    fn handle_request(&self, _: StateRequest<i32>) -> Result<()> {
        unreachable!("only synchronous V2 methods are used")
    }

    fn set_current_namespace_for_state(&self, _: &str, _: Bytes) -> Result<()> {
        unreachable!("namespaces are supplied directly by the state views")
    }
}

fn visit_forst(backend: &mut LocalForStKeyedStateBackend<i32>, key: i32, step: Step) -> Result<()> {
    let group = Assignment::assign_to_key_group(&key, MAX)?;
    backend.switch_context(Some(Arc::new(RecordContext::new(
        Arc::new(()),
        key,
        group,
        EpochId(0),
        0,
    ))));
    let desc = v2::ValueStateDescriptor::new("count", int());
    visit(
        step,
        key,
        backend.get_value_state(0, int(), &desc)?.as_ref(),
        backend.get_value_state(1, int(), &desc)?.as_ref(),
        backend
            .get_list_state(0, int(), &v2::ListStateDescriptor::new("log", int()))?
            .as_ref(),
        backend
            .get_map_state(
                0,
                int(),
                &v2::MapStateDescriptor::new("index", int(), int()),
            )?
            .as_ref(),
    )
}

fn counts(reader: &SavepointReader, uid: &OperatorIdentifier) -> Result<Vec<(i32, Option<i32>)>> {
    let mut result = reader.read_keyed_state(
        uid,
        |key: &[u8], ctx: &KeyedStateContext, out: &mut Vec<_>| {
            let key = deserialize(&int(), key)?;
            assert_eq!(ctx.key_group, Assignment::assign_to_key_group(&key, MAX)?);
            let value = match ctx.get("count", &0i32.to_be_bytes()) {
                Some(StateData::Scalar(Some(bytes))) => Some(deserialize(&int(), bytes)?),
                None => None,
                _ => panic!("wrong state kind"),
            };
            if key == 42 {
                assert!(ctx.get("count", &1i32.to_be_bytes()).is_none());
            }
            out.push((key, value));
            Ok(())
        },
    )?;
    result.sort_unstable();
    Ok(result)
}

fn magic(stream: &StreamStateHandle) -> Result<[u8; 4]> {
    let bytes = match stream {
        StreamStateHandle::File { path, .. } => fs::read(path.as_path())?,
        StreamStateHandle::Inline(data) => data.to_vec(),
    };
    Ok(bytes[..4].try_into().unwrap())
}

async fn round_trip<B>(
    source_magic: &[u8; 4],
    open: impl Fn(&FsPath, KeyedBackendParameters<i32>) -> Result<B>,
    access: impl Fn(&mut B, i32, Step) -> Result<()>,
) -> Result<()>
where
    B: SnapshotStrategy<Handle = Handle> + CheckpointListener,
{
    let dir = Directory::new()?;
    let uid = OperatorIdentifier::for_uid("orders");
    let id = uid.get_operator_id();
    let copy = OperatorIdentifier::for_uid("other-operator");
    let live = dir.0.join("live");
    let source = dir.0.join("savepoint-12");
    let target = dir.0.join("rewritten");
    let mut state = OperatorState::new();
    for index in 0..2 {
        let params = parameters(id, index, vec![])?;
        let range = params.key_group_range;
        let mut db = open(&live, params)?;
        let keys = ORIGINAL
            .into_iter()
            .filter(|key| range.contains(Assignment::assign_to_key_group(key, MAX).unwrap()));
        for key in keys.clone() {
            access(&mut db, key, Step::Populate)?;
        }
        let first = checkpoint(&mut db, &live, 11).await?;
        for key in keys {
            access(&mut db, key, Step::Delta)?;
        }
        let mut handle = checkpoint(&mut db, &live, 12).await?;
        if source_magic == b"FKGS" {
            assert_eq!(
                &magic(&handle.as_key_groups().unwrap().delegate)?,
                source_magic
            );
        } else {
            let mut remote = handle.as_incremental_remote().unwrap().clone();
            assert_eq!(&magic(&remote.meta_state_handle)?, source_magic);
            assert_eq!(remote.shared_state.len(), 2);
            assert_eq!(
                remote.shared_state[0].local_path,
                first.as_incremental_remote().unwrap().shared_state[0].local_path
            );
            // The engines emit shared uploads. Reclassify the older file
            // as private so the reader must use both lists in manifest order.
            remote.private_state.push(remote.shared_state.remove(0));
            handle = Arc::new(remote);
        }
        state.insert(
            SubtaskIndex(index as u32),
            OperatorSubtaskState {
                managed_keyed_state: vec![handle.clone()],
                raw_keyed_state: vec![handle],
                ..Default::default()
            },
        );
    }

    // The engines' savepoint-specific cut always canonicalizes. Use actual
    // checkpoint cuts in a typed savepoint to exercise incremental input.
    let job = JobID::new();
    let store =
        FsCompletedCheckpointStore::new(Arc::new(LocalFileSystem), dir.0.join("store"), job, 1)?;
    store.save_savepoint(
        CompletedCheckpointPayload {
            job_id: job,
            checkpoint_id: 12,
            timestamp: 100,
            completion_timestamp: 102,
            operator_states: [
                (
                    copy.get_operator_id(),
                    rescale_operator_state(&state, MAX as u16, 3)?,
                ),
                (id, state),
            ]
            .into(),
        },
        &source,
    )?;
    fs::remove_dir_all(live.as_path())?;
    let original = SavepointReader::read(source.as_path())?;
    let before = counts(&original, &uid)?;
    assert_eq!(
        before,
        [
            (-42, Some(-42)),
            (-1, Some(6)),
            (0, Some(7)),
            (42, Some(42)),
            (123456789, Some(123456789))
        ]
    );
    let mut writer = SavepointWriter::from_existing_savepoint(source.as_path())?;
    writer
        .rewrite_keyed_state(&uid, int(), |&key, state| {
            let ns = &0i32.to_be_bytes();
            match key {
                0 => {
                    state.set_value(ns, &ValueStateDescriptor::new("count", int()), 900)?;
                    state.set_list(ns, &ListStateDescriptor::new("log", int()), [8, 8, 1])?;
                    state.set_map(
                        ns,
                        &MapStateDescriptor::new("index", int(), int()),
                        [(1, 11), (2, 22)],
                    )?;
                }
                42 => return Ok(KeyedStateAction::Delete),
                -1 => return Ok(KeyedStateAction::MoveTo(1)),
                123456789 => state.clear_state("count", ns),
                _ => {}
            }
            Ok(KeyedStateAction::Keep)
        })?
        .write(target.as_path())?;
    assert_eq!(counts(&original, &uid)?, before);
    fs::remove_dir_all(source.as_path())?;

    let saved = SavepointReader::read(target.as_path())?;
    assert_eq!(counts(&saved, &copy)?, before);
    assert_eq!(
        counts(&saved, &uid)?,
        [
            (-42, Some(-42)),
            (0, Some(900)),
            (1, Some(6)),
            (123456789, None)
        ]
    );
    let subtasks = saved.get_operator_state(&uid)?;
    for index in 0..2 {
        let subtask = &subtasks[&SubtaskIndex(index as u32)];
        assert_eq!(subtask.raw_keyed_state.len(), 1);
        assert_eq!(
            subtask.raw_keyed_state[0].as_incremental_remote().is_some(),
            source_magic != b"FKGS"
        );
        let handles = subtask.managed_keyed_state.clone();
        assert_eq!(handles.len(), 1);
        let full = handles[0].as_key_groups().unwrap();
        assert_eq!(&magic(&full.delegate)?, b"FKGS");
        let params = parameters(id, index, handles.clone())?;
        assert_eq!(full.range, params.key_group_range);
        let mut restored = open(&dir.0.join("fresh"), params)?;
        for key in ORIGINAL.into_iter().chain([1]) {
            if full
                .range
                .contains(Assignment::assign_to_key_group(&key, MAX)?)
            {
                access(&mut restored, key, Step::Verify)?;
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn hash_map_full_savepoint_rewrites_and_restores() -> Result<()> {
    round_trip(
        b"FKGS",
        |_, params| HashMapStateBackend::default().create_keyed_state_backend(params),
        visit_sync,
    )
    .await
}

#[tokio::test]
async fn spillable_cold_full_savepoint_rewrites_and_restores() -> Result<()> {
    round_trip(
        b"FKGS",
        |root, params| {
            SpillableStateBackend::new(SpillableOptions {
                memory_budget_bytes: 1,
                spill_dir: Some(root.join("spill").as_path().to_owned()),
                ..Default::default()
            })
            .create_keyed_state_backend(params)
        },
        |db, key, step| {
            visit_sync(db, key, step)?;
            if matches!(step, Step::Populate) {
                assert!(db.stats()?.spilled_entries > 0);
            }
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn rocksdb_incremental_savepoint_rewrites_and_restores() -> Result<()> {
    round_trip(
        b"RKM1",
        |root, params| {
            let backend = RocksDBStateBackend::embedded(RocksDBOptions {
                incremental_checkpoints: true,
                local_db_paths: vec![root.as_path().to_owned()],
                ..Default::default()
            });
            if params.restore_handles.is_empty() {
                backend.create_keyed_state_backend(params)
            } else {
                backend.restore_savepoint_shard(params)
            }
        },
        visit_sync,
    )
    .await
}

#[tokio::test]
async fn forst_incremental_savepoint_rewrites_and_restores() -> Result<()> {
    round_trip(
        b"FSC1",
        |root, params| {
            let backend = ForStStateBackend {
                storage: ForStStorage {
                    local_base_path: root.join("db"),
                    remote_base_path: root.join("remote"),
                    remote_fs: Arc::new(LocalFileSystem),
                },
                memory: Default::default(),
                factory: LocalForStFactory,
            }
            .with_incremental_checkpoints(true);
            let mut db = if params.restore_handles.is_empty() {
                backend.create_async_keyed_state_backend(params)?
            } else {
                backend.restore_savepoint_shard(params)?
            };
            db.setup(Arc::new(Dispatch(db.create_state_executor()?)))?;
            Ok(db)
        },
        visit_forst,
    )
    .await
}

fn inline_rocksdb(root: &FsPath, uid: &OperatorIdentifier) -> Result<OperatorState> {
    let mut params = parameters(uid.get_operator_id(), 0, vec![])?;
    params.key_group_range = Assignment::compute_key_group_range_for_operator_index(MAX, 1, 0)?;
    let mut backend = RocksDBStateBackend::embedded(RocksDBOptions {
        incremental_checkpoints: true,
        local_db_paths: vec![root.as_path().to_owned()],
        ..Default::default()
    })
    .create_keyed_state_backend(params)?;
    for key in [-1, 0] {
        visit_sync(&mut backend, key, Step::Populate)?;
    }
    let handle = SnapshotUtils::snapshot(&mut backend)?.unwrap();
    backend.notify_checkpoint_complete(0)?;
    assert!(matches!(
        &handle.as_incremental_remote().unwrap().meta_state_handle,
        StreamStateHandle::Inline(_)
    ));
    Ok([(
        SubtaskIndex(0),
        OperatorSubtaskState {
            managed_keyed_state: vec![handle],
            ..Default::default()
        },
    )]
    .into())
}

#[test]
fn rescaled_incremental_references_are_replayed_once_and_rewritten_per_owner() -> Result<()> {
    let dir = Directory::new()?;
    let uid = OperatorIdentifier::for_uid("scaled");
    let original = inline_rocksdb(&dir.0, &uid)?;
    let scaled = rescale_operator_state(&original, MAX as u16, 2)?;
    let input = dir.0.join("scaled");
    let output = dir.0.join("rewritten");
    SavepointWriter::new_savepoint(MAX)?
        .with_operator(&uid, scaled)?
        .write(input.as_path())?;
    let mut visited = Vec::new();
    SavepointWriter::from_existing_savepoint(input.as_path())?
        .rewrite_keyed_state(&uid, int(), |&key, _| {
            visited.push(key);
            Ok(if key == -1 {
                KeyedStateAction::MoveTo(1)
            } else {
                KeyedStateAction::Keep
            })
        })?
        .write(output.as_path())?;
    assert_eq!(visited, [-1, 0]);
    let reader = SavepointReader::read(output.as_path())?;
    assert_eq!(counts(&reader, &uid)?, [(0, Some(0)), (1, Some(-1))]);
    for index in 0..2 {
        let shard = &reader.get_operator_state(&uid)?[&SubtaskIndex(index as u32)];
        let range = Assignment::compute_key_group_range_for_operator_index(MAX, 2, index)?;
        assert_eq!(
            shard.managed_keyed_state[0].as_key_groups().unwrap().range,
            range
        );
    }
    Ok(())
}

#[test]
fn damaged_incremental_manifests_and_segments_fail_before_callbacks() -> Result<()> {
    let dir = Directory::new()?;
    let uid = OperatorIdentifier::for_uid("broken");
    let original = inline_rocksdb(&dir.0, &uid)?;
    let handle = original[&SubtaskIndex(0)].managed_keyed_state[0]
        .as_incremental_remote()
        .unwrap();
    for case in ["manifest", "segment", "missing", "duplicate", "identity"] {
        let mut broken = handle.clone();
        match case {
            "missing" => broken.shared_state.clear(),
            "duplicate" => broken.private_state.push(broken.shared_state[0].clone()),
            "identity" => broken.checkpoint_id += 1,
            _ => {
                let stream = if case == "manifest" {
                    &mut broken.meta_state_handle
                } else {
                    &mut broken.shared_state[0].handle
                };
                let StreamStateHandle::Inline(bytes) = stream else {
                    panic!()
                };
                let mut damaged = bytes.to_vec();
                *damaged.last_mut().unwrap() ^= 1;
                *bytes = damaged.into();
            }
        }
        let mut state = original.clone();
        state.get_mut(&SubtaskIndex(0)).unwrap().managed_keyed_state[0] = Arc::new(broken);
        let mut writer = SavepointWriter::new_savepoint(MAX)?;
        writer.with_operator(&uid, state)?;
        let err = writer
            .rewrite_keyed_state(&uid, int(), |_, _| {
                panic!("invalid {case} reached callback")
            })
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Checkpoint, "{case}");
    }
    Ok(())
}

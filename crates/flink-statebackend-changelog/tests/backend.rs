use flink_core::{
    state::v1, AggregateFunction, AppendingState, IntSerializer, JobID, KeyGroupRange,
    KeyGroupRangeAssignment as Groups, ListState, LongSerializer, MapState, OperatorID, Serializer,
    StringSerializer, SubtaskIndex, ValueState,
};
use flink_dstl::{
    FsStateChangelogReader, FsStateChangelogStorage, SequenceNumber as Sqn,
    StateChangeOperation as Op,
};
use flink_state::*;
use flink_statebackend_changelog::{
    ChangelogKeyedStateBackend, ChangelogStateBackend, ChangelogStateBackendHandle,
    MaterializationConfig,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::HashMap,
    fs,
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};

type Backend = ChangelogKeyedStateBackend<HashMapKeyedStateBackend<i32>>;
type Handle = Arc<dyn KeyedStateHandle>;

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        Self(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(".test-{}", OperatorID::new())))
    }

    fn factory(&self, config: MaterializationConfig) -> Result<ChangelogStateBackend> {
        Ok(ChangelogStateBackend::new(
            HashMapStateBackend::default(),
            FsStateChangelogStorage::new(&self.0)?,
            config,
        ))
    }

    fn backend(&self) -> Result<Backend> {
        self.factory(MaterializationConfig::default())?
            .create_keyed_state_backend(params(full(), vec![]))
    }

    fn restore(&self, handle: ChangelogStateBackendHandle) -> Result<Backend> {
        self.factory(MaterializationConfig::default())?
            .restore(params(full(), vec![]), [handle])
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn int() -> Serializer<i32> {
    Arc::new(IntSerializer)
}

fn full() -> KeyGroupRange {
    KeyGroupRange::new(0, 7).unwrap()
}

fn params(range: KeyGroupRange, restore_handles: Vec<Handle>) -> KeyedBackendParameters<i32> {
    KeyedBackendParameters {
        operator_id: OperatorID::from_bytes([42; 16]),
        key_group_range: range,
        max_parallelism: 8,
        key_serializer: int(),
        memory_manager: Arc::new(MemoryManager::new(4096)),
        restore_handles,
    }
}

fn key(group: i32) -> i32 {
    (0..1000)
        .find(|k| Groups::assign_to_key_group(k, 8).unwrap() == group)
        .unwrap()
}

fn value(backend: &mut Backend, ns: i32) -> Result<Arc<dyn ValueState<i32>>> {
    backend.get_value_state(ns, int(), &v1::ValueStateDescriptor::new("value", int()))
}

struct Total(Arc<AtomicUsize>);
impl AggregateFunction<i32, i64, String> for Total {
    fn create_accumulator(&self) -> i64 {
        0
    }

    fn add(&self, value: i32, accumulator: i64) -> Result<i64> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(accumulator + i64::from(value))
    }

    fn get_result(&self, accumulator: i64) -> Result<String> {
        Ok(format!("total={accumulator}"))
    }

    fn merge(&self, left: i64, right: i64) -> Result<i64> {
        Ok(left + right)
    }
}

struct States {
    value: Arc<dyn ValueState<i32>>,
    list: Arc<dyn ListState<i32>>,
    map: Arc<dyn MapState<i32, String>>,
    reduce: Arc<dyn AppendingState<i32, i32>>,
    aggregate: Arc<dyn AppendingState<i32, String>>,
}

impl States {
    fn open(backend: &mut Backend, calls: &Arc<AtomicUsize>) -> Result<Self> {
        Ok(Self {
            value: value(backend, 3)?,
            list: backend.get_list_state(3, int(), &v1::ListStateDescriptor::new("list", int()))?,
            map: backend.get_map_state(
                3,
                int(),
                &v1::MapStateDescriptor::new("map", int(), Arc::new(StringSerializer)),
            )?,
            reduce: backend.get_reducing_state(
                3,
                int(),
                &v1::ReducingStateDescriptor::new("reduce", int(), Arc::new(|a, b| Ok(a + b))),
            )?,
            aggregate: backend.get_aggregating_state(
                3,
                int(),
                &v1::AggregatingStateDescriptor::new(
                    "aggregate",
                    Arc::new(LongSerializer),
                    Arc::new(Total(calls.clone())),
                ),
            )?,
        })
    }

    fn populate(&self) -> Result<()> {
        self.value.update(41)?;
        self.value.update(42)?;
        self.list.add(0)?;
        self.list.update(vec![1, 2])?;
        self.list.add_all(vec![3, 4])?;
        self.list.add(5)?;
        self.map.put(1, "one".into())?;
        self.map
            .put_all(vec![(1, "first".into()), (2, "second".into())])?;
        self.map.remove(&2)?;
        self.reduce.add(11)?;
        self.reduce.add(12)?;
        self.aggregate.add(31)?;
        self.aggregate.add(32)?;
        Ok(())
    }

    fn check(&self) -> Result<()> {
        assert_eq!(self.value.value()?, Some(42));
        assert_eq!(self.list.get()?, [1, 2, 3, 4, 5]);
        assert_eq!(self.map.get(&1)?.as_deref(), Some("first"));
        assert!(!self.map.contains(&2)?);
        assert!(!self.map.is_empty()?);
        assert_eq!(self.map.keys()?, [1]);
        assert_eq!(self.map.values()?, ["first"]);
        assert_eq!(self.map.entries()?, [(1, "first".to_owned())]);
        assert_eq!(self.reduce.get()?, Some(23));
        assert_eq!(self.aggregate.get()?.as_deref(), Some("total=63"));
        Ok(())
    }

    fn clear(&self) -> Result<()> {
        self.value.clear()?;
        self.list.clear()?;
        self.map.clear()?;
        self.reduce.clear()?;
        self.aggregate.clear()
    }

    fn check_empty(&self) -> Result<()> {
        assert_eq!(self.value.value()?, None);
        assert!(self.list.get()?.is_empty());
        assert!(self.map.is_empty()?);
        assert_eq!(self.reduce.get()?, None);
        assert_eq!(self.aggregate.get()?, None);
        Ok(())
    }
}

#[test]
fn all_five_state_kinds_replay_without_running_user_functions() -> Result<()> {
    let dir = Directory::new();
    let mut backend = dir.backend()?;
    let calls = Arc::new(AtomicUsize::new(0));
    let states = States::open(&mut backend, &calls)?;
    assert!(states.value.update(99).is_err());
    backend.set_current_key(key(5))?;
    states.populate()?;
    states.check()?;
    let other = value(&mut backend, 4)?;
    other.update(100)?;
    backend.set_current_key(key(3))?;
    states.check_empty()?;
    states.value.update(-1)?;
    backend.set_current_key(key(5))?;
    states.check()?;
    assert_eq!(backend.next_sequence_number()?, Sqn(15));

    let checkpoint = backend.snapshot(7)?;
    assert_eq!(checkpoint.materialized_sqn, Sqn(0));
    assert!(checkpoint.materialized_handles.is_empty());
    assert_eq!(checkpoint.non_materialized.len(), 1);
    let records = FsStateChangelogReader.read(&checkpoint.non_materialized[0])?;
    assert_eq!(records.len(), 15);
    assert_eq!(records[8].1.operation, Op::RemoveElement);
    assert_eq!(records[12].1.operation, Op::SetInternal);
    assert_eq!(records[14].1.key_group, 3);
    backend.notify_checkpoint_complete(7)?;
    backend.dispose()?;
    assert!(states.list.add(10).is_err());
    assert!(backend.snapshot(8).is_err());

    let mut restored = dir.restore(checkpoint)?;
    assert_eq!(restored.current_key(), None);
    let states = States::open(&mut restored, &calls)?;
    assert!(states.value.value().is_err());
    restored.set_current_key(key(3))?;
    assert_eq!(states.value.value()?, Some(-1));
    restored.set_current_key(key(5))?;
    states.check()?;
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(value(&mut restored, 4)?.value()?, Some(100));
    states.clear()?;
    states.check_empty()?;
    let next = restored.snapshot(8)?;
    assert_eq!(next.non_materialized.len(), 2);
    assert_eq!(next.non_materialized[1].from_sqn, Sqn(15));
    assert_eq!(next.non_materialized[1].to_sqn, Sqn(20));
    let mut restored = dir.restore(next)?;
    restored.set_current_key(key(5))?;
    States::open(&mut restored, &calls)?.check_empty()?;
    assert_eq!(value(&mut restored, 4)?.value()?, Some(100));
    Ok(())
}

/// A fast checkpoint must never request a full snapshot stream.
struct NoStreams;
impl CheckpointStreamFactory for NoStreams {
    fn create_checkpoint_state_output_stream(
        &self,
        _: CheckpointedStateScope,
    ) -> Result<Box<dyn CheckpointStateOutputStream>> {
        Err(RhError::new(
            ErrorCode::Io,
            "materialization stream unavailable",
        ))
    }

    fn duplicate(
        &self,
        _: &[StreamStateHandle],
        _: CheckpointedStateScope,
    ) -> Result<Vec<StreamStateHandle>> {
        Err(RhError::new(ErrorCode::Io, "unexpected duplicate"))
    }
}

fn metadata_roundtrip(handle: Handle) -> Result<Handle> {
    let id = OperatorID::new();
    let subtask = SubtaskIndex(0);
    let state = OperatorSubtaskState {
        managed_keyed_state: vec![handle],
        ..Default::default()
    };
    let checkpoint = StoredCompletedCheckpoint {
        job_id: JobID::new(),
        checkpoint_id: 7,
        timestamp: 1,
        completion_timestamp: 2,
        operator_states: HashMap::from([(id, HashMap::from([(subtask, state)]))]),
        metadata_handle: StreamStateHandle::Inline(Bytes::new()),
        external_pointer: "checkpoint".into(),
    };
    let decoded = decode_checkpoint_metadata(&encode_checkpoint_metadata(&checkpoint)?)?;
    Ok(decoded.operator_states[&id][&subtask].managed_keyed_state[0].clone())
}

#[tokio::test]
async fn fast_snapshot_freezes_at_the_barrier_and_survives_metadata_roundtrip() -> Result<()> {
    let dir = Directory::new();
    let mut backend = dir.backend()?;
    backend.set_current_key(9)?;
    let state = value(&mut backend, 1)?;
    state.update(10)?;
    let resources = backend.sync_prepare_resources(7)?;
    state.update(11)?;
    let barrier = CheckpointBarrier {
        id: 7,
        timestamp: 42,
        options: BarrierOptions::Aligned,
    };
    let result = backend
        .async_snapshot(resources, barrier, Arc::new(NoStreams))
        .await?;
    let SnapshotResult::Snapshot {
        job_manager_owned_snapshot: handle,
        ..
    } = result
    else {
        panic!("missing changelog snapshot");
    };
    assert_eq!(handle.state_size(), handle.checkpointed_size());
    let portable = metadata_roundtrip(handle)?;
    backend.notify_checkpoint_complete(7)?;
    drop(backend);
    let mut restored = dir
        .factory(Default::default())?
        .create_keyed_state_backend(params(full(), vec![portable]))?;
    restored.set_current_key(9)?;
    assert_eq!(value(&mut restored, 1)?.value()?, Some(10));
    let unchanged = restored.snapshot(8)?;
    assert_eq!(unchanged.checkpointed_size(), 0);
    assert_eq!(unchanged.non_materialized.len(), 1);
    Ok(())
}

#[test]
fn materialize_then_apply_new_changes_over_the_frozen_base() -> Result<()> {
    let dir = Directory::new();
    let mut backend = dir.backend()?;
    let calls = Arc::new(AtomicUsize::new(0));
    backend.set_current_key(2)?;
    let states = States::open(&mut backend, &calls)?;
    states.populate()?;
    backend.trigger_materialization()?;
    assert_eq!(backend.materialized_sqn()?, Sqn(13));
    assert_eq!(backend.materialized_handles()?.len(), 1);
    assert_eq!(fs::read_dir(&dir.0)?.count(), 0);
    let base = backend.snapshot(7)?;
    assert!(base.non_materialized.is_empty());
    backend.notify_checkpoint_complete(7)?;

    states.value.clear()?;
    states.list.add(6)?;
    states.map.remove(&1)?;
    states.reduce.add(2)?;
    states.aggregate.add(-3)?;
    let combined = backend.snapshot(8)?;
    assert_eq!(combined.materialized_handles.len(), 1);
    assert_eq!(combined.non_materialized.len(), 1);
    let delta = &combined.non_materialized[0];
    assert_eq!((delta.from_sqn, delta.to_sqn), (Sqn(13), Sqn(18)));
    assert_eq!(combined.checkpointed_size(), delta.state_size());
    assert!(combined.state_size() > combined.checkpointed_size());
    let mut plain = HashMapStateBackend::default()
        .create_keyed_state_backend(params(full(), base.materialized_handles))?;
    plain.set_current_key(2)?;
    assert_eq!(
        plain
            .get_value_state(3, int(), &v1::ValueStateDescriptor::new("value", int()))?
            .value()?,
        Some(42)
    );
    let portable = metadata_roundtrip(Arc::new(combined))?;
    let mut restored = dir
        .factory(Default::default())?
        .create_keyed_state_backend(params(full(), vec![portable]))?;
    restored.set_current_key(2)?;
    let states = States::open(&mut restored, &calls)?;
    assert_eq!(states.value.value()?, None);
    assert_eq!(states.list.get()?, [1, 2, 3, 4, 5, 6]);
    assert!(states.map.is_empty()?);
    assert_eq!(states.reduce.get()?, Some(25));
    assert_eq!(states.aggregate.get()?.as_deref(), Some("total=60"));
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    restored.trigger_materialization()?;
    assert_eq!(restored.materialized_sqn()?, Sqn(18));
    assert!(restored.snapshot(9)?.non_materialized.is_empty());
    Ok(())
}

fn wait_for_materialization(backend: &Backend, cut: Sqn) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(5);
    while backend.materialized_sqn()? < cut && Instant::now() < deadline {
        assert_eq!(backend.last_materialization_error()?, None);
        thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(backend.materialized_sqn()?, cut);
    Ok(())
}

#[test]
fn change_count_materializes_without_a_checkpoint() -> Result<()> {
    let dir = Directory::new();
    let config = MaterializationConfig {
        max_changes: Some(2),
        interval: None,
    };
    let mut backend = dir
        .factory(config)?
        .create_keyed_state_backend(params(full(), vec![]))?;
    backend.set_current_key(10)?;
    let state = value(&mut backend, 1)?;
    state.update(1)?;
    assert_eq!(backend.materialized_sqn()?, Sqn(0));
    state.update(2)?;
    wait_for_materialization(&backend, Sqn(2))?;
    assert_eq!(fs::read_dir(&dir.0)?.count(), 0);
    state.update(3)?;
    let checkpoint = backend.snapshot(1)?;
    assert_eq!(checkpoint.non_materialized[0].from_sqn, Sqn(2));
    let mut restored = dir.restore(checkpoint)?;
    restored.set_current_key(10)?;
    assert_eq!(value(&mut restored, 1)?.value()?, Some(3));
    Ok(())
}

#[test]
fn interval_materializes_an_idle_dirty_backend() -> Result<()> {
    let dir = Directory::new();
    let config = MaterializationConfig {
        max_changes: None,
        interval: Some(Duration::from_millis(10)),
    };
    let mut backend = dir
        .factory(config)?
        .create_keyed_state_backend(params(full(), vec![]))?;
    backend.set_current_key(1)?;
    value(&mut backend, 0)?.update(77)?;
    wait_for_materialization(&backend, Sqn(1))?;
    let checkpoint = backend.snapshot(1)?;
    assert!(checkpoint.non_materialized.is_empty());
    let mut restored = dir.restore(checkpoint)?;
    restored.set_current_key(1)?;
    assert_eq!(value(&mut restored, 0)?.value()?, Some(77));
    Ok(())
}

#[test]
fn rescale_two_to_three_then_one_preserves_bases_and_independent_log_sequences() -> Result<()> {
    let dir = Directory::new();
    let factory = dir.factory(Default::default())?;
    let mut sources = HashMap::new();
    for index in 0..2 {
        let range = Groups::compute_key_group_range_for_operator_index(8, 2, index)?;
        let mut backend = factory.create_keyed_state_backend(params(range, vec![]))?;
        let state = value(&mut backend, 0)?;
        let list =
            backend.get_list_state(0, int(), &v1::ListStateDescriptor::new("events", int()))?;
        for group in range.iter() {
            backend.set_current_key(key(group))?;
            state.update(group)?;
            list.add(group)?;
        }
        if index == 0 {
            backend.trigger_materialization()?;
        }
        for group in range.iter() {
            backend.set_current_key(key(group))?;
            if group % 2 == 0 {
                state.update(100 + group)?;
            }
            list.add(200 + group)?;
        }
        let snapshot = backend.snapshot(1)?;
        backend.notify_checkpoint_complete(1)?;
        sources.insert(
            SubtaskIndex(index as u32),
            OperatorSubtaskState {
                managed_keyed_state: vec![metadata_roundtrip(Arc::new(snapshot))?],
                ..Default::default()
            },
        );
    }

    for (parallelism, checkpoint) in [(3, 2), (1, 3)] {
        let targets = rescale_operator_state(&sources, 8, parallelism)?;
        sources.clear();
        for (index, target) in targets {
            let range = Groups::compute_key_group_range_for_operator_index(
                8,
                i32::from(parallelism),
                index.0 as i32,
            )?;
            let mut backend =
                factory.create_keyed_state_backend(params(range, target.managed_keyed_state))?;
            let state = value(&mut backend, 0)?;
            let list =
                backend.get_list_state(0, int(), &v1::ListStateDescriptor::new("events", int()))?;
            for group in full().iter() {
                if !range.contains(group) {
                    let previous = backend.current_key().copied();
                    assert!(backend.set_current_key(key(group)).is_err());
                    assert_eq!(backend.current_key().copied(), previous);
                    continue;
                }
                backend.set_current_key(key(group))?;
                assert_eq!(
                    state.value()?,
                    Some(if group % 2 == 0 { group + 100 } else { group })
                );
                let mut expected = vec![group, group + 200];
                if checkpoint == 3 {
                    expected.push(group + 300);
                }
                assert_eq!(list.get()?, expected);
                list.add(group + 300)?;
            }
            let handle = backend.snapshot(checkpoint)?;
            backend.notify_checkpoint_complete(checkpoint)?;
            sources.insert(
                index,
                OperatorSubtaskState {
                    managed_keyed_state: vec![metadata_roundtrip(Arc::new(handle))?],
                    ..Default::default()
                },
            );
        }
    }
    Ok(())
}

#[test]
fn completed_and_inflight_checkpoints_pin_old_segments_until_release() -> Result<()> {
    let dir = Directory::new();
    let mut backend = dir.backend()?;
    backend.set_current_key(11)?;
    let state = value(&mut backend, 0)?;
    state.update(5)?;
    let first = backend.snapshot(1)?;
    let path = first.non_materialized[0].segments[0].path.clone();
    let second = backend.snapshot(2)?;
    assert_eq!(second.checkpointed_size(), 0);
    backend.notify_checkpoint_aborted(2)?;
    backend.notify_checkpoint_complete(1)?;
    backend.notify_checkpoint_complete(1)?;
    backend.trigger_materialization()?;
    assert!(path.exists());
    let mut old = dir.restore(first)?;
    old.set_current_key(11)?;
    assert_eq!(value(&mut old, 0)?.value()?, Some(5));
    drop(old);

    state.update(6)?;
    let third = backend.snapshot(3)?;
    let newer = &third.non_materialized[0].segments[0].path;
    assert_ne!(newer, &path);
    backend.notify_checkpoint_subsumed(1)?;
    assert!(!path.exists());
    assert!(newer.exists());
    backend.trigger_materialization()?;
    assert!(newer.exists());
    backend.notify_checkpoint_aborted(3)?;
    assert!(!newer.exists());
    backend.notify_checkpoint_aborted(3)?;
    let base = backend.snapshot(4)?;
    assert!(base.non_materialized.is_empty());
    let mut restored = dir.restore(base)?;
    restored.set_current_key(11)?;
    assert_eq!(value(&mut restored, 0)?.value()?, Some(6));
    Ok(())
}

#[test]
fn aborted_checkpoint_can_be_retried_without_losing_mutations() -> Result<()> {
    let dir = Directory::new();
    let mut backend = dir.backend()?;
    backend.set_current_key(9)?;
    let state = value(&mut backend, 1)?;
    state.update(11)?;
    let aborted = backend.snapshot(7)?;
    assert!(backend.snapshot(7).is_err());
    backend.notify_checkpoint_aborted(7)?;
    state.update(12)?;
    let retry = backend.snapshot(8)?;
    assert!(retry.checkpointed_size() > aborted.checkpointed_size());
    assert_eq!(retry.non_materialized[0].segments.len(), 2);
    backend.notify_checkpoint_complete(8)?;
    let mut restored = dir.restore(retry)?;
    restored.set_current_key(9)?;
    assert_eq!(value(&mut restored, 1)?.value()?, Some(12));
    Ok(())
}

#[test]
fn failed_materialization_keeps_the_previous_replay_boundary() -> Result<()> {
    let dir = Directory::new();
    let mut backend = dir
        .factory(Default::default())?
        .with_stream_factory(Arc::new(NoStreams))
        .create_keyed_state_backend(params(full(), vec![]))?;
    backend.set_current_key(10)?;
    let state = value(&mut backend, 0)?;
    state.update(99)?;
    assert!(backend.trigger_materialization().is_err());
    assert!(backend
        .last_materialization_error()?
        .unwrap()
        .contains("unavailable"));
    assert_eq!(backend.materialized_sqn()?, Sqn(0));
    assert!(backend.materialized_handles()?.is_empty());
    let snapshot = backend.snapshot(1)?;
    assert_eq!(snapshot.non_materialized[0].from_sqn, Sqn(0));
    let mut restored = dir.restore(snapshot)?;
    restored.set_current_key(10)?;
    assert_eq!(value(&mut restored, 0)?.value()?, Some(99));
    Ok(())
}

#[test]
fn failed_reducer_does_not_advance_log_and_append_failure_blocks_snapshot() -> Result<()> {
    let dir = Directory::new();
    let mut backend = dir.backend()?;
    backend.set_current_key(4)?;
    let state = backend.get_reducing_state(
        0,
        int(),
        &v1::ReducingStateDescriptor::new(
            "fail",
            int(),
            Arc::new(|_, _| Err(RhError::new(ErrorCode::State, "reduce failed"))),
        ),
    )?;
    state.add(1)?;
    assert!(state.add(2).is_err());
    assert_eq!(state.get()?, Some(1));
    assert_eq!(backend.next_sequence_number()?, Sqn(1));
    backend.trigger_materialization()?;
    fs::remove_dir(&dir.0)?;
    assert!(state.clear().is_err());
    assert!(state.get().is_err());
    assert!(backend.snapshot(99).is_err());
    assert!(backend.trigger_materialization().is_err());
    Ok(())
}

#[test]
fn incompatible_layouts_and_corrupt_replay_fail_closed() -> Result<()> {
    let dir = Directory::new();
    let mut backend = dir.backend()?;
    backend.set_current_key(1)?;
    let state = value(&mut backend, 0)?;
    state.update(1)?;
    state.update(2)?;
    let checkpoint = backend.snapshot(1)?;
    let factory = dir.factory(Default::default())?;
    let mut changed = params(full(), vec![]);
    changed.max_parallelism = 16;
    assert!(factory.restore(changed, [checkpoint.clone()]).is_err());
    assert!(factory
        .restore(
            params(full(), vec![]),
            [checkpoint.clone(), checkpoint.clone()]
        )
        .is_err());
    let path = &checkpoint.non_materialized[0].segments[0].path;
    let mut bytes = fs::read(path)?;
    bytes[45] ^= 1;
    fs::write(path, &bytes)?;
    assert!(dir.restore(checkpoint).is_err());
    Ok(())
}

#[test]
fn a_previous_writers_last_frame_is_interior_after_a_new_checkpoint() -> Result<()> {
    let dir = Directory::new();
    let mut backend = dir.backend()?;
    backend.set_current_key(42)?;
    value(&mut backend, 0)?.update(10)?;
    let first = backend.snapshot(1)?;
    let path = first.non_materialized[0].segments[0].path.clone();
    let mut restored = dir.restore(first)?;
    restored.set_current_key(42)?;
    value(&mut restored, 1)?.update(20)?;
    let second = restored.snapshot(2)?;
    let mut bytes = fs::read(&path)?;
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(&path, &bytes)?;
    assert!(dir.restore(second).is_err());
    assert_eq!(fs::read(path)?, bytes);
    Ok(())
}

#[test]
fn retained_early_checkpoint_does_not_pin_later_aborted_segments() -> Result<()> {
    let dir = Directory::new();
    let mut db = dir.backend()?;
    db.set_current_key(11)?;
    let state = value(&mut db, 0)?;
    state.update(1)?;
    let first = db.snapshot(1)?;
    db.notify_checkpoint_complete(1)?;
    db.trigger_materialization()?;

    state.update(2)?;
    let aborted = db.snapshot(2)?;
    db.trigger_materialization()?;
    assert_eq!(db.gc_stats()?.reclaimed_segments, 0);
    db.notify_checkpoint_aborted(2)?;
    assert_eq!(db.gc_stats()?.reclaimed_segments, 1);
    assert!(!aborted.non_materialized[0].segments[0].path.exists());
    let pinned = first.non_materialized[0].segments[0].path.clone();
    let mut old = dir.restore(first)?;
    old.set_current_key(11)?;
    assert_eq!(value(&mut old, 0)?.value()?, Some(1));
    drop(old);
    assert!(pinned.exists());
    db.notify_checkpoint_subsumed(1)?;
    assert!(!pinned.exists());
    assert_eq!(db.gc_stats()?.reclaimed_segments, 2);
    Ok(())
}

#[test]
fn log_only_rocksdb_rollback_discards_stale_local_writes_before_replay() -> Result<()> {
    use flink_state_rocksdb::{RocksDBOptions, RocksDBStateBackend};
    let dir = Directory::new();
    let factory = ChangelogStateBackend::new(
        RocksDBStateBackend::embedded(RocksDBOptions {
            local_db_paths: vec![dir.0.join("rocks")],
            ..Default::default()
        }),
        FsStateChangelogStorage::new(dir.0.join("log"))?,
        MaterializationConfig::default(),
    );
    let descriptor = v1::ListStateDescriptor::new("events", int());
    let mut db = factory.create_keyed_state_backend(params(full(), vec![]))?;
    db.set_current_key(5)?;
    let events = db.get_list_state(0, int(), &descriptor)?;
    events.add(10)?;
    let cp = db.snapshot(1)?;
    db.notify_checkpoint_complete(1)?;
    events.add(20)?;
    db.dispose()?;
    drop((events, db));
    let mut restored = factory.restore(params(full(), vec![]), [cp])?;
    restored.set_current_key(5)?;
    assert_eq!(restored.get_list_state(0, int(), &descriptor)?.get()?, [10]);
    let next = restored.snapshot(2)?;
    assert!(next.materialized_handles.is_empty());
    assert_eq!(next.non_materialized.len(), 1);
    Ok(())
}

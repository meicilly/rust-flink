use flink_core::{
    state::v1, AggregateFunction, AppendingState, IntSerializer, JobID, KeyGroupRange,
    KeyGroupRangeAssignment as Groups, ListState, LongSerializer, MapState, OperatorID, Serializer,
    SubtaskIndex, ValueState,
};
use flink_dstl::{FsStateChangelogReader, FsStateChangelogStorage, SequenceNumber as Sqn};
use flink_state::{
    decode_checkpoint_metadata, encode_checkpoint_metadata, rescale_operator_state, Bytes,
    CheckpointListener, CheckpointStorageAccess, KeyedBackendParameters, KeyedStateBackend,
    KeyedStateHandle, MemoryManager, OperatorSubtaskState, StateBackend, StoredCompletedCheckpoint,
    StreamStateHandle,
};
use flink_statebackend_changelog::{
    ChangelogKeyedStateBackend, ChangelogStateBackend, ChangelogStateBackendHandle,
};
use rh_common_error::Result;
use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

type Handle = Arc<dyn KeyedStateHandle>;

fn int() -> Serializer<i32> {
    Arc::new(IntSerializer)
}

fn full() -> KeyGroupRange {
    KeyGroupRange::new(0, 7).unwrap()
}

fn key(group: i32) -> i32 {
    (0..1000)
        .find(|k| Groups::assign_to_key_group(k, 8).unwrap() == group)
        .unwrap()
}

struct Sum;
impl AggregateFunction<i32, i64, i64> for Sum {
    fn create_accumulator(&self) -> i64 {
        0
    }
    fn add(&self, value: i32, acc: i64) -> Result<i64> {
        Ok(acc + i64::from(value))
    }
    fn get_result(&self, acc: i64) -> Result<i64> {
        Ok(acc * 2)
    }
    fn merge(&self, a: i64, b: i64) -> Result<i64> {
        Ok(a + b)
    }
}

struct States {
    value: Arc<dyn ValueState<i32>>,
    list: Arc<dyn ListState<i32>>,
    map: Arc<dyn MapState<i32, i32>>,
    reducing: Arc<dyn AppendingState<i32, i32>>,
    aggregating: Arc<dyn AppendingState<i32, i64>>,
}

impl States {
    fn open(db: &mut impl KeyedStateBackend<i32>) -> Result<Self> {
        Ok(Self {
            value: db.get_value_state(9, int(), &v1::ValueStateDescriptor::new("value", int()))?,
            list: db.get_list_state(9, int(), &v1::ListStateDescriptor::new("list", int()))?,
            map: db.get_map_state(9, int(), &v1::MapStateDescriptor::new("map", int(), int()))?,
            reducing: db.get_reducing_state(
                9,
                int(),
                &v1::ReducingStateDescriptor::new("reduce", int(), Arc::new(|x, y| Ok(x + y))),
            )?,
            aggregating: db.get_aggregating_state(
                9,
                int(),
                &v1::AggregatingStateDescriptor::new(
                    "aggregate",
                    Arc::new(LongSerializer),
                    Arc::new(Sum),
                ),
            )?,
        })
    }

    fn write(&self, group: i32, round: i32) -> Result<()> {
        let x = group + 100 * round;
        self.value.update(x)?;
        self.list.add(x)?;
        self.map.put(round, x)?;
        self.reducing.add(x)?;
        self.aggregating.add(x)
    }

    fn check(&self, group: i32, rounds: i32) -> Result<()> {
        let expected: Vec<_> = (1..=rounds).map(|round| group + 100 * round).collect();
        assert_eq!(self.value.value()?, expected.last().copied());
        assert_eq!(self.list.get()?, expected);
        assert_eq!(
            self.map.entries()?,
            (1..=rounds)
                .zip(expected.iter().copied())
                .collect::<Vec<_>>()
        );
        let sum: i32 = expected.iter().sum();
        assert_eq!(self.reducing.get()?, Some(sum));
        assert_eq!(self.aggregating.get()?, Some(i64::from(sum) * 2));
        Ok(())
    }
}

fn file(stream: &StreamStateHandle) -> &Path {
    let StreamStateHandle::File { path, size } = stream else {
        panic!("expected a file-backed materialization")
    };
    assert_eq!(fs::metadata(path.as_path()).unwrap().len(), *size);
    assert!(*size > 0);
    path.as_path()
}

fn check_base(cp: &ChangelogStateBackendHandle, incremental: bool) {
    assert_eq!(cp.materialized_handles.len(), 1);
    let base = &cp.materialized_handles[0];
    if incremental {
        let remote = base.as_incremental_remote().unwrap();
        file(&remote.meta_state_handle);
        assert!(!remote.shared_state.is_empty());
        for part in &remote.shared_state {
            file(&part.handle);
        }
    } else {
        file(&base.as_key_groups().unwrap().delegate);
    }
}

// Encode the erased checkpoint just as the coordinator would. Never hand a
// process-local typed handle directly to a restarted backend in these cases.
fn save(root: &Path, cp: ChangelogStateBackendHandle) -> Result<()> {
    let id = OperatorID::from_bytes([42; 16]);
    let subtask = SubtaskIndex(0);
    let checkpoint = StoredCompletedCheckpoint {
        job_id: JobID::new(),
        checkpoint_id: cp.checkpoint_id(),
        timestamp: 0,
        completion_timestamp: 1,
        operator_states: HashMap::from([(
            id,
            HashMap::from([(
                subtask,
                OperatorSubtaskState {
                    managed_keyed_state: vec![Arc::new(cp)],
                    ..Default::default()
                },
            )]),
        )]),
        metadata_handle: StreamStateHandle::Inline(Bytes::new()),
        external_pointer: "checkpoint".into(),
    };
    fs::write(
        root.join("metadata"),
        encode_checkpoint_metadata(&checkpoint)?,
    )?;
    Ok(())
}

fn load(root: &Path) -> Result<Handle> {
    let decoded = decode_checkpoint_metadata(&fs::read(root.join("metadata"))?)?;
    let id = OperatorID::from_bytes([42; 16]);
    Ok(decoded.operator_states[&id][&SubtaskIndex(0)].managed_keyed_state[0].clone())
}

fn portable(root: &Path, cp: ChangelogStateBackendHandle) -> Result<Handle> {
    save(root, cp)?;
    load(root)
}

pub struct Fixture<F> {
    pub root: PathBuf,
    pub factory: F,
    pub storage: Arc<dyn CheckpointStorageAccess>,
    pub incremental: bool,
}

impl<F, S> Fixture<F>
where
    F: Fn(&Path) -> S,
    S: StateBackend<i32>,
    S::Keyed: Send + 'static,
{
    fn open(
        &self,
        local: &str,
        range: KeyGroupRange,
        handles: Vec<Handle>,
    ) -> Result<ChangelogKeyedStateBackend<S::Keyed, i32>> {
        let delegate = (self.factory)(&self.root.join(local));
        let log = FsStateChangelogStorage::new(self.root.join("log"))?;
        let params = KeyedBackendParameters {
            operator_id: OperatorID::from_bytes([42; 16]),
            key_group_range: range,
            max_parallelism: 8,
            key_serializer: int(),
            memory_manager: Arc::new(MemoryManager::new(4096)),
            restore_handles: handles,
        };
        // Exercise direct wrapping of an opened keyed backend as well as
        // the factory path used for incremental snapshots and every restore.
        if !self.incremental && params.restore_handles.is_empty() {
            let location = self.storage.initialize_location_for_checkpoint(1)?;
            let streams = self
                .storage
                .resolve_checkpoint_storage_location(1, &location)?;
            return ChangelogKeyedStateBackend::new_with_stream_factory(
                delegate.create_keyed_state_backend(params)?,
                8,
                log.create_writer(range)?,
                Default::default(),
                streams,
            );
        }
        ChangelogStateBackend::new(delegate, log, Default::default())
            .with_checkpoint_storage(self.storage.clone())
            .create_keyed_state_backend(params)
    }

    pub fn materialize_and_rescale(&self) -> Result<()> {
        let mut db = self.open("source", full(), vec![])?;
        let states = States::open(&mut db)?;
        for group in full().iter() {
            db.set_current_key(key(group))?;
            states.write(group, 1)?;
        }
        let first = db.snapshot(11)?;
        assert!(first.materialized_handles.is_empty());
        assert_eq!(first.non_materialized.len(), 1);
        let old = &first.non_materialized[0].segments[0];
        let old_bytes = fs::read(&old.path)?;
        db.notify_checkpoint_complete(11)?;
        assert_eq!(db.snapshot(12)?.checkpointed_size(), 0);
        db.trigger_materialization()?;
        let base = db.snapshot(13)?;
        assert_eq!(base.materialized_sqn, Sqn(40));
        assert!(base.non_materialized.is_empty());
        check_base(&base, self.incremental);
        db.notify_checkpoint_complete(13)?;
        db.notify_checkpoint_subsumed(11)?;
        assert_eq!(fs::read(&old.path)?, old_bytes);
        assert_eq!(db.gc_stats()?.reclaimed_segments, 0);
        db.notify_checkpoint_aborted(12)?;
        assert!(!old.path.exists());
        assert_eq!(db.gc_stats()?.reclaimed_bytes, old.length);

        // A second confirmed cut should be able to reuse the first SST.
        for group in full().iter() {
            db.set_current_key(key(group))?;
            states.write(group, 2)?;
        }
        let middle = db.snapshot(14)?;
        db.notify_checkpoint_complete(14)?;
        let previous = &middle.non_materialized[0].segments[0];
        db.trigger_materialization()?;
        let next = db.snapshot(15)?;
        db.notify_checkpoint_complete(15)?;
        check_base(&next, self.incremental);
        assert_eq!(next.materialized_sqn, Sqn(80));
        if self.incremental {
            let one = base.materialized_handles[0]
                .as_incremental_remote()
                .unwrap();
            let two = next.materialized_handles[0]
                .as_incremental_remote()
                .unwrap();
            assert!(two.checkpoint_id > one.checkpoint_id);
            assert!(two.checkpointed_size() < two.state_size());
            assert_eq!(
                file(&one.shared_state[0].handle),
                file(&two.shared_state[0].handle)
            );
        }

        for group in full().iter() {
            db.set_current_key(key(group))?;
            states.write(group, 3)?;
        }
        let combined = db.snapshot(16)?;
        db.notify_checkpoint_complete(16)?;
        let delta = &combined.non_materialized[0];
        let live = delta.segments[0].clone();
        let live_bytes = fs::read(&live.path)?;
        assert_eq!(combined.checkpointed_size(), live.length);
        assert!(previous.path.exists());
        db.notify_checkpoint_subsumed(14)?;
        assert!(!previous.path.exists());
        assert_eq!(db.gc_stats()?.reclaimed_segments, 2);
        assert_eq!(db.gc_stats()?.reclaimed_bytes, old.length + previous.length);
        assert_eq!(fs::read(&live.path)?, live_bytes);
        assert_eq!(FsStateChangelogReader.read_strict(delta)?.len(), 40);
        assert_eq!(fs::read_dir(self.root.join("log"))?.count(), 1);
        db.dispose()?;
        drop((db, states));
        let saved = portable(&self.root, combined)?;

        let mut restored = self.open("restarted", full(), vec![saved.clone()])?;
        let states = States::open(&mut restored)?;
        for group in full().iter() {
            restored.set_current_key(key(group))?;
            states.check(group, 3)?;
        }
        // The delegate must accept a newer incremental ID after restart.
        restored.trigger_materialization()?;
        let third = restored.snapshot(17)?;
        restored.notify_checkpoint_complete(17)?;
        check_base(&third, self.incremental);
        assert!(third.non_materialized.is_empty());
        assert_eq!(third.materialized_sqn, Sqn(120));
        restored.dispose()?;
        assert_eq!(fs::read(&live.path)?, live_bytes);

        let sources = HashMap::from([(
            SubtaskIndex(0),
            OperatorSubtaskState {
                managed_keyed_state: vec![saved],
                ..Default::default()
            },
        )]);
        let mut split = HashMap::new();
        for (index, target) in rescale_operator_state(&sources, 8, 3)? {
            let range = Groups::compute_key_group_range_for_operator_index(8, 3, index.0 as i32)?;
            let mut db = self.open("split", range, target.managed_keyed_state)?;
            let states = States::open(&mut db)?;
            for group in full().iter() {
                if range.contains(group) {
                    db.set_current_key(key(group))?;
                    states.check(group, 3)?;
                    states.write(group, 4)?;
                } else {
                    assert!(db.set_current_key(key(group)).is_err());
                }
            }
            let shard = db.snapshot(18)?;
            db.notify_checkpoint_complete(18)?;
            split.insert(
                index,
                OperatorSubtaskState {
                    managed_keyed_state: vec![portable(&self.root, shard)?],
                    ..Default::default()
                },
            );
            db.dispose()?;
        }
        let merged = rescale_operator_state(&split, 8, 1)?
            .remove(&SubtaskIndex(0))
            .unwrap();
        let mut db = self.open("merged", full(), merged.managed_keyed_state)?;
        let states = States::open(&mut db)?;
        for group in full().iter() {
            db.set_current_key(key(group))?;
            states.check(group, 4)?;
        }
        db.dispose()
    }

    pub fn damage_tail_and_exit(&self, crc: bool) -> Result<()> {
        let mut db = self.open("source", full(), vec![])?;
        let states = States::open(&mut db)?;
        db.set_current_key(key(2))?;
        states.write(2, 1)?;
        db.trigger_materialization()?;
        let base = db.snapshot(21)?;
        check_base(&base, self.incremental);
        db.notify_checkpoint_complete(21)?;
        states.write(2, 2)?;
        db.snapshot(22)?;
        db.notify_checkpoint_complete(22)?;
        states.write(2, 3)?;
        assert_eq!(db.next_sequence_number()?, Sqn(15));
        states.list.add(-1)?;
        let combined = db.snapshot(23)?;
        db.notify_checkpoint_complete(23)?;
        let delta = &combined.non_materialized[0];
        assert_eq!(delta.segments.len(), 2);
        let path = delta.segments[1].path.clone();
        save(&self.root, combined)?;
        let mut bytes = fs::read(&path)?;
        if crc {
            *bytes.last_mut().unwrap() ^= 1;
        } else {
            bytes.truncate(bytes.len() - 7);
        }
        fs::write(&path, &bytes)?;
        fs::write(self.root.join("log/orphan.dstl.tmp"), b"DSTL")?;
        // Simulate abrupt process loss, bypassing all backend and writer Drop
        // handlers. The test harness starts a fresh process for each recovery.
        std::process::exit(0)
    }

    pub fn recover_tail(&self) -> Result<()> {
        let saved = load(&self.root)?;
        let original = ChangelogStateBackendHandle::from_keyed(saved.as_ref())?;
        let path = &original.non_materialized[0].segments[1].path;
        let damaged = fs::metadata(path)?.len();
        let cut = Sqn(15);
        let mut restored = self.open("source", full(), vec![saved])?;
        assert!(!self.root.join("log/orphan.dstl.tmp").exists());
        assert!(fs::metadata(path)?.len() < damaged);
        assert_eq!(restored.next_sequence_number()?, cut);
        restored.set_current_key(key(2))?;
        let states = States::open(&mut restored)?;
        states.check(2, 3)?;
        states.write(2, 4)?;
        let after = restored.snapshot(24)?;
        assert_eq!(after.non_materialized[0].to_sqn, cut);
        assert_eq!(after.non_materialized[1].from_sqn, cut);
        assert_eq!(
            FsStateChangelogReader
                .read_strict(&after.non_materialized[0])?
                .len(),
            10
        );
        restored.notify_checkpoint_complete(24)?;
        save(&self.root, after)?;
        restored.dispose()
    }

    pub fn verify_second_boot(&self) -> Result<()> {
        // The repaired extent is now an interior segment. Its normalized
        // length and sequence index must pass strict replay on the next boot.
        let mut again = self.open("second-boot", full(), vec![load(&self.root)?])?;
        again.set_current_key(key(2))?;
        States::open(&mut again)?.check(2, 4)?;
        again.dispose()
    }
}

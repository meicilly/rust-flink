//! The writer is killed while the backend and materializer are still live.
//! The reader must recover both the checkpoint manifest and its DSTL files.
use flink_core::{
    state::v1, IntSerializer, JobID, KeyGroupRange, ListState, OperatorID, SubtaskIndex, ValueState,
};
use flink_dstl::{FsStateChangelogStorage, SequenceNumber};
use flink_state::{
    CheckpointListener, CompletedCheckpointPayload, FsCompletedCheckpointStore,
    HashMapKeyedStateBackend, HashMapStateBackend, KeyedBackendParameters, KeyedStateBackend,
    MemoryManager, OperatorSubtaskState, StateBackend,
};
use flink_statebackend_changelog::{
    ChangelogKeyedStateBackend, ChangelogStateBackend, ChangelogStateBackendHandle,
    MaterializationConfig,
};
use rh_common_error::Result;
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{
    env,
    io::{self, Write},
    sync::Arc,
    thread,
};

const JOB: JobID = JobID::from_bytes([1; 16]);
const OP: OperatorID = OperatorID::from_bytes([2; 16]);
const KEYS: i32 = 2048;
const CUT: SequenceNumber = SequenceNumber(2 * KEYS as u64);
const END: SequenceNumber = SequenceNumber(4 * KEYS as u64);
type Backend = ChangelogKeyedStateBackend<HashMapKeyedStateBackend<i32>>;

fn params() -> Result<KeyedBackendParameters<i32>> {
    Ok(KeyedBackendParameters {
        operator_id: OP,
        key_group_range: KeyGroupRange::new(0, 31)?,
        max_parallelism: 32,
        key_serializer: Arc::new(IntSerializer),
        memory_manager: Arc::new(MemoryManager::new(1 << 20)),
        restore_handles: vec![],
    })
}

struct States {
    value: Arc<dyn ValueState<i32>>,
    history: Arc<dyn ListState<i32>>,
}

impl States {
    fn open(backend: &mut impl KeyedStateBackend<i32>) -> Result<Self> {
        let int = Arc::new(IntSerializer);
        Ok(Self {
            value: backend.get_value_state(
                0,
                int.clone(),
                &v1::ValueStateDescriptor::new("value", int.clone()),
            )?,
            history: backend.get_list_state(
                0,
                int.clone(),
                &v1::ListStateDescriptor::new("history", int),
            )?,
        })
    }

    fn check(&self, key: i32, history: &[i32]) -> Result<()> {
        assert_eq!(
            self.value.value()?,
            history.last().copied(),
            "value at key {key}"
        );
        // A duplicate replay would go unnoticed with idempotent value updates alone.
        assert_eq!(self.history.get()?, history, "history at key {key}");
        Ok(())
    }
}

fn write(mut backend: Backend, store: &FsCompletedCheckpointStore) -> Result<()> {
    let state = States::open(&mut backend)?;
    for key in 0..KEYS {
        backend.set_current_key(key)?;
        state.value.update(key)?;
        state.history.add(key)?;
    }
    backend.trigger_materialization()?;
    assert_eq!(backend.materialized_sqn()?, CUT);
    assert_eq!(backend.materialized_handles()?.len(), 1);

    // Two checkpoints seal distinct segments. The second must reuse the first
    // and reference the frozen base even though the live delegate has changed.
    for (id, keys) in [(1, KEYS / 4..3 * KEYS / 4), (2, 3 * KEYS / 4..5 * KEYS / 4)] {
        for key in keys {
            backend.set_current_key(key)?;
            if key < KEYS / 2 {
                state.value.clear()?;
                state.history.clear()?;
            } else {
                state.value.update(-key)?;
                state.history.add(-key)?;
            }
        }
        let handle = backend.snapshot(id)?;
        let subtask = OperatorSubtaskState {
            managed_keyed_state: vec![Arc::new(handle)],
            ..Default::default()
        };
        store.add_checkpoint_and_subsume_oldest_one(CompletedCheckpointPayload {
            job_id: JOB,
            checkpoint_id: id,
            timestamp: 10,
            completion_timestamp: 11,
            operator_states: [(OP, [(SubtaskIndex(0), subtask)].into())].into(),
        })?;
        backend.notify_checkpoint_complete(id)?;
    }
    let handle = latest(store)?;
    let delta = &handle.non_materialized[0];
    assert_eq!(delta.segments.len(), 2);
    assert_eq!((delta.from_sqn, delta.to_sqn), (CUT, END));
    // Also leave a real in-flight mutation that the coordinator never saw.
    backend.set_current_key(0)?;
    state.value.update(-999)?;
    println!("{}", serde_json::to_string(&delta.segments[1]).unwrap());
    io::stdout().flush()?;
    loop {
        thread::park();
    }
}

fn latest(store: &FsCompletedCheckpointStore) -> Result<ChangelogStateBackendHandle> {
    let cp = store.latest_checkpoint().expect("no durable checkpoint");
    assert_eq!(cp.checkpoint_id, 2);
    let keyed = &cp.operator_states[&OP][&SubtaskIndex(0)].managed_keyed_state;
    let handle = ChangelogStateBackendHandle::from_keyed(keyed[0].as_ref())?;
    assert_eq!(handle.materialized_sqn, CUT);
    assert_eq!(handle.materialized_handles.len(), 1);
    assert_eq!(handle.non_materialized.len(), 1);
    Ok(handle)
}

fn restore(factory: ChangelogStateBackend, handle: ChangelogStateBackendHandle) -> Result<()> {
    let mut base_params = params()?;
    base_params.restore_handles = handle.materialized_handles.clone();
    let mut base = HashMapStateBackend::default().create_keyed_state_backend(base_params)?;
    let frozen = States::open(&mut base)?;
    let mut restored = factory.restore(params()?, [handle])?;
    assert_eq!(restored.materialized_sqn()?, CUT);
    assert_eq!(restored.next_sequence_number()?, END);
    let state = States::open(&mut restored)?;
    for key in 0..=5 * KEYS / 4 {
        base.set_current_key(key)?;
        restored.set_current_key(key)?;
        if key < KEYS {
            frozen.check(key, &[key])?;
        } else {
            frozen.check(key, &[])?;
        }
        if key < KEYS / 4 {
            state.check(key, &[key])?;
        } else if key < KEYS / 2 || key == 5 * KEYS / 4 {
            state.check(key, &[])?;
        } else if key < KEYS {
            state.check(key, &[key, -key])?;
        } else {
            state.check(key, &[-key])?;
        }
    }
    Ok(())
}

fn main() -> Result<()> {
    let store = FsCompletedCheckpointStore::new(
        Arc::new(LocalFileSystem),
        FsPath::new("checkpoints"),
        JOB,
        2,
    )?;
    let factory = ChangelogStateBackend::new(
        HashMapStateBackend::default(),
        FsStateChangelogStorage::new("dstl")?,
        MaterializationConfig::default(),
    );
    match env::args().nth(1).as_deref() {
        Some("write") => write(factory.create_keyed_state_backend(params()?)?, &store),
        Some("restore") => restore(factory, latest(&store)?),
        _ => panic!("expected write or restore"),
    }
}

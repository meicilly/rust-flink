//! Keep the native counter handle intact. Each logical operator has its own
//! subtask entries in Flink's CRC-protected, atomically published _metadata.
use super::{
    checkpoint_error,
    pipeline::{task_error, Operator, Pipeline},
};
use flink_core::{KeyGroupRange, OperatorID, SubtaskIndex};
use flink_runtime_control::{jvm_worker::META_OPERATOR_CLASS, CompletedCheckpoint, OperatorStates};
use flink_state::{
    DistributionMode, KeyGroupsStateHandle, OperatorStateHandle, OperatorSubtaskState,
    StateMetaInfo, StreamStateHandle,
};
use rh_common_error::Result;
use std::{collections::HashMap, sync::Arc};

type Subtasks = HashMap<SubtaskIndex, OperatorSubtaskState>;

fn bytes(handle: &StreamStateHandle) -> Result<&[u8]> {
    match handle {
        StreamStateHandle::Inline(bytes) => Ok(bytes),
        _ => Err(checkpoint_error("expected an inline task snapshot")),
    }
}

fn positions_for(tasks: &Subtasks) -> Result<Vec<u64>> {
    (0..tasks.len())
        .map(|i| {
            let counter = tasks
                .get(&SubtaskIndex(i as u32))
                .and_then(|state| state.managed_operator_state.first())
                .ok_or_else(|| checkpoint_error("missing counter subtask state"))?;
            // DistributedTaskExecutor snapshots its (next, sum) tuple as JSON.
            let (next, sum): (u64, u64) = serde_json::from_slice(bytes(&counter.delegate)?)
                .map_err(|e| checkpoint_error(e.to_string()))?;
            if next == 0 || u128::from(next) * u128::from(next - 1) / 2 != u128::from(sum) {
                return Err(checkpoint_error("inconsistent source cursor"));
            }
            Ok(next - 1)
        })
        .collect()
}

pub(super) fn positions(states: &OperatorStates) -> Result<Vec<u64>> {
    let tasks = states
        .values()
        .next()
        .ok_or_else(|| checkpoint_error("missing counter state"))?;
    positions_for(tasks)
}

fn handle(name: String, data: Vec<u8>) -> OperatorStateHandle {
    OperatorStateHandle {
        state_name_to_partition_offsets: HashMap::from([(
            name,
            StateMetaInfo {
                distribution_mode: DistributionMode::SplitDistribute,
                offsets: vec![0],
            },
        )]),
        delegate: StreamStateHandle::Inline(data.into()),
    }
}

fn barrier_id(id: u64) -> Result<i64> {
    i64::try_from(id).map_err(|_| checkpoint_error("JVM checkpoint ID exceeds Java long"))
}

/// Keep the physical source cursors and all logical tasks at the same barrier.
/// The state handles share their underlying buffers with the checkpoint store.
pub(super) struct RecoveryPoint {
    pub id: u64,
    pub positions: Vec<u64>,
    pub states: OperatorStates,
}

impl RecoveryPoint {
    pub fn from_checkpoint(saved: Arc<CompletedCheckpoint>) -> Result<Self> {
        let saved = Arc::unwrap_or_clone(saved);
        let counter = OperatorID::from_bytes(*saved.job_id.as_bytes());
        let mut states = saved.operator_states;
        let cursor = states
            .remove(&counter)
            .ok_or_else(|| checkpoint_error("missing distributed cursor"))?;
        Ok(Self {
            id: saved.checkpoint_id,
            positions: positions_for(&cursor)?,
            states,
        })
    }
}

impl Operator<'_> {
    fn state_name(&self) -> String {
        let class = self
            .vertex
            .metadata
            .get(META_OPERATOR_CLASS)
            .map_or("", String::as_str);
        let fallback = if self.vertex.operator_ids.is_empty() {
            self.vertex.name.as_str()
        } else {
            ""
        };
        format!("m16.v1/{class}/{fallback}")
    }
}

impl Pipeline<'_> {
    pub async fn snapshot(
        &mut self,
        id: u64,
        timestamp: i64,
        positions: &[u64],
    ) -> Result<OperatorStates> {
        let id = barrier_id(id)?;
        if positions == self.positions && self.plan.has_timers() {
            self.tick().await?;
        } else {
            self.advance(positions).await?;
        }
        let mut states = OperatorStates::new();
        for op in &mut self.operators {
            let name = op.state_name();
            let mut subtasks = Subtasks::new();
            for (index, task) in op.tasks.iter_mut().enumerate() {
                let acc = serde_json::to_vec(&task.aggregate)
                    .map_err(|e| checkpoint_error(e.to_string()))?;
                let mut state = OperatorSubtaskState {
                    managed_operator_state: vec![handle(name.clone(), acc)],
                    ..Default::default()
                };
                if let Some(worker) = &mut task.worker {
                    let snapshot = worker
                        .snapshot_checkpoint(id, timestamp, &mut task.keyed)
                        .await
                        .map_err(|e| task_error(op.vertex, index, e))?;
                    if op.stage.has_timers() {
                        state.managed_operator_state.push(handle(
                            "m17.processing_time".into(),
                            self.processing_time.to_be_bytes().to_vec(),
                        ));
                    }
                    state
                        .raw_operator_state
                        .push(handle("m16.worker".into(), snapshot));
                    // One opaque keyed store per task. Its contents are not
                    // splittable across a change in parallelism.
                    state.raw_keyed_state.push(Arc::new(KeyGroupsStateHandle {
                        range: KeyGroupRange::new(index as i32, index as i32)?,
                        offsets: vec![0],
                        delegate: StreamStateHandle::Inline(task.keyed.snapshot()?.into()),
                    }));
                }
                subtasks.insert(SubtaskIndex(index as u32), state);
            }
            states.insert(op.id, subtasks);
        }
        Ok(states)
    }

    pub async fn restore(&mut self, saved: &RecoveryPoint) -> Result<()> {
        let id = barrier_id(saved.id)?;
        let states = &saved.states;
        let positions = &saved.positions;
        if positions.len() != self.positions.len()
            || positions.iter().any(|&p| p > self.plan.spec.target_count)
        {
            return Err(checkpoint_error("incompatible JVM source positions"));
        }
        if states.len() != self.operators.len() && !self.plan.allow_non_restored_state {
            return Err(checkpoint_error("unmapped JVM operator state"));
        }
        for op in &mut self.operators {
            let name = op.state_name();
            let subtasks = states
                .get(&op.id)
                .filter(|tasks| tasks.len() == op.tasks.len())
                .ok_or_else(|| {
                    checkpoint_error(format!("incompatible state for '{}'", op.vertex.name))
                })?;
            for (index, task) in op.tasks.iter_mut().enumerate() {
                let state = subtasks
                    .get(&SubtaskIndex(index as u32))
                    .ok_or_else(|| checkpoint_error("missing operator subtask"))?;
                let acc = state
                    .managed_operator_state
                    .first()
                    .filter(|h| h.state_name_to_partition_offsets.contains_key(&name))
                    .ok_or_else(|| {
                        checkpoint_error(format!("incompatible operator '{}'", op.vertex.name))
                    })?;
                task.aggregate = serde_json::from_slice(bytes(&acc.delegate)?)
                    .map_err(|e| checkpoint_error(e.to_string()))?;
                if let Some(worker) = &mut task.worker {
                    if let Some(clock) = state.managed_operator_state.iter().find(|h| {
                        h.state_name_to_partition_offsets
                            .contains_key("m17.processing_time")
                    }) {
                        let clock = bytes(&clock.delegate)?
                            .try_into()
                            .map_err(|_| checkpoint_error("invalid JVM processing time"))?;
                        self.processing_time = self.processing_time.max(i64::from_be_bytes(clock));
                    }
                    let keyed = state
                        .raw_keyed_state
                        .first()
                        .and_then(|h| h.as_key_groups())
                        .ok_or_else(|| checkpoint_error("missing JVM keyed state"))?;
                    let snapshot = state
                        .raw_operator_state
                        .first()
                        .ok_or_else(|| checkpoint_error("missing JVM operator state"))?;
                    task.keyed.restore(bytes(&keyed.delegate)?)?;
                    worker
                        .restore_checkpoint_with_state(
                            id,
                            bytes(&snapshot.delegate)?,
                            &mut task.keyed,
                        )
                        .await
                        .map_err(|e| task_error(op.vertex, index, e))?;
                }
            }
        }
        self.positions.clone_from(positions);
        Ok(())
    }
}

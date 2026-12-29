use super::{operators::lazy_timer_service::Timers, SnapshotUtils};
use crate::api::{
    functions::{
        BroadcastStateBootstrapContext, BroadcastStateBootstrapFunction,
        KeyedStateBootstrapContext, KeyedStateBootstrapFunction, StateBootstrapContext,
        StateBootstrapFunction,
    },
    OperatorIdentifier,
};
use flink_core::{JavaHashCode, KeyGroupRange, KeyGroupRangeAssignment, OperatorID, Serializer};
use flink_state::{
    DefaultOperatorStateBackend, HashMapStateBackend, KeyedBackendParameters, KeyedStateBackend,
    MemoryManager, OperatorSubtaskState, StateBackend,
};
use rh_common_error::Result;
use std::{hash::Hash, sync::Arc};

/// Runs one bounded input locally. A keyed task owns the complete key-group
/// range, so its output can be repartitioned by the runtime at restore time.
pub struct BootstrapStreamTask {
    operator_id: OperatorID,
    max_parallelism: i32,
}

impl BootstrapStreamTask {
    pub fn new(identifier: &OperatorIdentifier, max_parallelism: i32) -> Result<Self> {
        KeyGroupRangeAssignment::check_parallelism_preconditions(max_parallelism)?;
        Ok(Self {
            operator_id: identifier.get_operator_id(),
            max_parallelism,
        })
    }

    pub fn run<I: IntoIterator>(
        self,
        input: I,
        mut function: impl StateBootstrapFunction<I::Item>,
    ) -> Result<OperatorSubtaskState> {
        let mut backend = DefaultOperatorStateBackend::default();
        let mut ctx = StateBootstrapContext {
            backend: &mut backend,
        };
        function.initialize_state(&mut ctx)?;
        for value in input {
            function.process_element(value, &mut ctx)?;
        }
        function.snapshot_state(&mut ctx)?;
        Self::snapshot_operator(&mut backend)
    }

    pub fn run_broadcast<I: IntoIterator>(
        self,
        input: I,
        mut function: impl BroadcastStateBootstrapFunction<I::Item>,
    ) -> Result<OperatorSubtaskState> {
        let mut backend = DefaultOperatorStateBackend::default();
        let mut ctx = BroadcastStateBootstrapContext {
            backend: &mut backend,
        };
        for value in input {
            function.process_element(value, &mut ctx)?;
        }
        Self::snapshot_operator(&mut backend)
    }

    pub fn run_keyed<I, K>(
        self,
        input: I,
        mut selector: impl FnMut(&I::Item) -> K,
        key_serializer: Serializer<K>,
        mut function: impl KeyedStateBootstrapFunction<K, I::Item>,
    ) -> Result<OperatorSubtaskState>
    where
        I: IntoIterator,
        K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static,
    {
        let mut keyed =
            HashMapStateBackend::default().create_keyed_state_backend(KeyedBackendParameters {
                operator_id: self.operator_id,
                key_group_range: KeyGroupRange::new(0, self.max_parallelism - 1)?,
                max_parallelism: self.max_parallelism,
                key_serializer,
                memory_manager: Arc::new(MemoryManager::new(0)),
                restore_handles: Vec::new(),
            })?;
        let mut operator = DefaultOperatorStateBackend::default();
        let mut timers = Timers::default();
        function.open()?;
        let result: Result<_> = (|| {
            for value in input {
                let key = selector(&value);
                keyed.set_current_key(key.clone())?;
                function.process_element(
                    value,
                    &mut KeyedStateBootstrapContext {
                        key: &key,
                        keyed: &mut keyed,
                        operator: &mut operator,
                        timers: &mut timers,
                    },
                )?;
            }
            let mut state = Self::snapshot_operator(&mut operator)?;
            state
                .managed_operator_state
                .extend(timers.snapshot(self.max_parallelism)?);
            state
                .managed_keyed_state
                .extend(SnapshotUtils::snapshot(&mut keyed)?);
            Ok(state)
        })();
        // Close even on failure, preserving the original processing error.
        let closed = function.close();
        let state = result?;
        closed?;
        Ok(state)
    }

    fn snapshot_operator(
        backend: &mut DefaultOperatorStateBackend,
    ) -> Result<OperatorSubtaskState> {
        Ok(OperatorSubtaskState {
            managed_operator_state: SnapshotUtils::snapshot(backend)?.into_iter().collect(),
            ..Default::default()
        })
    }
}

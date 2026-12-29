use bytes::Bytes;
use flink_core::{KeyGroupRange, OperatorID, SubtaskIndex};
use flink_network::{InputChannelInfo, ResultSubpartitionInfo};
use rh_common_fs::FsPath;
use std::{collections::HashMap, fmt::Debug, sync::Arc};

#[derive(Debug, Clone)]
pub enum StreamStateHandle {
    File { path: FsPath, size: u64 },
    Inline(Bytes),
}

impl StreamStateHandle {
    pub fn state_size(&self) -> u64 {
        match self {
            Self::File { size, .. } => *size,
            Self::Inline(data) => data.len() as u64,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DistributionMode {
    SplitDistribute,
    Union,
    Broadcast,
}

#[derive(Debug, Clone)]
pub struct StateMetaInfo {
    pub offsets: Vec<u64>,
    pub distribution_mode: DistributionMode,
}

#[derive(Debug, Clone)]
pub struct OperatorStateHandle {
    pub state_name_to_partition_offsets: HashMap<String, StateMetaInfo>,
    pub delegate: StreamStateHandle,
}

pub trait KeyedStateHandle: Debug + Send + Sync {
    fn key_group_range(&self) -> KeyGroupRange;
    /// Full snapshots expose their stream and (possibly intersected) index.
    fn as_key_groups(&self) -> Option<&KeyGroupsStateHandle> {
        None
    }
    /// Incremental snapshots expose their shared and private file references.
    fn as_incremental_remote(&self) -> Option<&IncrementalRemoteKeyedStateHandle> {
        None
    }
    fn state_size(&self) -> u64;
    fn checkpointed_size(&self) -> u64 {
        self.state_size()
    }
    fn intersection(self: Arc<Self>, range: KeyGroupRange) -> Option<Arc<dyn KeyedStateHandle>>;
}

#[derive(Debug, Clone)]
pub struct KeyGroupsStateHandle {
    pub range: KeyGroupRange,
    pub offsets: Vec<u64>,
    pub delegate: StreamStateHandle,
}

impl KeyedStateHandle for KeyGroupsStateHandle {
    fn as_key_groups(&self) -> Option<&KeyGroupsStateHandle> {
        Some(self)
    }
    fn key_group_range(&self) -> KeyGroupRange {
        self.range
    }
    fn state_size(&self) -> u64 {
        self.delegate.state_size()
    }
    fn intersection(self: Arc<Self>, range: KeyGroupRange) -> Option<Arc<dyn KeyedStateHandle>> {
        let range = self.range.intersection(range);
        if range.is_empty() {
            return None;
        }
        let start = (range.start() - self.range.start()) as usize;
        let end = start + range.number_of_key_groups() as usize;
        Some(Arc::new(Self {
            range,
            offsets: self.offsets.get(start..end)?.to_vec(),
            delegate: self.delegate.clone(),
        }))
    }
}

#[derive(Debug, Clone)]
pub struct HandleAndLocalPath {
    pub handle: StreamStateHandle,
    pub local_path: String,
}

#[derive(Debug, Clone)]
pub struct IncrementalRemoteKeyedStateHandle {
    pub backend_identifier: [u8; 16],
    pub range: KeyGroupRange,
    pub checkpoint_id: u64,
    pub shared_state: Vec<HandleAndLocalPath>,
    pub private_state: Vec<HandleAndLocalPath>,
    pub meta_state_handle: StreamStateHandle,
    pub persisted_size_of_this_checkpoint: u64,
}

impl KeyedStateHandle for IncrementalRemoteKeyedStateHandle {
    fn as_incremental_remote(&self) -> Option<&IncrementalRemoteKeyedStateHandle> {
        Some(self)
    }
    fn key_group_range(&self) -> KeyGroupRange {
        self.range
    }
    fn state_size(&self) -> u64 {
        self.meta_state_handle.state_size()
            + self
                .shared_state
                .iter()
                .chain(&self.private_state)
                .map(|part| part.handle.state_size())
                .sum::<u64>()
    }
    fn checkpointed_size(&self) -> u64 {
        self.persisted_size_of_this_checkpoint
    }
    fn intersection(self: Arc<Self>, range: KeyGroupRange) -> Option<Arc<dyn KeyedStateHandle>> {
        // Incremental files are indivisible. Restore filters keys after download.
        if self.range.intersection(range).is_empty() {
            None
        } else {
            Some(self)
        }
    }
}

#[derive(Debug, Clone)]
pub struct ChannelStateHandle<I> {
    pub subtask_index: SubtaskIndex,
    pub info: I,
    pub delegate: StreamStateHandle,
    pub offsets: Vec<u64>,
    pub size: u64,
}

pub type InputChannelStateHandle = ChannelStateHandle<InputChannelInfo>;
pub type ResultSubpartitionStateHandle = ChannelStateHandle<ResultSubpartitionInfo>;

#[derive(Debug, Default, Clone)]
pub struct OperatorSubtaskState {
    pub managed_operator_state: Vec<OperatorStateHandle>,
    pub raw_operator_state: Vec<OperatorStateHandle>,
    pub managed_keyed_state: Vec<Arc<dyn KeyedStateHandle>>,
    pub raw_keyed_state: Vec<Arc<dyn KeyedStateHandle>>,
    pub input_channel_state: Vec<InputChannelStateHandle>,
    pub result_subpartition_state: Vec<ResultSubpartitionStateHandle>,
}

#[derive(Debug, Default, Clone)]
pub struct TaskStateSnapshot {
    pub subtask_states_by_operator_id: HashMap<OperatorID, OperatorSubtaskState>,
    pub is_task_deployed_as_finished: bool,
    pub is_task_finished: bool,
}

impl TaskStateSnapshot {
    pub fn managed_keyed_state(
        &self,
        operator: &OperatorID,
        range: KeyGroupRange,
    ) -> Vec<Arc<dyn KeyedStateHandle>> {
        self.subtask_states_by_operator_id
            .get(operator)
            .into_iter()
            .flat_map(|state| &state.managed_keyed_state)
            .filter_map(|handle| handle.clone().intersection(range))
            .collect()
    }
}

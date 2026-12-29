//! Small local snapshots shared by the task and operator harness.
use bytes::Bytes;
use flink_core::{JavaHashCode, KeyGroupRange, KeyGroupRangeAssignment, StateFuture};
use flink_state::{
    CheckpointStateOutputStream, CheckpointStreamFactory, CheckpointedStateScope, DistributionMode,
    OperatorStateHandle, OperatorSubtaskState, StateMetaInfo, StreamStateHandle,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::FsDataOutputStream;
use serde::{de::DeserializeOwned, Serialize};
use std::{
    io::{self, Write},
    sync::Arc,
};

#[derive(Default)]
pub struct MemoryCheckpointStreamFactory;

#[derive(Default)]
struct MemoryStream(Vec<u8>);
impl Write for MemoryStream {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.0.write(data)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl FsDataOutputStream for MemoryStream {
    fn position(&mut self) -> io::Result<u64> {
        Ok(self.0.len() as u64)
    }
    fn sync(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl CheckpointStateOutputStream for MemoryStream {
    fn close_and_get_handle(self: Box<Self>) -> Result<Option<StreamStateHandle>> {
        Ok(Some(StreamStateHandle::Inline(Bytes::from(self.0))))
    }
}
impl CheckpointStreamFactory for MemoryCheckpointStreamFactory {
    fn create_checkpoint_state_output_stream(
        &self,
        _: CheckpointedStateScope,
    ) -> Result<Box<dyn CheckpointStateOutputStream>> {
        Ok(Box::<MemoryStream>::default())
    }
    fn duplicate(
        &self,
        handles: &[StreamStateHandle],
        _: CheckpointedStateScope,
    ) -> Result<Vec<StreamStateHandle>> {
        Ok(handles.to_vec())
    }
}

fn serialization_error(e: serde_json::Error) -> RhError {
    RhError::new(ErrorCode::Serialization, e.to_string())
}

/// Freeze the current view before the input loop can mutate it again. Only the
/// owned image and the stream factory cross the async checkpoint boundary.
pub(crate) fn snapshot(
    name: &'static str,
    image: impl Serialize,
    storage: Arc<dyn CheckpointStreamFactory>,
) -> StateFuture<OperatorSubtaskState> {
    let bytes = serde_json::to_vec(&image).map_err(serialization_error);
    Box::pin(async move {
        let bytes = bytes?;
        let mut stream =
            storage.create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)?;
        stream.write_all(&bytes)?;
        let delegate = stream
            .close_and_get_handle()?
            .ok_or_else(|| RhError::new(ErrorCode::Checkpoint, "empty checkpoint stream"))?;
        let meta = StateMetaInfo {
            offsets: vec![0],
            distribution_mode: DistributionMode::Union,
        };
        Ok(OperatorSubtaskState {
            managed_operator_state: vec![OperatorStateHandle {
                state_name_to_partition_offsets: [(name.into(), meta)].into(),
                delegate,
            }],
            ..Default::default()
        })
    })
}

pub(crate) fn restore<T: DeserializeOwned>(
    state: Option<OperatorSubtaskState>,
    name: &str,
) -> Result<Vec<T>> {
    let mut images = Vec::new();
    for handle in state.into_iter().flat_map(|s| s.managed_operator_state) {
        if !handle.state_name_to_partition_offsets.contains_key(name) {
            continue;
        }
        let bytes = match handle.delegate {
            StreamStateHandle::Inline(data) => data,
            StreamStateHandle::File { path, .. } => Bytes::from(std::fs::read(path.as_path())?),
        };
        images.push(serde_json::from_slice(&bytes).map_err(serialization_error)?);
    }
    Ok(images)
}

#[derive(Clone, Copy)]
pub(crate) struct KeyedLayout {
    pub max: i32,
    pub range: KeyGroupRange,
}
impl KeyedLayout {
    pub fn new(max: i32, range: KeyGroupRange) -> Result<Self> {
        KeyGroupRangeAssignment::check_parallelism_preconditions(max)?;
        if range.is_empty() || range.end() >= max {
            return Err(RhError::new(
                ErrorCode::Config,
                "invalid operator key-group range",
            ));
        }
        Ok(Self { max, range })
    }
    pub fn owns(&self, key: &impl JavaHashCode) -> Result<bool> {
        Ok(self
            .range
            .contains(KeyGroupRangeAssignment::assign_to_key_group(key, self.max)?))
    }
    pub fn group(&self, key: &impl JavaHashCode) -> Result<i32> {
        let group = KeyGroupRangeAssignment::assign_to_key_group(key, self.max)?;
        if !self.range.contains(group) {
            return Err(RhError::new(
                ErrorCode::State,
                format!("key group {group} outside {:?}", self.range),
            ));
        }
        Ok(group)
    }
    pub fn check_restored_max(&self, max: i32) -> Result<()> {
        if self.max != max {
            return Err(RhError::new(
                ErrorCode::State,
                "restored max parallelism mismatch",
            ));
        }
        Ok(())
    }
}

/// Type erasure is confined to the new opt-in channel codecs. Operators that
/// never buffer typed records for a checkpoint keep their original bounds.
pub(crate) trait ElementCodec<T>: Send + Sync {
    fn encode(&self, element: &crate::StreamElement<T>) -> Result<flink_core::Buffer>;
    fn decode(&self, buffer: &flink_core::Buffer) -> Result<crate::StreamElement<T>>;
}

impl<T: Clone, S: flink_core::TypeSerializer<T>> ElementCodec<T>
    for flink_network::StreamElementSerializer<S>
{
    fn encode(&self, element: &crate::StreamElement<T>) -> Result<flink_core::Buffer> {
        use crate::StreamElement as Local;
        use flink_network::StreamElement as Wire;
        self.to_buffer(&match element {
            Local::Record(r) => Wire::Record(r.clone()),
            Local::Watermark(w) => Wire::Watermark(*w),
            Local::WatermarkStatus(s) => Wire::WatermarkStatus(*s),
            Local::LatencyMarker(m) => Wire::LatencyMarker(*m),
        })
    }

    fn decode(&self, buffer: &flink_core::Buffer) -> Result<crate::StreamElement<T>> {
        use crate::StreamElement as Local;
        use flink_network::StreamElement as Wire;
        Ok(match self.from_buffer(buffer)? {
            Wire::Record(r) => Local::Record(r),
            Wire::Watermark(w) => Local::Watermark(w),
            Wire::WatermarkStatus(s) => Local::WatermarkStatus(s),
            Wire::LatencyMarker(m) => Local::LatencyMarker(m),
        })
    }
}

pub(crate) fn with_channel_state(
    snapshot: StateFuture<OperatorSubtaskState>,
    channels: Option<flink_state::ChannelStateWriteResult>,
) -> StateFuture<OperatorSubtaskState> {
    let Some(channels) = channels else {
        return snapshot;
    };
    Box::pin(async move {
        let (mut state, input, output) =
            tokio::try_join!(snapshot, channels.input, channels.output)?;
        state.input_channel_state.extend(input);
        state.result_subpartition_state.extend(output);
        Ok(state)
    })
}

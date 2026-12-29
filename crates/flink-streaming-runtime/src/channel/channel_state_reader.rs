//! Recovery is synchronous and runs before live input is requested.
use super::{
    invalid,
    serializer::{decode, Channel},
    ChannelStateHandle, InputChannelInfo, InputChannelStateHandle, ResultSubpartitionInfo,
    ResultSubpartitionStateHandle,
};
use bytes::Bytes;
use flink_core::Buffer;
use flink_state::{FsCheckpointStorage, StreamStateHandle};
use rh_common_error::Result;
use rh_common_fs::{FileSystem, LocalFileSystem};
use std::io::Read;

#[derive(Default, Clone)]
pub struct SequentialChannelStateReaderImpl {
    storage: Option<FsCheckpointStorage>,
    checkpoint_id: Option<u64>,
}

pub type ChannelStateReader = SequentialChannelStateReaderImpl;

impl SequentialChannelStateReaderImpl {
    /// Use the same registry as the producer, including its mem:// namespace.
    /// Default construction supports inline and local streaming handles.
    pub fn new(storage: FsCheckpointStorage) -> Self {
        Self {
            storage: Some(storage),
            checkpoint_id: None,
        }
    }

    pub fn for_checkpoint(mut self, id: u64) -> Self {
        self.checkpoint_id = Some(id);
        self
    }

    pub(crate) fn read_handle(&self, handle: &StreamStateHandle) -> Result<Bytes> {
        if let Some(storage) = &self.storage {
            return storage.read_state_handle(handle);
        }
        match handle {
            StreamStateHandle::Inline(bytes) => Ok(bytes.clone()),
            StreamStateHandle::File { path, size } => {
                let mut data = Vec::new();
                LocalFileSystem
                    .open(path)?
                    .take(size.saturating_add(1))
                    .read_to_end(&mut data)?;
                if data.len() as u64 != *size {
                    return Err(invalid("channel state length mismatch"));
                }
                Ok(data.into())
            }
        }
    }

    fn read<I: Channel>(&self, handles: &[ChannelStateHandle<I>]) -> Result<Vec<(I, Buffer)>> {
        let Some(first) = handles.first() else {
            return Ok(Vec::new());
        };
        let bytes = self.read_handle(&first.delegate)?;
        decode(&bytes, handles, self.checkpoint_id)
    }

    pub fn read_input_data(
        &self,
        handles: &[InputChannelStateHandle],
    ) -> Result<Vec<(InputChannelInfo, Buffer)>> {
        self.read(handles)
    }

    pub fn read_output_data(
        &self,
        handles: &[ResultSubpartitionStateHandle],
    ) -> Result<Vec<(ResultSubpartitionInfo, Buffer)>> {
        self.read(handles)
    }
}

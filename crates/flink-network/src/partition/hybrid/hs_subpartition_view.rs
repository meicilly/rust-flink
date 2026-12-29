use super::HsMemoryDataManager;
use crate::partition::bounded_data::DiskReader;
use crate::pipeline::network_error;
use crate::{BufferAndBacklog, ResultSubpartitionView};
use flink_core::DataType;
use rh_common_error::Result;
use std::sync::Arc;
use std::task::Waker;

/// A view owns one cursor and opens independent file handles on its first
/// cache miss. None while producing means "not ready", never end of input.
/// Only the FIFO EndOfPartition event denotes completion.
pub struct HsSubpartitionView {
    manager: Arc<HsMemoryDataManager>,
    target: usize,
    reader: Option<u64>,
    disk: Option<DiskReader>,
}

impl HsSubpartitionView {
    pub(super) fn new(manager: Arc<HsMemoryDataManager>, target: usize) -> Result<Self> {
        let reader = Some(manager.register(target)?);
        Ok(Self {
            manager,
            target,
            reader,
            disk: None,
        })
    }

    fn id(&self) -> Result<u64> {
        self.reader
            .ok_or_else(|| network_error("hybrid view released"))
    }

    fn close(&mut self) {
        if let Some(id) = self.reader.take() {
            self.manager.unregister(self.target, id);
        }
        self.disk = None;
    }
}

impl Drop for HsSubpartitionView {
    fn drop(&mut self) {
        self.close();
    }
}

impl ResultSubpartitionView for HsSubpartitionView {
    fn next_buffer(&mut self) -> Result<Option<BufferAndBacklog>> {
        self.manager.next(self.target, self.id()?, &mut self.disk)
    }
    fn peek_data_type(&mut self, waker: Option<&Waker>) -> Result<Option<DataType>> {
        self.manager.peek(self.target, self.id()?, waker)
    }
    fn notify_data_available(&self) {
        self.manager.notify(Some(self.target));
    }
    fn notify_priority_event(&self, _: i32) {
        self.notify_data_available();
    }
    fn resume_consumption(&mut self) -> Result<()> {
        self.peek_data_type(None).map(|_| ())
    }
    fn acknowledge_all_data_processed(&mut self) {}
    fn release_all_resources(&mut self) -> Result<()> {
        self.close();
        Ok(())
    }
    fn is_released(&self) -> bool {
        self.reader.is_none() || self.manager.is_released()
    }
}

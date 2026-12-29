//! Blocking results have one writer per output, and no shared read cursor.
use super::{
    check_buffer_size, event_buffer, file_base, write_record, BoundedData, BoundedDataReader,
    BufferAndBacklog, FileChannelBoundedData, NetworkEvent, Phase, ResultPartitionWriter,
    ResultSubpartitionView,
};
use crate::pipeline::network_error;
use crate::{CompressionConfig, MAX_FRAME_SIZE};
use async_trait::async_trait;
use bytes::Bytes;
use flink_core::{DataType, ResultPartitionID};
use rh_common_error::{Result, RhError};
use std::path::Path;
use std::sync::{Arc, Mutex, RwLock};
use std::task::Waker;

pub struct BoundedBlockingSubpartition {
    data: Mutex<FileChannelBoundedData>,
    buffer_size: usize,
}

impl BoundedBlockingSubpartition {
    pub fn new(
        base: impl AsRef<Path>,
        buffer_size: usize,
        compression: CompressionConfig,
    ) -> Result<Self> {
        check_buffer_size(buffer_size)?;
        Ok(Self {
            data: Mutex::new(FileChannelBoundedData::create_with_compression(
                base,
                compression,
            )?),
            buffer_size,
        })
    }

    pub fn open_existing(base: impl AsRef<Path>) -> Result<Self> {
        let data = FileChannelBoundedData::open_existing(base)?;
        data.check_end()?;
        Ok(Self {
            data: Mutex::new(data),
            buffer_size: MAX_FRAME_SIZE,
        })
    }

    pub fn emit_record(&self, record: &[u8]) -> Result<()> {
        let mut data = self.data.lock().unwrap();
        write_record(record, self.buffer_size, |buffer| data.write_buffer(buffer))
    }

    pub fn emit_event(&self, event: &NetworkEvent, priority: bool) -> Result<()> {
        if *event == NetworkEvent::EndOfPartition {
            return self.finish();
        }
        self.data
            .lock()
            .unwrap()
            .write_buffer(event_buffer(event, priority))
    }

    pub fn flush(&self) -> Result<()> {
        self.data.lock().unwrap().flush()
    }

    pub fn finish(&self) -> Result<()> {
        let mut data = self.data.lock().unwrap();
        if !data.is_finished() {
            data.write_buffer(event_buffer(&NetworkEvent::EndOfPartition, false))?;
            data.finish()?;
        }
        Ok(())
    }

    pub fn create_view(&self) -> Result<BoundedBlockingSubpartitionView> {
        Ok(BoundedBlockingSubpartitionView {
            reader: Some(self.data.lock().unwrap().create_reader()?),
        })
    }

    pub fn release(&self) -> Result<()> {
        self.data.lock().unwrap().release()
    }
}

pub struct BoundedBlockingSubpartitionView {
    reader: Option<BoundedDataReader>,
}

impl BoundedBlockingSubpartitionView {
    fn reader(&mut self) -> Result<&mut BoundedDataReader> {
        self.reader
            .as_mut()
            .ok_or_else(|| network_error("blocking view released"))
    }
}

impl ResultSubpartitionView for BoundedBlockingSubpartitionView {
    fn next_buffer(&mut self) -> Result<Option<BufferAndBacklog>> {
        let reader = self.reader()?;
        let sequence_number = reader.position() as i32;
        let Some(buffer) = reader.next_buffer()? else {
            return Ok(None);
        };
        Ok(Some(BufferAndBacklog {
            buffer,
            backlog: reader.backlog(),
            next_data_type: reader.peek_data_type()?,
            sequence_number,
        }))
    }

    fn peek_data_type(&mut self, _: Option<&Waker>) -> Result<Option<DataType>> {
        self.reader()?.peek_data_type()
    }
    fn notify_data_available(&self) {}
    fn notify_priority_event(&self, _: i32) {}
    fn resume_consumption(&mut self) -> Result<()> {
        self.reader()?.peek_data_type().map(|_| ())
    }
    fn acknowledge_all_data_processed(&mut self) {}
    fn release_all_resources(&mut self) -> Result<()> {
        self.reader = None;
        Ok(())
    }
    fn is_released(&self) -> bool {
        self.reader
            .as_ref()
            .is_none_or(BoundedDataReader::is_released)
    }
}

/// Clones share the partition lifecycle. Single-output writes can proceed in
/// parallel. A broadcast, finish or release excludes concurrent writers.
#[derive(Clone)]
pub struct BoundedBlockingResultPartition {
    id: ResultPartitionID,
    outputs: Arc<[BoundedBlockingSubpartition]>,
    phase: Arc<RwLock<Phase>>,
}

impl BoundedBlockingResultPartition {
    pub fn new(
        id: ResultPartitionID,
        count: u32,
        buffer_size: usize,
        data_dir: impl AsRef<Path>,
    ) -> Result<Self> {
        Self::new_with_compression(
            id,
            count,
            buffer_size,
            data_dir,
            CompressionConfig::default(),
        )
    }

    pub fn new_with_compression(
        id: ResultPartitionID,
        count: u32,
        buffer_size: usize,
        data_dir: impl AsRef<Path>,
        compression: CompressionConfig,
    ) -> Result<Self> {
        Self::build(id, count, data_dir.as_ref(), Phase::Created, |path| {
            BoundedBlockingSubpartition::new(path, buffer_size, compression)
        })
    }

    /// Reopen a finished partition with the original identity and fan-out.
    /// The codec and decoded length are carried by each compressed buffer.
    pub fn open_existing(
        id: ResultPartitionID,
        count: u32,
        data_dir: impl AsRef<Path>,
    ) -> Result<Self> {
        Self::build(id, count, data_dir.as_ref(), Phase::Finished, |path| {
            BoundedBlockingSubpartition::open_existing(path)
        })
    }

    fn build(
        id: ResultPartitionID,
        count: u32,
        dir: &Path,
        phase: Phase,
        open: impl Fn(&Path) -> Result<BoundedBlockingSubpartition>,
    ) -> Result<Self> {
        if count == 0 {
            return Err(network_error("empty blocking partition"));
        }
        let outputs = (0..count)
            .map(|index| open(&file_base(dir, "blocking", id, count, index)))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            id,
            outputs: outputs.into(),
            phase: Arc::new(RwLock::new(phase)),
        })
    }

    fn output(&self, index: u32) -> Result<&BoundedBlockingSubpartition> {
        self.outputs
            .get(index as usize)
            .ok_or_else(|| network_error("invalid subpartition"))
    }

    pub fn create_view(&self, index: u32) -> Result<BoundedBlockingSubpartitionView> {
        let phase = self.phase.read().unwrap();
        if *phase != Phase::Finished {
            return Err(network_error("blocking result unavailable"));
        }
        self.output(index)?.create_view()
    }

    fn for_each_output(
        &self,
        op: impl Fn(&BoundedBlockingSubpartition) -> Result<()>,
    ) -> Result<()> {
        let mut phase = self.phase.write().unwrap();
        phase.writable()?;
        self.outputs
            .iter()
            .try_for_each(op)
            .inspect_err(|_| *phase = Phase::Failed)
    }

    /// As with ResultPartitionWriter::release, but reports file removal errors.
    pub fn try_release(&self) -> Result<()> {
        *self.phase.write().unwrap() = Phase::Released;
        let mut result = Ok(());
        for output in self.outputs.iter() {
            result = result.and(output.release());
        }
        result
    }
}

#[async_trait]
impl ResultPartitionWriter for BoundedBlockingResultPartition {
    fn setup(&mut self) -> Result<()> {
        self.phase.write().unwrap().setup()
    }
    fn partition_id(&self) -> ResultPartitionID {
        self.id
    }
    fn number_of_subpartitions(&self) -> u32 {
        self.outputs.len() as u32
    }
    async fn available(&mut self) -> Result<()> {
        self.phase.read().unwrap().writable()
    }
    fn emit_record(&mut self, record: Bytes, target: u32) -> Result<()> {
        let phase = self.phase.read().unwrap();
        phase.writable()?;
        self.output(target)?.emit_record(&record)
    }
    fn broadcast_record(&mut self, record: Bytes) -> Result<()> {
        self.for_each_output(|output| output.emit_record(&record))
    }
    fn broadcast_event(&mut self, event: NetworkEvent, priority: bool) -> Result<()> {
        if event == NetworkEvent::EndOfPartition {
            return self.finish();
        }
        self.for_each_output(|output| output.emit_event(&event, priority))
    }
    fn aligned_barrier_timeout(&mut self, _: u64) -> Result<()> {
        Ok(())
    }
    fn abort_checkpoint(&mut self, _: u64, _: &RhError) {}
    fn create_subpartition_view(&mut self, index: u32) -> Result<Box<dyn ResultSubpartitionView>> {
        Ok(Box::new(self.create_view(index)?))
    }
    fn flush_all(&mut self) -> Result<()> {
        self.for_each_output(BoundedBlockingSubpartition::flush)
    }
    fn finish(&mut self) -> Result<()> {
        let mut phase = self.phase.write().unwrap();
        if *phase != Phase::Finished {
            phase.writable()?;
            *phase = Phase::Failed;
            self.outputs
                .iter()
                .try_for_each(BoundedBlockingSubpartition::finish)?;
            *phase = Phase::Finished;
        }
        Ok(())
    }
    fn is_finished(&self) -> bool {
        *self.phase.read().unwrap() == Phase::Finished
    }
    fn release(&mut self, _: Option<RhError>) {
        let _ = self.try_release();
    }
}

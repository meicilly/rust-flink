//! A file pair is allocated on the first spill of an output. Its entry
//! number is the buffer index. Each output can append independently.
use super::HybridShuffleConfig;
use crate::partition::bounded_data::DiskReader;
use crate::partition::{file_base, BoundedData, FileChannelBoundedData, Phase};
use crate::pipeline::network_error;
use crate::CompressionConfig;
use flink_core::{Buffer, DataType, ResultPartitionID};
use rh_common_error::Result;
use std::path::PathBuf;
use std::sync::{Mutex, RwLock};

struct Output {
    base: PathBuf,
    store: Mutex<Option<FileChannelBoundedData>>,
}

pub struct HsFileDataManager {
    outputs: Vec<Output>,
    compression: CompressionConfig,
    phase: RwLock<Phase>,
}

impl HsFileDataManager {
    pub fn new(id: ResultPartitionID, count: u32, config: &HybridShuffleConfig) -> Result<Self> {
        config.validate()?;
        if count == 0 {
            return Err(network_error("empty hybrid partition"));
        }
        let outputs = (0..count)
            .map(|index| Output {
                base: file_base(&config.data_dir, "hybrid", id, count, index),
                store: Mutex::default(),
            })
            .collect();
        Ok(Self {
            outputs,
            compression: config.compression,
            phase: RwLock::new(Phase::Writing),
        })
    }

    /// Rebuild all per-output indices from sealed files. No data payloads
    /// are prefetched, and reopening never creates a missing file.
    pub fn open_existing(
        id: ResultPartitionID,
        count: u32,
        config: &HybridShuffleConfig,
    ) -> Result<Self> {
        let mut manager = Self::new(id, count, config)?;
        for output in &mut manager.outputs {
            *output.store.get_mut().unwrap() =
                Some(FileChannelBoundedData::open_existing(&output.base)?);
        }
        *manager.phase.get_mut().unwrap() = Phase::Finished;
        Ok(manager)
    }

    fn output(&self, index: u32) -> Result<&Output> {
        self.outputs
            .get(index as usize)
            .ok_or_else(|| network_error("invalid hybrid subpartition"))
    }

    /// Append the next sequential index and return the encoded payload size.
    /// Readers never see a partially written index entry.
    pub fn spill(&self, subpartition: u32, buffer_index: usize, buffer: Buffer) -> Result<u64> {
        let phase = self.phase.read().unwrap();
        phase.writable()?;
        let output = self.output(subpartition)?;
        let mut store = output.store.lock().unwrap();
        if store.as_ref().map_or(0, |data| data.len()) != buffer_index {
            return Err(network_error("out-of-order hybrid spill"));
        }
        if store.is_none() {
            *store = Some(FileChannelBoundedData::create_with_compression(
                &output.base,
                self.compression,
            )?);
        }
        let data = store.as_mut().unwrap();
        let before = data.size();
        data.write_buffer(buffer)?;
        Ok(data.size() - before)
    }

    pub fn read_buffer(&self, subpartition: u32, buffer_index: usize) -> Result<Buffer> {
        let (mut reader, kind) = {
            let store = self.output(subpartition)?.store.lock().unwrap();
            let data = store
                .as_ref()
                .ok_or_else(|| network_error("missing hybrid spill"))?;
            let kind = data
                .kinds()
                .get(buffer_index)
                .ok_or_else(|| network_error("missing hybrid buffer"))?;
            (data.disk_reader()?, *kind)
        };
        reader.read_buffer(buffer_index, kind)
    }

    pub(super) fn reader(&self, subpartition: u32) -> Result<DiskReader> {
        self.output(subpartition)?
            .store
            .lock()
            .unwrap()
            .as_ref()
            .ok_or_else(|| network_error("missing hybrid spill"))?
            .disk_reader()
    }

    pub(super) fn recovered_kinds(&self, subpartition: u32) -> Result<Vec<DataType>> {
        let store = self.output(subpartition)?.store.lock().unwrap();
        let data = store
            .as_ref()
            .ok_or_else(|| network_error("missing hybrid spill"))?;
        data.check_end()?;
        Ok(data.kinds().to_vec())
    }

    pub fn flush(&self) -> Result<()> {
        let phase = self.phase.read().unwrap();
        phase.writable()?;
        for output in &self.outputs {
            if let Some(data) = output.store.lock().unwrap().as_mut() {
                data.flush()?;
            }
        }
        Ok(())
    }

    pub fn finish(&self) -> Result<()> {
        let mut phase = self.phase.write().unwrap();
        if *phase == Phase::Finished {
            return Ok(());
        }
        phase.writable()?;
        *phase = Phase::Failed;
        for output in &self.outputs {
            let mut store = output.store.lock().unwrap();
            if store.is_none() {
                *store = Some(FileChannelBoundedData::create_with_compression(
                    &output.base,
                    self.compression,
                )?);
            }
            store.as_mut().unwrap().finish()?;
        }
        *phase = Phase::Finished;
        Ok(())
    }

    pub fn release(&self) -> Result<()> {
        let mut phase = self.phase.write().unwrap();
        *phase = Phase::Released;
        let mut result = Ok(());
        for output in &self.outputs {
            if let Some(mut data) = output.store.lock().unwrap().take() {
                result = result.and(data.release());
            }
        }
        result
    }
}

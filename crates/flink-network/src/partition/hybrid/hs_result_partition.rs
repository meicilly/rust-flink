use super::{HsMemoryDataManager, HsSubpartitionView, HybridShuffleConfig, HybridShuffleMetrics};
use crate::partition::{event_buffer, write_record, Phase};
use crate::pipeline::network_error;
use crate::{NetworkEvent, ResultPartitionWriter, ResultSubpartitionView};
use async_trait::async_trait;
use bytes::Bytes;
use flink_core::ResultPartitionID;
use rh_common_error::{Result, RhError};
use std::sync::{Arc, Mutex, RwLock};

/// Clone to obtain another producer handle. The output lock spans a whole
/// framed record, so concurrent producers cannot interleave its fragments.
/// Views never acquire a producer lock.
#[derive(Clone)]
pub struct HsResultPartition {
    id: ResultPartitionID,
    memory: Arc<HsMemoryDataManager>,
    producers: Arc<[Mutex<()>]>,
    phase: Arc<RwLock<Phase>>,
}

impl HsResultPartition {
    pub fn new(id: ResultPartitionID, count: u32, config: HybridShuffleConfig) -> Result<Self> {
        Self::build(id, count, config, false)
    }

    pub fn open_existing(
        id: ResultPartitionID,
        count: u32,
        config: HybridShuffleConfig,
    ) -> Result<Self> {
        Self::build(id, count, config, true)
    }

    fn build(
        id: ResultPartitionID,
        count: u32,
        config: HybridShuffleConfig,
        recover: bool,
    ) -> Result<Self> {
        let memory = Arc::new(HsMemoryDataManager::new(id, count, config, recover)?);
        let producers = (0..count).map(|_| Mutex::new(())).collect();
        let phase = if recover {
            Phase::Finished
        } else {
            Phase::Created
        };
        Ok(Self {
            id,
            memory,
            producers,
            phase: Arc::new(RwLock::new(phase)),
        })
    }

    pub fn memory_manager(&self) -> &HsMemoryDataManager {
        &self.memory
    }

    pub fn metrics(&self) -> HybridShuffleMetrics {
        self.memory.metrics()
    }

    pub fn memory_used_bytes(&self) -> usize {
        self.memory.memory_used_bytes()
    }

    pub fn create_view(&self, target: u32) -> Result<HsSubpartitionView> {
        let phase = self.phase.read().unwrap();
        if !matches!(*phase, Phase::Writing | Phase::Finished) {
            return Err(network_error("hybrid result unavailable"));
        }
        HsSubpartitionView::new(self.memory.clone(), target as usize)
    }

    fn write(&self, record: &[u8], target: u32) -> Result<()> {
        write_record(record, self.memory.config.buffer_size, |buffer| {
            self.memory.append(target, buffer)
        })
    }

    // Wake after dropping all producer locks. A waker may synchronously
    // re-enter this partition. Failures wake readers of every output.
    fn publish(&self, target: Option<usize>, result: Result<()>) -> Result<()> {
        if let Err(err) = &result {
            self.memory.fail(err);
            self.memory.notify(None);
        } else {
            self.memory.notify(target);
        }
        result
    }

    fn broadcast(&self, op: impl Fn(u32) -> Result<()>) -> Result<()> {
        let mut phase = self.phase.write().unwrap();
        phase.writable()?;
        let result = (0..self.number_of_subpartitions()).try_for_each(op);
        if result.is_err() {
            *phase = Phase::Failed;
        }
        drop(phase);
        self.publish(None, result)
    }

    fn finish_inner(&self, force_persistent: bool) -> Result<()> {
        let mut phase = self.phase.write().unwrap();
        if *phase == Phase::Finished {
            return Ok(());
        }
        phase.writable()?;
        let end = event_buffer(&NetworkEvent::EndOfPartition, false);
        let result = (0..self.number_of_subpartitions())
            .try_for_each(|index| self.memory.append(index, end.clone()))
            .and_then(|_| self.memory.finish(force_persistent));
        *phase = if result.is_ok() {
            Phase::Finished
        } else {
            Phase::Failed
        };
        drop(phase);
        self.publish(None, result)
    }

    /// Use instead of finish to persist even a wholly in-memory selective
    /// output for subsequent open_existing calls.
    pub fn finish_persistent(&mut self) -> Result<()> {
        self.finish_inner(true)
    }

    pub fn try_release(&self, cause: Option<RhError>) -> Result<()> {
        *self.phase.write().unwrap() = Phase::Released;
        self.memory.release(cause.as_ref())
    }
}

#[async_trait]
impl ResultPartitionWriter for HsResultPartition {
    fn setup(&mut self) -> Result<()> {
        self.phase.write().unwrap().setup()
    }
    fn partition_id(&self) -> ResultPartitionID {
        self.id
    }
    fn number_of_subpartitions(&self) -> u32 {
        self.producers.len() as u32
    }
    async fn available(&mut self) -> Result<()> {
        self.phase.read().unwrap().writable()
    }
    fn emit_record(&mut self, record: Bytes, target: u32) -> Result<()> {
        let phase = self.phase.read().unwrap();
        phase.writable()?;
        let output = self
            .producers
            .get(target as usize)
            .ok_or_else(|| network_error("invalid hybrid subpartition"))?;
        let result = {
            let _producer = output.lock().unwrap();
            self.write(&record, target)
        };
        drop(phase);
        self.publish(Some(target as usize), result)
    }
    fn broadcast_record(&mut self, record: Bytes) -> Result<()> {
        self.broadcast(|target| self.write(&record, target))
    }
    fn broadcast_event(&mut self, event: NetworkEvent, priority: bool) -> Result<()> {
        if event == NetworkEvent::EndOfPartition {
            return self.finish();
        }
        let buffer = event_buffer(&event, priority);
        self.broadcast(|target| self.memory.append(target, buffer.clone()))
    }
    fn aligned_barrier_timeout(&mut self, _: u64) -> Result<()> {
        Ok(())
    }
    fn abort_checkpoint(&mut self, _: u64, _: &RhError) {}
    fn create_subpartition_view(&mut self, index: u32) -> Result<Box<dyn ResultSubpartitionView>> {
        Ok(Box::new(self.create_view(index)?))
    }
    fn flush_all(&mut self) -> Result<()> {
        let phase = self.phase.write().unwrap();
        phase.writable()?;
        self.memory.files.flush()
    }
    fn finish(&mut self) -> Result<()> {
        self.finish_inner(false)
    }
    fn is_finished(&self) -> bool {
        *self.phase.read().unwrap() == Phase::Finished
    }
    fn release(&mut self, cause: Option<RhError>) {
        let _ = self.try_release(cause);
    }
}

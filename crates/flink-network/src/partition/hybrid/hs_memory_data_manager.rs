//! The persisted prefix and the resident suffix of each FIFO can overlap.
//! Eviction always removes a queue head. This keeps the on-disk index dense
//! and makes both lookup and recovery independent of the number of readers.
use super::{HsFileDataManager, HybridShuffleConfig, HybridShuffleMetrics, HybridSpillingStrategy};
use crate::buffer::is_data;
use crate::partition::bounded_data::DiskReader;
use crate::pipeline::network_error;
use crate::wait::wake_all;
use crate::{BufferAndBacklog, MAX_FRAME_SIZE};
use flink_core::{Buffer, DataType, ResultPartitionID};
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::task::Waker;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HsBufferLocation {
    Memory,
    MemoryAndDisk,
    Disk,
}

#[derive(Default)]
struct Cursor {
    position: usize,
    data_read: usize,
    waiter: Option<Waker>,
}

struct Resident {
    arrival: u64,
    buffer: Buffer,
}

#[derive(Default)]
struct Queue {
    kinds: Vec<DataType>,
    data_count: usize,
    persisted: usize,
    resident: VecDeque<Resident>,
    readers: HashMap<u64, Cursor>,
    furthest_consumed: usize,
}

impl Queue {
    fn first_resident(&self) -> usize {
        self.kinds.len() - self.resident.len()
    }

    // All live views have passed this prefix. A new replay starts at zero.
    fn watermark(&self) -> usize {
        self.readers
            .values()
            .map(|c| c.position)
            .min()
            .unwrap_or(self.furthest_consumed)
    }

    fn location(&self, index: usize) -> Option<HsBufferLocation> {
        if index >= self.kinds.len() {
            None
        } else if index < self.first_resident() {
            Some(HsBufferLocation::Disk)
        } else if index < self.persisted {
            Some(HsBufferLocation::MemoryAndDisk)
        } else {
            Some(HsBufferLocation::Memory)
        }
    }

    fn wake(&mut self) -> impl Iterator<Item = Waker> + '_ {
        self.readers.values_mut().filter_map(|c| c.waiter.take())
    }
}

#[derive(Default)]
struct State {
    queues: Vec<Queue>,
    used: usize,
    peak: usize,
    arrival: u64,
    next_reader: u64,
    metrics: HybridShuffleMetrics,
    released: bool,
    failure: Option<(ErrorCode, String)>,
}

impl State {
    fn check(&self) -> Result<()> {
        if let Some((code, message)) = &self.failure {
            return Err(RhError::new(*code, message));
        }
        if self.released {
            return Err(network_error("hybrid shuffle released"));
        }
        Ok(())
    }

    fn spilled(&mut self, target: usize, bytes: u64) {
        self.queues[target].persisted += 1;
        self.metrics.spilled_buffers += 1;
        self.metrics.spilled_bytes += bytes;
    }

    fn victim(&self) -> Option<usize> {
        self.queues
            .iter()
            .enumerate()
            .filter_map(|(index, queue)| {
                let front = queue.resident.front()?;
                let unread = queue.first_resident() >= queue.watermark();
                Some((unread, front.arrival, index))
            })
            .min()
            .map(|(_, _, index)| index)
    }
}

pub struct HsMemoryDataManager {
    pub(super) config: HybridShuffleConfig,
    pub(super) files: HsFileDataManager,
    state: Mutex<State>,
    // Serializes admission and eviction, never acquisition of read buffers.
    // Full-mode producers mirror to independent files before taking this lock.
    admission: Mutex<()>,
}

impl HsMemoryDataManager {
    pub(super) fn new(
        id: ResultPartitionID,
        count: u32,
        config: HybridShuffleConfig,
        recover: bool,
    ) -> Result<Self> {
        let files = if recover {
            HsFileDataManager::open_existing(id, count, &config)?
        } else {
            HsFileDataManager::new(id, count, &config)?
        };
        let mut state = State::default();
        for index in 0..count {
            let mut queue = Queue::default();
            if recover {
                queue.kinds = files.recovered_kinds(index)?;
                queue.persisted = queue.kinds.len();
                queue.data_count = queue.kinds.iter().filter(|&&kind| is_data(kind)).count();
            }
            state.queues.push(queue);
        }
        Ok(Self {
            config,
            files,
            state: Mutex::new(state),
            admission: Mutex::new(()),
        })
    }

    pub fn metrics(&self) -> HybridShuffleMetrics {
        self.state.lock().unwrap().metrics
    }

    pub fn memory_used_bytes(&self) -> usize {
        self.state.lock().unwrap().used
    }

    pub fn peak_memory_used_bytes(&self) -> usize {
        self.state.lock().unwrap().peak
    }

    pub fn buffer_location(&self, subpartition: u32, index: usize) -> Option<HsBufferLocation> {
        self.state
            .lock()
            .unwrap()
            .queues
            .get(subpartition as usize)?
            .location(index)
    }

    pub fn consumed_watermark(&self, subpartition: u32) -> Option<usize> {
        self.state
            .lock()
            .unwrap()
            .queues
            .get(subpartition as usize)
            .map(Queue::watermark)
    }

    // Only the producer holding admission (or the exclusive finisher) can
    // move a queue head. Readers can still clone it during the disk write.
    fn persist_next(&self, target: usize) -> Result<()> {
        let (index, buffer) = {
            let state = self.state.lock().unwrap();
            let queue = &state.queues[target];
            let index = queue.persisted;
            let buffer = queue.resident[index - queue.first_resident()]
                .buffer
                .clone();
            (index, buffer)
        };
        let bytes = self.files.spill(target as u32, index, buffer)?;
        self.state.lock().unwrap().spilled(target, bytes);
        Ok(())
    }

    fn make_room(&self, target: usize, size: usize) -> Result<()> {
        let budget = self.config.memory_budget_bytes;
        loop {
            let (victim, needs_spill) = {
                let state = self.state.lock().unwrap();
                let victim = if size > budget {
                    // Direct spill must follow this output's previous indices.
                    let queue = &state.queues[target];
                    if queue.resident.is_empty() {
                        return Ok(());
                    }
                    target
                } else if state.used <= budget - size {
                    return Ok(());
                } else {
                    state.victim().expect("nonzero resident bytes")
                };
                let queue = &state.queues[victim];
                (victim, queue.first_resident() == queue.persisted)
            };
            if needs_spill {
                self.persist_next(victim)?;
            }
            let mut state = self.state.lock().unwrap();
            let evicted = state.queues[victim].resident.pop_front().unwrap();
            state.used -= evicted.buffer.readable_bytes();
        }
    }

    // Called with the output's producer lock held for the entire record.
    pub(super) fn append(&self, subpartition: u32, buffer: Buffer) -> Result<()> {
        let target = subpartition as usize;
        let index = {
            let state = self.state.lock().unwrap();
            state.check()?;
            state.queues[target].kinds.len()
        };
        let size = buffer.readable_bytes();
        if size > MAX_FRAME_SIZE || index > i32::MAX as usize {
            return Err(network_error("hybrid shuffle buffer limit exceeded"));
        }
        let mirror = self.config.spilling_strategy == HybridSpillingStrategy::Full;
        let mut written = if mirror {
            Some(self.files.spill(subpartition, index, buffer.clone())?)
        } else {
            None
        };
        let _admission = self.admission.lock().unwrap();
        let bypass = size > self.config.memory_budget_bytes;
        self.make_room(target, size)?;
        if bypass && !mirror {
            written = Some(self.files.spill(subpartition, index, buffer.clone())?);
        }
        let mut state = self.state.lock().unwrap();
        if let Some(bytes) = written {
            state.spilled(target, bytes);
        }
        let arrival = state.arrival;
        state.arrival += 1;
        let queue = &mut state.queues[target];
        queue.kinds.push(buffer.data_type);
        queue.data_count += usize::from(is_data(buffer.data_type));
        if !bypass {
            queue.resident.push_back(Resident { arrival, buffer });
            state.used += size;
            state.peak = state.peak.max(state.used);
        }
        Ok(())
    }

    pub(super) fn finish(&self, force_persistent: bool) -> Result<()> {
        if !force_persistent && self.metrics().spilled_buffers == 0 {
            return Ok(());
        }
        // Drain the unpersisted tail once, keeping hot buffers in memory.
        let count = self.state.lock().unwrap().queues.len();
        for target in 0..count {
            let remaining = {
                let state = self.state.lock().unwrap();
                let queue = &state.queues[target];
                queue.kinds.len() - queue.persisted
            };
            for _ in 0..remaining {
                self.persist_next(target)?;
            }
        }
        self.files.finish()
    }

    pub(super) fn register(&self, target: usize) -> Result<u64> {
        let mut state = self.state.lock().unwrap();
        state.check()?;
        let id = state.next_reader;
        state.next_reader += 1;
        let queue = state
            .queues
            .get_mut(target)
            .ok_or_else(|| network_error("invalid subpartition"))?;
        queue.readers.insert(id, Cursor::default());
        Ok(id)
    }

    pub(super) fn unregister(&self, target: usize, id: u64) {
        let mut state = self.state.lock().unwrap();
        if let Some(queue) = state.queues.get_mut(target) {
            let cursor = queue.readers.remove(&id);
            drop(state);
            drop(cursor);
        }
    }

    pub(super) fn peek(
        &self,
        target: usize,
        id: u64,
        waker: Option<&Waker>,
    ) -> Result<Option<DataType>> {
        let mut state = self.state.lock().unwrap();
        state.check()?;
        let queue = &mut state.queues[target];
        let cursor = queue.readers.get_mut(&id).unwrap();
        let kind = queue.kinds.get(cursor.position).copied();
        if kind.is_none() && queue.kinds.last() != Some(&DataType::EndOfPartition) {
            if let Some(waker) = waker {
                cursor.waiter = Some(waker.clone());
            }
        }
        Ok(kind)
    }

    pub(super) fn next(
        &self,
        target: usize,
        id: u64,
        disk: &mut Option<DiskReader>,
    ) -> Result<Option<BufferAndBacklog>> {
        let mut state = self.state.lock().unwrap();
        state.check()?;
        let queue = &state.queues[target];
        let index = queue.readers[&id].position;
        let Some(&kind) = queue.kinds.get(index) else {
            return Ok(None);
        };
        let buffer = if let Some(slot) = index.checked_sub(queue.first_resident()) {
            let buffer = queue.resident[slot].buffer.clone();
            state.metrics.memory_hits += 1;
            buffer
        } else {
            drop(state);
            if disk.is_none() {
                *disk = Some(self.files.reader(target as u32)?);
            }
            let buffer = disk.as_mut().unwrap().read_buffer(index, kind)?;
            state = self.state.lock().unwrap();
            state.check()?;
            state.metrics.disk_reads += 1;
            buffer
        };
        let queue = &mut state.queues[target];
        let cursor = queue.readers.get_mut(&id).unwrap();
        cursor.position += 1;
        cursor.data_read += usize::from(is_data(kind));
        queue.furthest_consumed = queue.furthest_consumed.max(cursor.position);
        Ok(Some(BufferAndBacklog {
            buffer,
            backlog: queue.data_count - cursor.data_read,
            next_data_type: queue.kinds.get(cursor.position).copied(),
            sequence_number: index as i32,
        }))
    }

    pub(super) fn notify(&self, target: Option<usize>) {
        let wakers = {
            let mut state = self.state.lock().unwrap();
            state
                .queues
                .iter_mut()
                .enumerate()
                .filter(|(i, _)| target.is_none_or(|index| *i == index))
                .flat_map(|(_, queue)| queue.wake())
                .collect()
        };
        wake_all(wakers);
    }

    pub(super) fn fail(&self, cause: &RhError) {
        self.state.lock().unwrap().failure = Some((cause.code, cause.message.clone()));
    }

    pub(super) fn is_released(&self) -> bool {
        self.state.lock().unwrap().released
    }

    pub(super) fn release(&self, cause: Option<&RhError>) -> Result<()> {
        let mut queues = {
            let mut state = self.state.lock().unwrap();
            if let Some(err) = cause {
                state.failure = Some((err.code, err.message.clone()));
            }
            state.released = true;
            state.used = 0;
            std::mem::take(&mut state.queues)
        };
        wake_all(queues.iter_mut().flat_map(Queue::wake).collect());
        self.files.release()
    }
}

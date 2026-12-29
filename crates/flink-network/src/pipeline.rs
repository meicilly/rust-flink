//! One producer and one consumer per pipelined subpartition.
use crate::buffer::is_data;
use crate::checkpoint::{prepare_replay, snapshot_data};
use crate::codec::{owned_buffer, write_buffer};
use crate::{
    BarrierOptions, BufferAndBacklog, BufferPool, EventSerializer, NetworkAction,
    NetworkBufferPool, NetworkEvent, NetworkFaultInjector, ResultPartitionWriter,
    ResultSubpartitionView,
};
use async_trait::async_trait;
use bytes::Bytes;
use flink_core::{Buffer, DataType, ResultPartitionID};
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, RwLock};
use std::task::Waker;
use std::time::{Duration, Instant};

pub(crate) type Injector = Arc<RwLock<Option<Arc<dyn NetworkFaultInjector>>>>;

pub(crate) fn network_error(msg: &str) -> RhError {
    RhError::new(ErrorCode::Network, msg)
}

/// Fault delays never sleep on the producer or gate thread. Only an actual
/// asynchronous wait needs a timer. Re-polls replace the registered waker.
pub(crate) struct Delay {
    deadline: Instant,
    waiter: Option<Arc<Mutex<Option<Waker>>>>,
}

impl Delay {
    pub(crate) fn new(delay: Duration) -> Result<Self> {
        Ok(Self {
            deadline: Instant::now()
                .checked_add(delay)
                .ok_or_else(|| network_error("delay overflow"))?,
            waiter: None,
        })
    }

    pub(crate) fn ready(&mut self, waker: Option<&Waker>) -> Result<bool> {
        if Instant::now() >= self.deadline {
            return Ok(true);
        }
        if let Some(waker) = waker {
            if let Some(waiter) = &self.waiter {
                *waiter.lock().unwrap() = Some(waker.clone());
            } else {
                let waiter = Arc::new(Mutex::new(Some(waker.clone())));
                let timer = Arc::downgrade(&waiter);
                let deadline = self.deadline;
                std::thread::Builder::new()
                    .name("network-delay".into())
                    .spawn(move || {
                        std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
                        if let Some(timer) = timer.upgrade() {
                            let waker = timer.lock().unwrap().take();
                            if let Some(waker) = waker {
                                waker.wake();
                            }
                        }
                    })?;
                self.waiter = Some(waiter);
            }
        }
        Ok(Instant::now() >= self.deadline)
    }
}

struct Packet {
    buffer: Buffer,
    sent: i32,
    delay: Option<Delay>,
}

#[derive(Default)]
struct Queue {
    priority: VecDeque<Packet>,
    regular: VecDeque<Packet>,
    data_backlog: usize,
    next_send: i32,
    next_read: i32,
    blocked: bool,
    released: bool,
    failure: Option<(ErrorCode, String)>,
    has_view: bool,
    acknowledged: bool,
    reader: Option<Waker>,
}

impl Queue {
    fn check(&self) -> Result<()> {
        if let Some((code, message)) = &self.failure {
            return Err(RhError::new(*code, message));
        }
        if self.released {
            return Err(network_error("subpartition released"));
        }
        Ok(())
    }

    fn peek(&mut self, waker: Option<&Waker>) -> Result<Option<DataType>> {
        self.check()?;
        if let Some(waker) = waker {
            self.reader = Some(waker.clone());
        }
        let front = if self.priority.is_empty() && !self.blocked {
            self.regular.front_mut()
        } else {
            self.priority.front_mut()
        };
        let Some(front) = front else {
            return Ok(None);
        };
        if let Some(delay) = &mut front.delay {
            if !delay.ready(waker)? {
                return Ok(None);
            }
        }
        Ok(Some(front.buffer.data_type))
    }

    // The displaced buffer can run a recycler which re-enters this queue.
    // Give it to the caller to drop after releasing the queue lock.
    fn promote(&mut self, pos: usize) -> Result<Buffer> {
        let packet = &mut self.regular[pos];
        let event = EventSerializer::from_buffer(&packet.buffer)?;
        let NetworkEvent::Barrier(barrier) = event else {
            return Err(network_error("only checkpoint barriers can be promoted"));
        };
        let priority =
            EventSerializer::to_buffer(&NetworkEvent::Barrier(barrier.as_unaligned()), true);
        let previous = std::mem::replace(&mut packet.buffer, priority);
        self.priority.push_back(self.regular.remove(pos).unwrap());
        Ok(previous)
    }

    fn barrier_position(&self, checkpoint: u64) -> Option<usize> {
        self.regular.iter().position(|p| {
            p.buffer.data_type == DataType::AlignedCheckpointBarrier &&
            matches!(EventSerializer::from_buffer(&p.buffer), Ok(NetworkEvent::Barrier(b)) if b.id == checkpoint)
        })
    }
}

#[derive(Clone)]
pub struct PipelinedSubpartition {
    partition: ResultPartitionID,
    index: u32,
    queue: Arc<Mutex<Queue>>,
    pub(crate) injector: Injector,
    // Owned by this output only. A stalled remote consumer must leave
    // enough capacity for its siblings to send data and flush barriers.
    output_pool: Option<Arc<dyn BufferPool>>,
}

impl PipelinedSubpartition {
    pub fn new(partition: ResultPartitionID, index: u32) -> Self {
        Self {
            partition,
            index,
            queue: Arc::default(),
            injector: Injector::default(),
            output_pool: None,
        }
    }

    pub fn partition_id(&self) -> ResultPartitionID {
        self.partition
    }
    pub fn index(&self) -> u32 {
        self.index
    }

    pub fn create_view(&self) -> Result<PipelinedSubpartitionView> {
        let mut queue = self.queue.lock().unwrap();
        queue.check()?;
        if queue.has_view {
            return Err(network_error("pipelined subpartition already consumed"));
        }
        queue.has_view = true;
        Ok(PipelinedSubpartitionView {
            subpartition: self.clone(),
        })
    }

    pub fn is_acknowledged(&self) -> bool {
        self.queue.lock().unwrap().acknowledged
    }

    pub(crate) fn is_released(&self) -> bool {
        self.queue.lock().unwrap().released
    }

    /// Copy queued data in consumption order, without retaining pool leases.
    pub fn snapshot_inflight_buffers(&self) -> Result<Vec<Buffer>> {
        let queue = self.queue.lock().unwrap();
        queue.check()?;
        Ok(snapshot_data(queue.regular.iter().map(|p| &p.buffer)))
    }

    /// Prepend checkpoint data to the regular queue. Priority events still
    /// overtake it, and the view assigns sequence numbers at consumption time.
    pub fn restore_inflight_buffers(&self, buffers: &[Buffer]) -> Result<()> {
        self.prepend_data(prepare_replay(buffers)?)
    }

    pub(crate) fn prepend_data(&self, buffers: Vec<Buffer>) -> Result<()> {
        let mut queue = self.queue.lock().unwrap();
        queue.check()?;
        if buffers.is_empty() {
            return Ok(());
        }
        let first = queue.next_send;
        queue.next_send = first.wrapping_add(buffers.len() as i32);
        queue.data_backlog += buffers.len();
        for (offset, buffer) in buffers.into_iter().enumerate().rev() {
            queue.regular.push_front(Packet {
                buffer,
                sent: first.wrapping_add(offset as i32),
                delay: None,
            });
        }
        let reader = queue.reader.take();
        drop(queue);
        if let Some(reader) = reader {
            reader.wake();
        }
        Ok(())
    }

    pub fn enqueue(&self, mut buffer: Buffer) -> Result<()> {
        EventSerializer::prioritize_unaligned(&mut buffer);
        let sent = {
            let mut queue = self.queue.lock().unwrap();
            queue.check()?;
            let sent = queue.next_send;
            queue.next_send = sent.wrapping_add(1);
            sent
        };
        let injector = self.injector.read().unwrap().clone();
        let action = match injector {
            Some(injector) => injector.before_send(self.partition, self.index, sent)?,
            None => NetworkAction::Pass,
        };
        if action == NetworkAction::Drop {
            return Ok(());
        }
        let mut queue = self.queue.lock().unwrap();
        queue.check()?;
        let copies = if action == NetworkAction::Duplicate {
            2
        } else {
            1
        };
        for _ in 0..copies {
            let delay = match action {
                NetworkAction::Delay(duration) => Some(Delay::new(duration)?),
                _ => None,
            };
            let packet = Packet {
                buffer: buffer.clone(),
                sent,
                delay,
            };
            if buffer.data_type == DataType::PrioritizedEventBuffer {
                queue.priority.push_back(packet);
            } else {
                if is_data(buffer.data_type) {
                    queue.data_backlog += 1;
                }
                queue.regular.push_back(packet);
            }
        }
        let reader = queue.reader.take();
        drop(queue);
        if let Some(reader) = reader {
            reader.wake();
        }
        Ok(())
    }

    fn wake(&self) {
        let reader = self.queue.lock().unwrap().reader.take();
        if let Some(reader) = reader {
            reader.wake();
        }
    }

    pub(crate) fn release(&self, cause: Option<&RhError>) {
        let mut queue = self.queue.lock().unwrap();
        if queue.released {
            return;
        }
        queue.released = true;
        queue.failure = cause.map(|e| (e.code, e.message.clone()));
        let regular = std::mem::take(&mut queue.regular);
        let priority = std::mem::take(&mut queue.priority);
        let reader = queue.reader.take();
        drop(queue);
        if let Some(pool) = &self.output_pool {
            pool.lazy_destroy();
        }
        drop((regular, priority));
        if let Some(reader) = reader {
            reader.wake();
        }
    }
}

pub struct PipelinedSubpartitionView {
    subpartition: PipelinedSubpartition,
}

impl PipelinedSubpartitionView {
    // Check credit and remove the head under one lock. A priority event can
    // arrive (or a barrier be aborted) while a reader is out of credit.
    pub(crate) fn next_with_credit(
        &mut self,
        has_credit: bool,
        waker: Option<&Waker>,
    ) -> Result<Option<BufferAndBacklog>> {
        let mut queue = self.subpartition.queue.lock().unwrap();
        let Some(kind) = queue.peek(waker)? else {
            return Ok(None);
        };
        if !has_credit && is_data(kind) {
            return Ok(None);
        }
        let packet = if kind == DataType::PrioritizedEventBuffer {
            queue.priority.pop_front()
        } else {
            queue.regular.pop_front()
        }
        .unwrap();
        if is_data(kind) {
            queue.data_backlog -= 1;
        }
        if kind == DataType::AlignedCheckpointBarrier {
            queue.blocked = true;
        }
        let sequence_number = queue.next_read;
        queue.next_read = sequence_number.wrapping_add(1);
        Ok(Some(BufferAndBacklog {
            buffer: packet.buffer,
            backlog: if queue.blocked { 0 } else { queue.data_backlog },
            next_data_type: queue.peek(None)?,
            sequence_number,
        }))
    }
}

impl ResultSubpartitionView for PipelinedSubpartitionView {
    fn peek_data_type(&mut self, waker: Option<&Waker>) -> Result<Option<DataType>> {
        self.subpartition.queue.lock().unwrap().peek(waker)
    }

    fn next_buffer(&mut self) -> Result<Option<BufferAndBacklog>> {
        self.next_with_credit(true, None)
    }

    fn promote_event(&mut self, sequence_number: i32) -> Result<()> {
        let mut queue = self.subpartition.queue.lock().unwrap();
        queue.check()?;
        let pos = queue
            .regular
            .iter()
            .position(|p| {
                p.sent == sequence_number
                    && p.buffer.data_type == DataType::AlignedCheckpointBarrier
            })
            .or_else(|| {
                let offset = sequence_number.wrapping_sub(queue.next_read) as usize;
                offset
                    .checked_sub(queue.priority.len())
                    .filter(|&pos| pos < queue.regular.len())
            });
        if let Some(pos) = pos {
            let previous = queue.promote(pos)?;
            drop(queue);
            drop(previous);
            self.subpartition.wake();
        }
        Ok(())
    }

    fn notify_data_available(&self) {
        self.subpartition.wake();
    }
    fn notify_priority_event(&self, _: i32) {
        self.subpartition.wake();
    }
    fn resume_consumption(&mut self) -> Result<()> {
        let mut queue = self.subpartition.queue.lock().unwrap();
        queue.check()?;
        queue.blocked = false;
        drop(queue);
        self.subpartition.wake();
        Ok(())
    }
    fn acknowledge_all_data_processed(&mut self) {
        self.subpartition.queue.lock().unwrap().acknowledged = true;
    }
    fn release_all_resources(&mut self) -> Result<()> {
        self.subpartition.release(None);
        Ok(())
    }
    fn is_released(&self) -> bool {
        self.subpartition.is_released()
    }
}

pub struct PipelinedResultPartition {
    id: ResultPartitionID,
    outputs: Vec<PipelinedSubpartition>,
    pending: Vec<Vec<u8>>,
    buffer_size: usize,
    pool: Option<Arc<dyn BufferPool>>,
    last_output: usize,
    setup: bool,
    finished: bool,
    released: bool,
}

impl PipelinedResultPartition {
    pub fn new(id: ResultPartitionID, count: u32, buffer_size: usize) -> Result<Self> {
        if count == 0 || buffer_size == 0 {
            return Err(network_error("empty partition or buffer"));
        }
        let injector = Injector::default();
        let outputs = (0..count)
            .map(|index| PipelinedSubpartition {
                injector: injector.clone(),
                ..PipelinedSubpartition::new(id, index)
            })
            .collect();
        Ok(Self {
            id,
            outputs,
            pending: vec![Vec::new(); count as usize],
            buffer_size,
            pool: None,
            last_output: 0,
            setup: false,
            finished: false,
            released: false,
        })
    }

    pub fn with_buffer_pool(mut self, pool: Arc<dyn BufferPool>) -> Self {
        self.pool = Some(pool);
        self
    }

    pub(crate) fn for_network(
        id: ResultPartitionID,
        count: u32,
        network: &dyn NetworkBufferPool,
        injector: Injector,
    ) -> Result<Self> {
        if count as usize > network.total_segments() {
            return Err(RhError::new(
                ErrorCode::Backpressure,
                "insufficient output buffers",
            ));
        }
        let mut writer = Self::new(id, count, network.segment_size())?;
        for output in &mut writer.outputs {
            let pool = network.create_buffer_pool(1, network.total_segments())?;
            pool.reserve_segments(1)?;
            output.output_pool = Some(pool);
            output.injector = injector.clone();
        }
        Ok(writer)
    }

    pub fn set_fault_injector(&mut self, injector: Option<Arc<dyn NetworkFaultInjector>>) {
        *self.outputs[0].injector.write().unwrap() = injector;
    }

    pub fn subpartition(&self, index: u32) -> Result<PipelinedSubpartition> {
        self.outputs
            .get(index as usize)
            .cloned()
            .ok_or_else(|| network_error("invalid subpartition"))
    }

    pub(crate) fn outputs(&self) -> &[PipelinedSubpartition] {
        &self.outputs
    }

    /// One FIFO per subpartition, indexed by subpartition number. Only
    /// enqueued buffers are included. A barrier flushes any partial frames.
    pub fn snapshot_inflight_buffers(&self) -> Result<Vec<Vec<Buffer>>> {
        self.outputs
            .iter()
            .map(PipelinedSubpartition::snapshot_inflight_buffers)
            .collect()
    }

    /// Restore a partition with the same subpartition layout, before or
    /// after setup. Already queued live records follow the restored data.
    pub fn restore_inflight_buffers(&self, buffers: &[Vec<Buffer>]) -> Result<()> {
        if self.finished || self.released || buffers.len() != self.outputs.len() {
            return Err(network_error(
                "closed partition or incompatible subpartition count",
            ));
        }
        let prepared = self
            .outputs
            .iter()
            .zip(buffers)
            .map(|(output, data)| {
                output.queue.lock().unwrap().check()?;
                prepare_replay(data)
            })
            .collect::<Result<Vec<_>>>()?;
        for (output, data) in self.outputs.iter().zip(prepared) {
            output.prepend_data(data)?;
        }
        Ok(())
    }

    fn writable(&self) -> Result<()> {
        if !self.setup || self.finished || self.released {
            return Err(network_error("partition is not writable"));
        }
        Ok(())
    }

    fn buffer_pool(&self, target: usize) -> Option<&dyn BufferPool> {
        self.outputs[target]
            .output_pool
            .as_deref()
            .or(self.pool.as_deref())
    }

    fn data_buffer(&self, target: usize, bytes: &[u8], unaligned_barrier: bool) -> Result<Buffer> {
        if let Some(pool) = self.buffer_pool(target) {
            if let Some(mut buffer) = pool.request_buffer()? {
                write_buffer(&mut buffer, bytes, DataType::DataBuffer)?;
                return Ok(buffer);
            }
            // Only an unaligned barrier can seal an already buffered tail
            // without waiting for the backlogged output to return a lease.
            if !unaligned_barrier {
                return Err(RhError::new(
                    ErrorCode::Backpressure,
                    "partition buffer pool exhausted",
                ));
            }
        }
        Ok(owned_buffer(bytes.to_vec(), DataType::DataBuffer))
    }

    // Reserve every complete segment before committing a write. Retrying a
    // backpressured broadcast must not append half a frame to any channel.
    fn write(
        &mut self,
        targets: std::ops::Range<usize>,
        record: Option<&[u8]>,
        unaligned_barrier: bool,
    ) -> Result<()> {
        self.writable()?;
        let mut staged = Vec::new();
        let length = record
            .map(|r| i32::try_from(r.len()).map_err(|_| network_error("record too large")))
            .transpose()?;
        for target in targets {
            let pending = self
                .pending
                .get(target)
                .ok_or_else(|| network_error("invalid subpartition"))?;
            self.outputs[target].queue.lock().unwrap().check()?;
            let mut bytes = pending.clone();
            if let (Some(record), Some(length)) = (record, length) {
                bytes.extend_from_slice(&length.to_be_bytes());
                bytes.extend_from_slice(record);
            }
            let end = if record.is_some() {
                bytes.len() / self.buffer_size * self.buffer_size
            } else {
                bytes.len()
            };
            // available() waits on the output that needed a segment, even
            // if this write returned Backpressure and must be retried.
            if end != 0 {
                self.last_output = target;
            }
            let buffers = bytes[..end]
                .chunks(self.buffer_size)
                .map(|chunk| self.data_buffer(target, chunk, unaligned_barrier))
                .collect::<Result<Vec<_>>>()?;
            staged.push((target, buffers, bytes[end..].to_vec()));
        }
        for (target, buffers, tail) in staged {
            self.pending[target] = tail;
            for buffer in buffers {
                self.outputs[target].enqueue(buffer)?;
            }
        }
        Ok(())
    }
}

#[async_trait]
impl ResultPartitionWriter for PipelinedResultPartition {
    fn setup(&mut self) -> Result<()> {
        if self.released || self.finished {
            return Err(network_error("partition closed"));
        }
        self.setup = true;
        Ok(())
    }
    fn partition_id(&self) -> ResultPartitionID {
        self.id
    }
    fn number_of_subpartitions(&self) -> u32 {
        self.outputs.len() as u32
    }
    async fn available(&mut self) -> Result<()> {
        self.writable()?;
        if let Some(pool) = self.buffer_pool(self.last_output) {
            pool.available().await?;
        }
        Ok(())
    }
    fn emit_record(&mut self, record: Bytes, target: u32) -> Result<()> {
        let index = target as usize;
        self.write(index..index + 1, Some(&record), false)
    }
    fn broadcast_record(&mut self, record: Bytes) -> Result<()> {
        self.write(0..self.outputs.len(), Some(&record), false)
    }
    fn broadcast_event(&mut self, event: NetworkEvent, priority: bool) -> Result<()> {
        let unaligned =
            matches!(&event, NetworkEvent::Barrier(b) if b.options == BarrierOptions::Unaligned);
        self.write(0..self.outputs.len(), None, unaligned)?;
        let buffer = EventSerializer::to_buffer(&event, priority || unaligned);
        for output in &self.outputs {
            output.enqueue(buffer.clone())?;
        }
        Ok(())
    }
    fn aligned_barrier_timeout(&mut self, checkpoint_id: u64) -> Result<()> {
        for output in &self.outputs {
            let mut queue = output.queue.lock().unwrap();
            queue.check()?;
            if let Some(pos) = queue.barrier_position(checkpoint_id) {
                let previous = queue.promote(pos)?;
                drop(queue);
                drop(previous);
                output.wake();
            }
        }
        Ok(())
    }
    fn abort_checkpoint(&mut self, checkpoint_id: u64, _: &RhError) {
        for output in &self.outputs {
            let mut queue = output.queue.lock().unwrap();
            let mut removed = Vec::new();
            let mut keep = |p: &Packet| {
                if is_data(p.buffer.data_type) {
                    return true;
                }
                let abort = matches!(EventSerializer::from_buffer(&p.buffer),
                    Ok(NetworkEvent::Barrier(b) | NetworkEvent::BarrierAnnouncement { barrier: b, .. }) if b.id == checkpoint_id);
                if abort {
                    // Keep the lease alive until retain has unlocked the queue.
                    removed.push(p.buffer.clone());
                }
                !abort
            };
            queue.regular.retain(&mut keep);
            queue.priority.retain(keep);
            drop(queue);
            if !removed.is_empty() {
                drop(removed);
                output.wake();
            }
        }
    }
    fn create_subpartition_view(&mut self, index: u32) -> Result<Box<dyn ResultSubpartitionView>> {
        Ok(Box::new(self.subpartition(index)?.create_view()?))
    }
    fn flush_all(&mut self) -> Result<()> {
        self.write(0..self.outputs.len(), None, false)
    }
    fn finish(&mut self) -> Result<()> {
        if !self.finished {
            self.broadcast_event(NetworkEvent::EndOfPartition, false)?;
            self.finished = true;
        }
        Ok(())
    }
    fn is_finished(&self) -> bool {
        self.finished
    }
    fn release(&mut self, cause: Option<RhError>) {
        self.released = true;
        self.pending.clear();
        self.pool = None;
        for output in &self.outputs {
            output.release(cause.as_ref());
        }
    }
}

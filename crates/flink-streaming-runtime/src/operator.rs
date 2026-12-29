use crate::{MailboxProcessor, TestProcessingTimeService, TimerService};
use flink_core::{
    LatencyMarker, OperatorID, StateFuture, StreamRecord, Watermark, WatermarkStatus,
};
use flink_network::CheckpointBarrier;
use flink_state::{
    CheckpointListener, CheckpointStreamFactory, OperatorSubtaskState, TaskStateSnapshot,
};
use rh_common_error::{Result, RhError};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamElement<T> {
    Record(StreamRecord<T>),
    Watermark(Watermark),
    LatencyMarker(LatencyMarker),
    WatermarkStatus(WatermarkStatus),
}

pub trait Output<T> {
    fn emit(&mut self, element: StreamElement<T>) -> Result<()>;
}

impl<T> Output<T> for Vec<StreamElement<T>> {
    fn emit(&mut self, element: StreamElement<T>) -> Result<()> {
        self.push(element);
        Ok(())
    }
}

pub trait StreamTask: CheckpointListener {
    fn restore(&mut self, snapshot: Option<TaskStateSnapshot>) -> Result<()>;
    fn invoke(&mut self) -> Result<()>;
    fn mailbox_processor(&self) -> &MailboxProcessor;
    fn trigger_checkpoint_async(&mut self, barrier: CheckpointBarrier) -> StateFuture<bool>;
    fn trigger_checkpoint_on_barrier(&mut self, barrier: CheckpointBarrier) -> Result<()>;
    fn abort_checkpoint_on_barrier(&mut self, id: u64, cause: &RhError) -> Result<()>;
    fn cancel(&mut self) -> Result<()>;
    fn is_running(&self) -> bool;
}

pub trait StreamOperator: CheckpointListener {
    type Output;
    fn operator_id(&self) -> OperatorID;
    fn initialize_state(&mut self, state: Option<OperatorSubtaskState>) -> Result<()>;
    fn open(&mut self) -> Result<()>;
    fn prepare_snapshot_pre_barrier(&mut self, checkpoint_id: u64) -> Result<()>;
    fn snapshot_state(
        &mut self,
        barrier: CheckpointBarrier,
        storage: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<OperatorSubtaskState>;
    /// Called on the task thread after advancing the processing-time service.
    fn advance_processing_time(
        &mut self,
        _time: i64,
        _output: &mut dyn Output<Self::Output>,
    ) -> Result<()> {
        Ok(())
    }
    fn finish(&mut self, output: &mut dyn Output<Self::Output>) -> Result<()>;
    fn close(&mut self) -> Result<()>;
}

pub trait OneInputStreamOperator<I>: StreamOperator {
    fn process_element(
        &mut self,
        record: StreamRecord<I>,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()>;
    fn process_watermark(
        &mut self,
        mark: Watermark,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()> {
        output.emit(StreamElement::Watermark(mark))
    }
    fn process_latency_marker(
        &mut self,
        marker: LatencyMarker,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()> {
        output.emit(StreamElement::LatencyMarker(marker))
    }
    fn process_watermark_status(
        &mut self,
        status: WatermarkStatus,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()> {
        output.emit(StreamElement::WatermarkStatus(status))
    }
}

pub trait TwoInputStreamOperator<L, R>: StreamOperator {
    fn process_element1(
        &mut self,
        record: StreamRecord<L>,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()>;
    fn process_element2(
        &mut self,
        record: StreamRecord<R>,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()>;
    fn process_watermark1(
        &mut self,
        mark: Watermark,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()>;
    fn process_watermark2(
        &mut self,
        mark: Watermark,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()>;
    fn process_watermark_status1(
        &mut self,
        status: WatermarkStatus,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()>;
    fn process_watermark_status2(
        &mut self,
        status: WatermarkStatus,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()>;
    fn process_latency_marker1(
        &mut self,
        marker: LatencyMarker,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()>;
    fn process_latency_marker2(
        &mut self,
        marker: LatencyMarker,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()>;
}

pub trait KeyedProcessOperator<K, I>: OneInputStreamOperator<I> {
    fn set_current_key(&mut self, key: K) -> Result<()>;
    fn timer_service(&mut self) -> &mut dyn TimerService;
    fn on_event_time(
        &mut self,
        key: K,
        time: i64,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()>;
    fn on_processing_time(
        &mut self,
        key: K,
        time: i64,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()>;
}

pub struct StreamOperatorTestHarness<O: StreamOperator> {
    pub operator: O,
    pub clock: TestProcessingTimeService,
    pub output: Vec<StreamElement<O::Output>>,
    pub mailbox: MailboxProcessor,
}

impl<O: StreamOperator> StreamOperatorTestHarness<O> {
    pub fn new(operator: O) -> Self {
        Self {
            operator,
            clock: TestProcessingTimeService::default(),
            output: Vec::new(),
            mailbox: MailboxProcessor::new(),
        }
    }
    pub fn open(&mut self, restored: Option<OperatorSubtaskState>) -> Result<()> {
        self.operator.initialize_state(restored)?;
        self.operator.open()
    }
    pub fn process_element<I>(&mut self, record: StreamRecord<I>) -> Result<()>
    where
        O: OneInputStreamOperator<I>,
    {
        self.operator.process_element(record, &mut self.output)?;
        self.mailbox.drain()
    }
    pub fn set_processing_time(&mut self, time: i64) -> Result<()> {
        self.clock.set_current_time(time)?;
        self.operator
            .advance_processing_time(time, &mut self.output)?;
        self.mailbox.drain()
    }
    pub fn process_watermark<I>(&mut self, mark: Watermark) -> Result<()>
    where
        O: OneInputStreamOperator<I>,
    {
        self.operator.process_watermark(mark, &mut self.output)?;
        self.mailbox.drain()
    }
    pub fn process_watermark_status<I>(&mut self, status: WatermarkStatus) -> Result<()>
    where
        O: OneInputStreamOperator<I>,
    {
        self.operator
            .process_watermark_status(status, &mut self.output)?;
        self.mailbox.drain()
    }
    pub fn snapshot(
        &mut self,
        barrier: CheckpointBarrier,
    ) -> Result<StateFuture<OperatorSubtaskState>> {
        self.operator.prepare_snapshot_pre_barrier(barrier.id)?;
        Ok(self
            .operator
            .snapshot_state(barrier, Arc::new(crate::MemoryCheckpointStreamFactory)))
    }
    pub fn close(&mut self) -> Result<()> {
        let finish = self.operator.finish(&mut self.output);
        self.clock.shutdown_service();
        self.mailbox.close();
        let drain = self.mailbox.drain();
        finish.and(drain).and(self.operator.close())
    }
}

//! `ManualClock`-driven periodic watermark generation, idleness transitions,
//! event-time window operators, `allowed_lateness`, and late side-output routing.

use flink_core::{JavaHashCode, OperatorID, StateFuture, StreamRecord, Watermark, WatermarkStatus};
use flink_network::CheckpointBarrier;
use flink_state::{
    CheckpointListener, CheckpointStreamFactory, DistributionMode, OperatorStateHandle,
    OperatorSubtaskState, StateMetaInfo, StreamStateHandle,
};
use flink_streaming_runtime::{
    OneInputStreamOperator, Output, StreamElement, StreamOperator, WatermarkEvent, WindowOperator,
};
use flink_test_utils::{ManualClock, TestClock};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{hash::Hash, sync::Arc};

const SIDE_OUTPUT_STATE: &str = "late-side-output-v1";

/// Periodic bounded-out-of-orderness watermark generator and idleness detector
/// driven deterministically by [`ManualClock`].
#[derive(Debug, Clone)]
pub struct ClockWatermarkGenerator {
    clock: ManualClock,
    out_of_orderness_ms: u64,
    periodic_interval_ms: u64,
    idle_timeout_ms: u64,
    max_event_ts: Option<i64>,
    last_record_clock_ms: u64,
    last_emit_clock_ms: u64,
    last_watermark: i64,
    is_idle: bool,
}

impl ClockWatermarkGenerator {
    pub fn new(
        clock: ManualClock,
        out_of_orderness_ms: u64,
        periodic_interval_ms: u64,
        idle_timeout_ms: u64,
    ) -> Result<Self> {
        if periodic_interval_ms == 0 || idle_timeout_ms == 0 {
            return Err(RhError::new(
                ErrorCode::Config,
                "watermark periodic_interval_ms and idle_timeout_ms must be positive",
            ));
        }
        let now = clock.now_millis();
        Ok(Self {
            clock,
            out_of_orderness_ms,
            periodic_interval_ms,
            idle_timeout_ms,
            max_event_ts: None,
            last_record_clock_ms: now,
            last_emit_clock_ms: now,
            last_watermark: Watermark::UNINITIALIZED.0,
            is_idle: false,
        })
    }

    pub fn clock(&self) -> &ManualClock {
        &self.clock
    }

    pub fn is_idle(&self) -> bool {
        self.is_idle
    }

    pub fn last_watermark(&self) -> Watermark {
        Watermark(self.last_watermark)
    }

    /// Observe an incoming event timestamp at the current [`ManualClock`] reading.
    /// Reactivates an idle stream immediately before the record is processed downstream.
    pub fn on_event(&mut self, event_timestamp: i64) -> Vec<WatermarkEvent> {
        let now = self.clock.now_millis();
        self.last_record_clock_ms = now;
        self.max_event_ts = Some(
            self.max_event_ts
                .map_or(event_timestamp, |prev| prev.max(event_timestamp)),
        );
        if self.is_idle {
            self.is_idle = false;
            vec![WatermarkEvent::Status(WatermarkStatus::Active)]
        } else {
            Vec::new()
        }
    }

    /// Evaluate periodic watermark emission and idleness timeout against [`ManualClock`].
    pub fn on_periodic_check(&mut self) -> Vec<WatermarkEvent> {
        let now = self.clock.now_millis();
        let mut emitted = Vec::new();

        if !self.is_idle && now.saturating_sub(self.last_emit_clock_ms) >= self.periodic_interval_ms
        {
            self.last_emit_clock_ms = now;
            if let Some(max_ts) = self.max_event_ts {
                let candidate = max_ts
                    .saturating_sub_unsigned(self.out_of_orderness_ms)
                    .saturating_sub(1);
                if candidate > self.last_watermark {
                    self.last_watermark = candidate;
                    emitted.push(WatermarkEvent::Watermark(Watermark(candidate)));
                }
            }
        }

        if !self.is_idle && now.saturating_sub(self.last_record_clock_ms) >= self.idle_timeout_ms {
            self.is_idle = true;
            emitted.push(WatermarkEvent::Status(WatermarkStatus::Idle));
        }

        emitted
    }
}

/// Envelope emitted to a late-data side output when a record arrives after
/// `window.max_timestamp() + allowed_lateness <= current_watermark`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LateRecordEnvelope<I> {
    pub side_output_tag: String,
    pub value: I,
    pub event_timestamp: i64,
    pub current_watermark: i64,
}

/// Multiplexed emission from [`SideOutputWindowOperator`] distinguishing normal
/// window results (including allowed-lateness re-firings) from dropped late records
/// routed to a named side output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WindowEmission<O, I> {
    Main(O),
    LateSideOutput(LateRecordEnvelope<I>),
}

/// Stateful event-time window operator wrapper adding Flink-style late side-output
/// routing on top of [`WindowOperator`] while preserving full checkpoint & restore fidelity.
pub struct SideOutputWindowOperator<K, I, O> {
    inner: WindowOperator<K, I, Vec<I>, O>,
    side_output_tag: String,
    current_watermark: i64,
    side_output_count: u64,
}

impl<K, I, O> SideOutputWindowOperator<K, I, O> {
    pub fn new(
        inner: WindowOperator<K, I, Vec<I>, O>,
        side_output_tag: impl Into<String>,
    ) -> Result<Self> {
        let tag = side_output_tag.into();
        if tag.trim().is_empty() {
            return Err(RhError::new(
                ErrorCode::Config,
                "side_output_tag must not be empty",
            ));
        }
        Ok(Self {
            inner,
            side_output_tag: tag,
            current_watermark: i64::MIN,
            side_output_count: 0,
        })
    }

    pub fn num_windows(&self) -> usize {
        self.inner.num_windows()
    }

    pub fn num_late_records_dropped(&self) -> u64 {
        self.side_output_count
    }

    pub fn num_side_output_records(&self) -> u64 {
        self.side_output_count
    }

    pub fn current_watermark(&self) -> i64 {
        self.current_watermark
    }

    pub fn num_event_time_timers(&self) -> usize
    where
        K: Clone + Hash + Eq,
    {
        self.inner.num_event_time_timers()
    }
}

impl<K, I, O> CheckpointListener for SideOutputWindowOperator<K, I, O> {
    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) -> Result<()> {
        self.inner.notify_checkpoint_complete(checkpoint_id)
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) -> Result<()> {
        self.inner.notify_checkpoint_aborted(checkpoint_id)
    }
}

impl<K, I, O> StreamOperator for SideOutputWindowOperator<K, I, O>
where
    K: JavaHashCode + Clone + Hash + Eq + Serialize + DeserializeOwned,
    I: Clone + Serialize + DeserializeOwned,
{
    type Output = WindowEmission<O, I>;

    fn operator_id(&self) -> OperatorID {
        self.inner.operator_id()
    }

    fn initialize_state(&mut self, state: Option<OperatorSubtaskState>) -> Result<()> {
        let metadata = state.as_ref().and_then(|s| {
            s.raw_operator_state.iter().find(|handle| {
                handle
                    .state_name_to_partition_offsets
                    .contains_key(SIDE_OUTPUT_STATE)
            })
        });
        (self.current_watermark, self.side_output_count) = match metadata {
            Some(handle) => {
                let StreamStateHandle::Inline(bytes) = &handle.delegate else {
                    return Err(RhError::new(
                        ErrorCode::Checkpoint,
                        "expected inline side-output state",
                    ));
                };
                serde_json::from_slice(bytes)
                    .map_err(|e| RhError::new(ErrorCode::Serialization, e.to_string()))?
            }
            None => (i64::MIN, 0),
        };
        self.inner.initialize_state(state)?;
        // WindowOperator snapshots pending timers but resets its timer clock.
        // Reapply the committed watermark without forwarding it a second time.
        self.inner
            .process_watermark(Watermark(self.current_watermark), &mut Vec::new())
    }

    fn open(&mut self) -> Result<()> {
        self.inner.open()
    }

    fn prepare_snapshot_pre_barrier(&mut self, checkpoint_id: u64) -> Result<()> {
        self.inner.prepare_snapshot_pre_barrier(checkpoint_id)
    }

    fn snapshot_state(
        &mut self,
        barrier: CheckpointBarrier,
        storage: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<OperatorSubtaskState> {
        let meta = (self.current_watermark, self.side_output_count);
        let inner_fut = self.inner.snapshot_state(barrier, storage);
        Box::pin(async move {
            let mut subtask = inner_fut.await?;
            let encoded = serde_json::to_vec(&meta)
                .map_err(|e| RhError::new(ErrorCode::Serialization, e.to_string()))?;
            subtask.raw_operator_state.push(OperatorStateHandle {
                state_name_to_partition_offsets: [(
                    SIDE_OUTPUT_STATE.into(),
                    StateMetaInfo {
                        offsets: vec![0],
                        distribution_mode: DistributionMode::SplitDistribute,
                    },
                )]
                .into(),
                delegate: StreamStateHandle::Inline(encoded.into()),
            });
            Ok(subtask)
        })
    }

    fn finish(&mut self, output: &mut dyn Output<Self::Output>) -> Result<()> {
        let mut collector = Vec::new();
        self.inner.finish(&mut collector)?;
        forward_main(collector, output)
    }

    fn close(&mut self) -> Result<()> {
        self.inner.close()
    }
}

impl<K, I, O> OneInputStreamOperator<I> for SideOutputWindowOperator<K, I, O>
where
    K: JavaHashCode + Clone + Hash + Eq + Serialize + DeserializeOwned,
    I: Clone + Serialize + DeserializeOwned,
{
    fn process_element(
        &mut self,
        record: StreamRecord<I>,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()> {
        let timestamp = record.timestamp.ok_or_else(|| {
            RhError::new(ErrorCode::State, "event-time window requires timestamp")
        })?;
        let cloned_value = record.value.clone();
        let before_dropped = self.inner.num_late_records_dropped();
        let mut main_buffer = Vec::new();
        self.inner.process_element(record, &mut main_buffer)?;
        forward_main(main_buffer, output)?;

        if self.inner.num_late_records_dropped() > before_dropped {
            self.side_output_count += 1;
            output.emit(StreamElement::Record(StreamRecord::with_timestamp(
                WindowEmission::LateSideOutput(LateRecordEnvelope {
                    side_output_tag: self.side_output_tag.clone(),
                    value: cloned_value,
                    event_timestamp: timestamp,
                    current_watermark: self.current_watermark,
                }),
                timestamp,
            )))?;
        }
        Ok(())
    }

    fn process_watermark(
        &mut self,
        mark: Watermark,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()> {
        let mut main_buffer = Vec::new();
        self.inner.process_watermark(mark, &mut main_buffer)?;
        self.current_watermark = self.current_watermark.max(mark.0);
        forward_main(main_buffer, output)
    }
}

fn forward_main<O, I>(
    elements: Vec<StreamElement<O>>,
    output: &mut dyn Output<WindowEmission<O, I>>,
) -> Result<()> {
    for element in elements {
        let mapped = match element {
            StreamElement::Record(rec) => StreamElement::Record(StreamRecord {
                value: WindowEmission::Main(rec.value),
                timestamp: rec.timestamp,
            }),
            StreamElement::Watermark(w) => StreamElement::Watermark(w),
            StreamElement::LatencyMarker(m) => StreamElement::LatencyMarker(m),
            StreamElement::WatermarkStatus(s) => StreamElement::WatermarkStatus(s),
        };
        output.emit(mapped)?;
    }
    Ok(())
}

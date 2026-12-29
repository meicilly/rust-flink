//! Event-time windows. State and timers share the same (key, window) namespace.
use crate::{
    snapshot::{self, KeyedLayout},
    InternalTimerService, OneInputStreamOperator, Output, StreamElement, StreamOperator,
    TimerService,
};
use flink_core::{
    AggregateFunction, JavaHashCode, KeyGroupRange, OperatorID, ReduceFunction, StateFuture,
    StreamRecord, Watermark,
};
use flink_network::CheckpointBarrier;
use flink_state::{CheckpointListener, CheckpointStreamFactory, OperatorSubtaskState};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{collections::HashMap, hash::Hash, sync::Arc};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TimeWindow {
    pub start: i64,
    /// Exclusive end.
    pub end: i64,
}
impl TimeWindow {
    pub fn max_timestamp(self) -> i64 {
        self.end - 1
    }
}

#[derive(Debug, Clone, Copy)]
pub struct EventTimeWindows {
    size: i64,
    slide: i64,
    offset: i64,
}

impl EventTimeWindows {
    pub fn tumbling(size: i64) -> Result<Self> {
        Self::sliding(size, size)
    }
    pub fn sliding(size: i64, slide: i64) -> Result<Self> {
        if size <= 0 || slide <= 0 {
            return Err(RhError::new(
                ErrorCode::Config,
                "window size and slide must be positive",
            ));
        }
        Ok(Self {
            size,
            slide,
            offset: 0,
        })
    }
    pub fn with_offset(mut self, offset: i64) -> Result<Self> {
        if offset.unsigned_abs() >= self.slide as u64 {
            return Err(RhError::new(
                ErrorCode::Config,
                "absolute offset must be smaller than slide",
            ));
        }
        self.offset = offset;
        Ok(self)
    }
    pub fn assign_windows(self, timestamp: i64) -> Result<Vec<TimeWindow>> {
        if timestamp == i64::MIN {
            return Err(missing_timestamp());
        }
        let (time, offset, size, slide) = (
            i128::from(timestamp),
            i128::from(self.offset),
            i128::from(self.size),
            i128::from(self.slide),
        );
        let mut start = time - (time - offset).rem_euclid(slide);
        let mut windows = Vec::new();
        let overflow = |_| RhError::new(ErrorCode::Config, "window boundary overflow");
        while start > time - size {
            windows.push(TimeWindow {
                start: i64::try_from(start).map_err(overflow)?,
                end: i64::try_from(start + size).map_err(overflow)?,
            });
            start -= slide;
        }
        Ok(windows)
    }
}
fn missing_timestamp() -> RhError {
    RhError::new(ErrorCode::State, "event-time window requires a timestamp")
}

pub struct TumblingEventTimeWindows;
impl TumblingEventTimeWindows {
    pub fn of(size: i64) -> Result<EventTimeWindows> {
        EventTimeWindows::tumbling(size)
    }
}
pub struct SlidingEventTimeWindows;
impl SlidingEventTimeWindows {
    pub fn of(size: i64, slide: i64) -> Result<EventTimeWindows> {
        EventTimeWindows::sliding(size, slide)
    }
}

pub struct EventTimeTrigger;
impl EventTimeTrigger {
    pub fn on_element(window: TimeWindow, watermark: i64) -> bool {
        window.max_timestamp() <= watermark
    }
    pub fn on_event_time(window: TimeWindow, time: i64) -> bool {
        time == window.max_timestamp()
    }
}

pub trait WindowFunction<K, I, O> {
    fn apply(&mut self, key: &K, window: TimeWindow, values: &[I]) -> Result<O>;
}
impl<K, I, O, F: FnMut(&K, TimeWindow, &[I]) -> Result<O>> WindowFunction<K, I, O> for F {
    fn apply(&mut self, key: &K, window: TimeWindow, values: &[I]) -> Result<O> {
        self(key, window, values)
    }
}

type Add<I, A> = Box<dyn Fn(Option<A>, I) -> Result<A> + Send + Sync>;
type Evaluate<K, A, O> = Box<dyn FnMut(&K, TimeWindow, &A) -> Result<O> + Send>;
type WindowImage<K, A> = (i32, Vec<((K, TimeWindow), A)>, Vec<((K, TimeWindow), i64)>);
const STATE_NAME: &str = "event-time-window-v1";

pub struct WindowOperator<K, I, A, O> {
    id: OperatorID,
    layout: KeyedLayout,
    selector: Box<dyn Fn(&I) -> K + Send + Sync>,
    assigner: EventTimeWindows,
    lateness: i64,
    dropped: u64,
    state: HashMap<(K, TimeWindow), A>,
    timers: InternalTimerService<(K, TimeWindow)>,
    add: Add<I, A>,
    evaluate: Evaluate<K, A, O>,
}

impl<K, I, O> WindowOperator<K, I, Vec<I>, O> {
    pub fn new(
        id: OperatorID,
        max: i32,
        range: KeyGroupRange,
        assigner: EventTimeWindows,
        selector: impl Fn(&I) -> K + Send + Sync + 'static,
        mut function: impl WindowFunction<K, I, O> + Send + 'static,
    ) -> Result<Self> {
        Self::build(
            id,
            KeyedLayout::new(max, range)?,
            assigner,
            selector,
            Box::new(|values, value| {
                let mut values = values.unwrap_or_default();
                values.push(value);
                Ok(values)
            }),
            Box::new(move |key, w, values| function.apply(key, w, values)),
        )
    }
}
impl<K, I: Clone + 'static> WindowOperator<K, I, I, I> {
    pub fn reduce(
        id: OperatorID,
        max: i32,
        range: KeyGroupRange,
        assigner: EventTimeWindows,
        selector: impl Fn(&I) -> K + Send + Sync + 'static,
        reduce: ReduceFunction<I>,
    ) -> Result<Self> {
        Self::build(
            id,
            KeyedLayout::new(max, range)?,
            assigner,
            selector,
            Box::new(move |acc, value| match acc {
                Some(a) => reduce(a, value),
                None => Ok(value),
            }),
            Box::new(|_, _, acc| Ok(acc.clone())),
        )
    }
}
impl<K, I, A, O> WindowOperator<K, I, A, O> {
    pub fn aggregate(
        id: OperatorID,
        max: i32,
        range: KeyGroupRange,
        assigner: EventTimeWindows,
        selector: impl Fn(&I) -> K + Send + Sync + 'static,
        function: impl AggregateFunction<I, A, O> + 'static,
    ) -> Result<Self>
    where
        A: Clone,
    {
        let function = Arc::new(function);
        let add = function.clone();
        Self::build(
            id,
            KeyedLayout::new(max, range)?,
            assigner,
            selector,
            Box::new(move |acc, value| {
                add.add(value, acc.unwrap_or_else(|| add.create_accumulator()))
            }),
            Box::new(move |_, _, acc| function.get_result(acc.clone())),
        )
    }
    fn build(
        id: OperatorID,
        layout: KeyedLayout,
        assigner: EventTimeWindows,
        selector: impl Fn(&I) -> K + Send + Sync + 'static,
        add: Add<I, A>,
        evaluate: Evaluate<K, A, O>,
    ) -> Result<Self> {
        Ok(Self {
            id,
            layout,
            selector: Box::new(selector),
            assigner,
            lateness: 0,
            dropped: 0,
            state: HashMap::new(),
            timers: InternalTimerService::default(),
            add,
            evaluate,
        })
    }
    pub fn with_allowed_lateness(mut self, lateness: i64) -> Result<Self> {
        if lateness < 0 {
            return Err(RhError::new(ErrorCode::Config, "negative allowed lateness"));
        }
        self.lateness = lateness;
        Ok(self)
    }
    pub fn num_windows(&self) -> usize {
        self.state.len()
    }
    pub fn num_late_records_dropped(&self) -> u64 {
        self.dropped
    }
    pub fn num_event_time_timers(&self) -> usize
    where
        K: Clone + Hash + Eq,
    {
        self.timers.num_event_time_timers()
    }
    fn emit_window(&mut self, namespace: &(K, TimeWindow), output: &mut dyn Output<O>) -> Result<()>
    where
        K: Hash + Eq,
    {
        if let Some(acc) = self.state.get(namespace) {
            let value = (self.evaluate)(&namespace.0, namespace.1, acc)?;
            output.emit(StreamElement::Record(StreamRecord::with_timestamp(
                value,
                namespace.1.max_timestamp(),
            )))?;
        }
        Ok(())
    }
}
impl<K, I, A, O> CheckpointListener for WindowOperator<K, I, A, O> {
    fn notify_checkpoint_complete(&mut self, _: u64) -> Result<()> {
        Ok(())
    }
    fn notify_checkpoint_aborted(&mut self, _: u64) -> Result<()> {
        Ok(())
    }
}
impl<K, I, A, O> StreamOperator for WindowOperator<K, I, A, O>
where
    K: JavaHashCode + Clone + Hash + Eq + Serialize + DeserializeOwned,
    A: Serialize + DeserializeOwned,
{
    type Output = O;
    fn operator_id(&self) -> OperatorID {
        self.id
    }
    fn initialize_state(&mut self, state: Option<OperatorSubtaskState>) -> Result<()> {
        self.state.clear();
        self.timers = InternalTimerService::new();
        for (max, entries, timers) in snapshot::restore::<WindowImage<K, A>>(state, STATE_NAME)? {
            self.layout.check_restored_max(max)?;
            for (ns, acc) in entries {
                if self.layout.owns(&ns.0)? {
                    self.state.insert(ns, acc);
                }
            }
            for (ns, time) in timers {
                if self.layout.owns(&ns.0)? {
                    self.timers.set_current_key(ns);
                    self.timers.register_event_time_timer(time)?;
                }
            }
        }
        Ok(())
    }
    fn open(&mut self) -> Result<()> {
        Ok(())
    }
    fn prepare_snapshot_pre_barrier(&mut self, _: u64) -> Result<()> {
        Ok(())
    }
    fn snapshot_state(
        &mut self,
        _: CheckpointBarrier,
        storage: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<OperatorSubtaskState> {
        let image = (
            self.layout.max,
            self.state.iter().collect::<Vec<_>>(),
            self.timers.event_time_timers(),
        );
        snapshot::snapshot(STATE_NAME, image, storage)
    }
    fn finish(&mut self, _: &mut dyn Output<Self::Output>) -> Result<()> {
        Ok(())
    }
    fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

impl<K, I: Clone, A, O> OneInputStreamOperator<I> for WindowOperator<K, I, A, O>
where
    K: JavaHashCode + Clone + Hash + Eq + Serialize + DeserializeOwned,
    A: Serialize + DeserializeOwned,
{
    fn process_element(
        &mut self,
        record: StreamRecord<I>,
        output: &mut dyn Output<O>,
    ) -> Result<()> {
        let timestamp = record.timestamp.ok_or_else(missing_timestamp)?;
        let key = (self.selector)(&record.value);
        self.layout.group(&key)?;
        let mark = self.timers.current_watermark();
        let mut accepted = false;
        for window in self.assigner.assign_windows(timestamp)? {
            let cleanup = window.max_timestamp().saturating_add(self.lateness);
            if cleanup <= mark {
                continue;
            }
            accepted = true;
            let ns = (key.clone(), window);
            let value = (self.add)(self.state.remove(&ns), record.value.clone())?;
            self.state.insert(ns.clone(), value);
            self.timers.set_current_key(ns.clone());
            if EventTimeTrigger::on_element(window, mark) {
                self.emit_window(&ns, output)?;
            } else {
                self.timers
                    .register_event_time_timer(window.max_timestamp())?;
            }
            if cleanup != i64::MAX {
                self.timers.register_event_time_timer(cleanup)?;
            }
        }
        if !accepted && timestamp.saturating_add(self.lateness) <= mark {
            self.dropped += 1;
        }
        Ok(())
    }

    fn process_watermark(&mut self, mark: Watermark, output: &mut dyn Output<O>) -> Result<()> {
        if mark.0 <= self.timers.current_watermark() {
            return Ok(());
        }
        while let Some(timer) = self.timers.poll_event_time(mark.0) {
            let window = timer.key.1;
            if EventTimeTrigger::on_event_time(window, timer.timestamp) {
                self.emit_window(&timer.key, output)?;
            }
            if timer.timestamp == window.max_timestamp().saturating_add(self.lateness) {
                self.state.remove(&timer.key);
            }
        }
        output.emit(StreamElement::Watermark(mark))
    }
}

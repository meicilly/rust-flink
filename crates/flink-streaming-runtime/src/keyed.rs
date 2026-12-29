//! One keyed function invocation always sees its record's key and timer namespace.
use crate::{
    snapshot::{self, KeyedLayout},
    InternalTimerService, KeyedProcessOperator, OneInputStreamOperator, Output, StreamElement,
    StreamOperator, TimeDomain, TimerService,
};
use flink_core::{JavaHashCode, KeyGroupRange, OperatorID, StateFuture, StreamRecord, Watermark};
use flink_network::CheckpointBarrier;
use flink_state::{CheckpointListener, CheckpointStreamFactory, OperatorSubtaskState};
use rh_common_error::Result;
use serde::{de::DeserializeOwned, Serialize};
use std::{
    collections::HashMap,
    hash::Hash,
    ops::{Deref, DerefMut},
    sync::Arc,
};

pub struct TimestampedCollector<'a, T> {
    output: &'a mut dyn Output<T>,
    timestamp: Option<i64>,
}
impl<T> TimestampedCollector<'_, T> {
    pub fn collect(&mut self, value: T) -> Result<()> {
        self.output.emit(StreamElement::Record(StreamRecord {
            value,
            timestamp: self.timestamp,
        }))
    }
}

pub struct ProcessContext<'a, K, S> {
    pub key: &'a K,
    pub key_group: i32,
    pub timestamp: Option<i64>,
    pub timer_service: &'a mut dyn TimerService,
    state: &'a mut HashMap<K, S>,
}
impl<K: Eq + Hash + Clone, S> ProcessContext<'_, K, S> {
    pub fn value(&self) -> Option<&S> {
        self.state.get(self.key)
    }
    pub fn update(&mut self, value: S) {
        self.state.insert(self.key.clone(), value);
    }
    pub fn clear(&mut self) {
        self.state.remove(self.key);
    }
}

pub struct OnTimerContext<'a, K, S> {
    pub time_domain: TimeDomain,
    context: ProcessContext<'a, K, S>,
}
impl<'a, K, S> Deref for OnTimerContext<'a, K, S> {
    type Target = ProcessContext<'a, K, S>;
    fn deref(&self) -> &Self::Target {
        &self.context
    }
}
impl<K, S> DerefMut for OnTimerContext<'_, K, S> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.context
    }
}

pub trait KeyedProcessFunction<K, I> {
    type State;
    type Output;
    fn open(&mut self) -> Result<()> {
        Ok(())
    }
    fn process_element(
        &mut self,
        value: I,
        context: &mut ProcessContext<K, Self::State>,
        out: &mut TimestampedCollector<Self::Output>,
    ) -> Result<()>;
    fn on_timer(
        &mut self,
        _time: i64,
        _context: &mut OnTimerContext<K, Self::State>,
        _out: &mut TimestampedCollector<Self::Output>,
    ) -> Result<()> {
        Ok(())
    }
    fn close(&mut self) -> Result<()> {
        Ok(())
    }
    fn notify_checkpoint_complete(&mut self, _id: u64) -> Result<()> {
        Ok(())
    }
    fn notify_checkpoint_aborted(&mut self, _id: u64) -> Result<()> {
        Ok(())
    }
}

type KeySelector<I, K> = Box<dyn Fn(&I) -> K + Send + Sync>;
type KeyedImage<K, S> = (i32, Vec<(K, S)>, Vec<(K, i64)>, Vec<(K, i64)>);
const STATE_NAME: &str = "keyed-process-v1";

pub struct DefaultKeyedProcessOperator<K, I, F: KeyedProcessFunction<K, I>> {
    id: OperatorID,
    layout: KeyedLayout,
    selector: Option<KeySelector<I, K>>,
    function: F,
    state: HashMap<K, F::State>,
    timers: InternalTimerService<K>,
}

impl<K, I, F> DefaultKeyedProcessOperator<K, I, F>
where
    K: Clone + JavaHashCode + Eq + Hash,
    F: KeyedProcessFunction<K, I>,
{
    pub fn new(
        id: OperatorID,
        max: i32,
        range: KeyGroupRange,
        selector: impl Fn(&I) -> K + Send + Sync + 'static,
        function: F,
    ) -> Result<Self> {
        let mut operator = Self::with_manual_key(id, max, range, function)?;
        operator.selector = Some(Box::new(selector));
        Ok(operator)
    }
    pub fn with_manual_key(
        id: OperatorID,
        max: i32,
        range: KeyGroupRange,
        function: F,
    ) -> Result<Self> {
        Ok(Self {
            id,
            layout: KeyedLayout::new(max, range)?,
            selector: None,
            function,
            state: HashMap::new(),
            timers: InternalTimerService::new(),
        })
    }
    pub fn state_for_key(&self, key: &K) -> Option<&F::State> {
        self.state.get(key)
    }
    pub fn timers(&self) -> &InternalTimerService<K> {
        &self.timers
    }

    fn fire(
        &mut self,
        key: K,
        time: i64,
        domain: TimeDomain,
        output: &mut dyn Output<F::Output>,
    ) -> Result<()> {
        let key_group = self.layout.group(&key)?;
        self.timers.set_current_key(key.clone());
        let context = ProcessContext {
            key: &key,
            key_group,
            timestamp: Some(time),
            timer_service: &mut self.timers,
            state: &mut self.state,
        };
        let mut context = OnTimerContext {
            time_domain: domain,
            context,
        };
        let timestamp = (domain == TimeDomain::EventTime).then_some(time);
        self.function.on_timer(
            time,
            &mut context,
            &mut TimestampedCollector { output, timestamp },
        )
    }
}

impl<K, I, F: KeyedProcessFunction<K, I>> CheckpointListener
    for DefaultKeyedProcessOperator<K, I, F>
{
    fn notify_checkpoint_complete(&mut self, id: u64) -> Result<()> {
        self.function.notify_checkpoint_complete(id)
    }
    fn notify_checkpoint_aborted(&mut self, id: u64) -> Result<()> {
        self.function.notify_checkpoint_aborted(id)
    }
}
impl<K, I, F> StreamOperator for DefaultKeyedProcessOperator<K, I, F>
where
    K: Clone + JavaHashCode + Eq + Hash + Serialize + DeserializeOwned,
    F: KeyedProcessFunction<K, I>,
    F::State: Serialize + DeserializeOwned,
{
    type Output = F::Output;
    fn operator_id(&self) -> OperatorID {
        self.id
    }
    fn initialize_state(&mut self, state: Option<OperatorSubtaskState>) -> Result<()> {
        self.state.clear();
        self.timers = InternalTimerService::new();
        for (max, entries, event, processing) in
            snapshot::restore::<KeyedImage<K, F::State>>(state, STATE_NAME)?
        {
            self.layout.check_restored_max(max)?;
            for (key, value) in entries {
                if self.layout.owns(&key)? {
                    self.state.insert(key, value);
                }
            }
            for (key, time) in event {
                if self.layout.owns(&key)? {
                    self.timers.set_current_key(key);
                    self.timers.register_event_time_timer(time)?;
                }
            }
            for (key, time) in processing {
                if self.layout.owns(&key)? {
                    self.timers.set_current_key(key);
                    self.timers.register_processing_time_timer(time)?;
                }
            }
        }
        Ok(())
    }
    fn open(&mut self) -> Result<()> {
        self.function.open()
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
            self.timers.processing_time_timers(),
        );
        snapshot::snapshot(STATE_NAME, image, storage)
    }
    fn advance_processing_time(
        &mut self,
        time: i64,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()> {
        while let Some(timer) = self.timers.poll_processing_time(time) {
            self.on_processing_time(timer.key, timer.timestamp, output)?;
        }
        Ok(())
    }
    fn finish(&mut self, _: &mut dyn Output<Self::Output>) -> Result<()> {
        Ok(())
    }
    fn close(&mut self) -> Result<()> {
        self.function.close()
    }
}
impl<K, I, F> OneInputStreamOperator<I> for DefaultKeyedProcessOperator<K, I, F>
where
    K: Clone + JavaHashCode + Eq + Hash + Serialize + DeserializeOwned,
    F: KeyedProcessFunction<K, I>,
    F::State: Serialize + DeserializeOwned,
{
    fn process_element(
        &mut self,
        record: StreamRecord<I>,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()> {
        let key = match &self.selector {
            Some(selector) => selector(&record.value),
            None => self.timers.current_key()?.clone(),
        };
        let key_group = self.layout.group(&key)?;
        self.timers.set_current_key(key.clone());
        let timestamp = record.timestamp;
        let mut context = ProcessContext {
            key: &key,
            key_group,
            timestamp,
            timer_service: &mut self.timers,
            state: &mut self.state,
        };
        self.function.process_element(
            record.value,
            &mut context,
            &mut TimestampedCollector { output, timestamp },
        )
    }
    fn process_watermark(
        &mut self,
        mark: Watermark,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()> {
        if mark.0 <= self.timers.current_watermark() {
            return Ok(());
        }
        while let Some(timer) = self.timers.poll_event_time(mark.0) {
            self.on_event_time(timer.key, timer.timestamp, output)?;
        }
        output.emit(StreamElement::Watermark(mark))
    }
}
impl<K, I, F> KeyedProcessOperator<K, I> for DefaultKeyedProcessOperator<K, I, F>
where
    K: Clone + JavaHashCode + Eq + Hash + Serialize + DeserializeOwned,
    F: KeyedProcessFunction<K, I>,
    F::State: Serialize + DeserializeOwned,
{
    fn set_current_key(&mut self, key: K) -> Result<()> {
        self.layout.group(&key)?;
        self.timers.set_current_key(key);
        Ok(())
    }
    fn timer_service(&mut self) -> &mut dyn TimerService {
        &mut self.timers
    }
    fn on_event_time(
        &mut self,
        key: K,
        time: i64,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()> {
        self.fire(key, time, TimeDomain::EventTime, output)
    }
    fn on_processing_time(
        &mut self,
        key: K,
        time: i64,
        output: &mut dyn Output<Self::Output>,
    ) -> Result<()> {
        self.fire(key, time, TimeDomain::ProcessingTime, output)
    }
}

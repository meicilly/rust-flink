use crate::context::Clock;
use crate::state::{declarations, Declarations};
use crate::stream::KeySelector;
use crate::watermark::{ChannelWatermarks, Registry};
use crate::{
    invalid, NonPartitionedContext, PartitionedContext, Result, StateDeclaration, StreamEvent,
    WatermarkEvent, WatermarkHandlingResult, WatermarkSpec,
};
use std::any::Any;
use std::collections::HashMap;
use std::hash::Hash;

/// Records and explicitly emitted watermarks share one ordered output.
pub struct Collector<T> {
    events: Vec<StreamEvent<T>>,
    declared: Registry,
}

impl<T> Collector<T> {
    pub fn collect(&mut self, record: T) {
        self.events.push(StreamEvent::Record(record));
    }

    /// A process function must list emitted declarations in uses_watermarks.
    pub fn emit_watermark(&mut self, watermark: impl Into<WatermarkEvent>) -> Result<()> {
        let watermark = watermark.into();
        self.declared.require(&watermark)?;
        self.events.push(StreamEvent::Watermark(watermark));
        Ok(())
    }
}

macro_rules! common_callbacks {
    () => {
        fn uses_states(&self) -> Vec<StateDeclaration> {
            Vec::new()
        }
        fn uses_watermarks(&self) -> Vec<WatermarkSpec> {
            Vec::new()
        }
        fn open(&mut self, _ctx: &NonPartitionedContext) -> Result<()> {
            Ok(())
        }
        fn on_processing_timer(
            &mut self,
            _timestamp: i64,
            _output: &mut Collector<Out>,
            _ctx: &mut PartitionedContext,
        ) -> Result<()> {
            Ok(())
        }
        fn on_event_timer(
            &mut self,
            _timestamp: i64,
            _output: &mut Collector<Out>,
            _ctx: &mut PartitionedContext,
        ) -> Result<()> {
            Ok(())
        }
        fn close(&mut self) -> Result<()> {
            Ok(())
        }
    };
}

pub trait OneInputStreamProcessFunction<In, Out> {
    common_callbacks!();

    fn process_record(
        &mut self,
        record: In,
        output: &mut Collector<Out>,
        ctx: &mut PartitionedContext,
    ) -> Result<()>;

    fn on_watermark(
        &mut self,
        _watermark: &WatermarkEvent,
        _output: &mut Collector<Out>,
        _ctx: &NonPartitionedContext,
    ) -> Result<WatermarkHandlingResult> {
        Ok(WatermarkHandlingResult::Peek)
    }

    fn end_input(
        &mut self,
        _output: &mut Collector<Out>,
        _ctx: &NonPartitionedContext,
    ) -> Result<()> {
        Ok(())
    }
}

pub trait TwoInputNonBroadcastStreamProcessFunction<In1, In2, Out> {
    common_callbacks!();

    fn process_record_from_first_input(
        &mut self,
        record: In1,
        output: &mut Collector<Out>,
        ctx: &mut PartitionedContext,
    ) -> Result<()>;

    fn process_record_from_second_input(
        &mut self,
        record: In2,
        output: &mut Collector<Out>,
        ctx: &mut PartitionedContext,
    ) -> Result<()>;

    fn on_watermark_from_first_input(
        &mut self,
        _watermark: &WatermarkEvent,
        _output: &mut Collector<Out>,
        _ctx: &NonPartitionedContext,
    ) -> Result<WatermarkHandlingResult> {
        Ok(WatermarkHandlingResult::Peek)
    }

    fn on_watermark_from_second_input(
        &mut self,
        _watermark: &WatermarkEvent,
        _output: &mut Collector<Out>,
        _ctx: &NonPartitionedContext,
    ) -> Result<WatermarkHandlingResult> {
        Ok(WatermarkHandlingResult::Peek)
    }

    fn end_first_input(
        &mut self,
        _output: &mut Collector<Out>,
        _ctx: &NonPartitionedContext,
    ) -> Result<()> {
        Ok(())
    }

    fn end_second_input(
        &mut self,
        _output: &mut Collector<Out>,
        _ctx: &NonPartitionedContext,
    ) -> Result<()> {
        Ok(())
    }
}

struct Runtime<Out> {
    ctx: NonPartitionedContext,
    partitions: Vec<PartitionedContext>,
    states: Declarations,
    output: Collector<Out>,
    incoming: Registry,
}

impl<Out> Runtime<Out> {
    fn new(
        ctx: NonPartitionedContext,
        states: Vec<StateDeclaration>,
        watermarks: Vec<WatermarkSpec>,
    ) -> Result<Self> {
        let mut declared = Registry::default();
        let mut incoming = Registry::default();
        for spec in watermarks {
            declared.register(spec.clone())?;
            incoming.register(spec)?;
        }
        Ok(Self {
            ctx,
            partitions: Vec::new(),
            states: declarations(states)?,
            output: Collector {
                events: Vec::new(),
                declared,
            },
            incoming,
        })
    }

    fn add_partition(&mut self, key: Option<Box<dyn Any>>) -> usize {
        let index = self.partitions.len();
        self.partitions
            .push(self.ctx.partition(index, key, self.states.clone()));
        index
    }

    fn advance(
        &mut self,
        clock: Clock,
        timestamp: i64,
        mut callback: impl FnMut(i64, &mut Collector<Out>, &mut PartitionedContext) -> Result<()>,
    ) -> Result<()> {
        clock.advance(timestamp);
        while let Some((time, index)) = clock.pop_due() {
            callback(time, &mut self.output, &mut self.partitions[index])?;
        }
        Ok(())
    }
}

// Both operator families advance the same virtual clocks and dispatch every
// timer to its registering partition, even when another key is currently active.
macro_rules! processing_time {
    ($rt:ident, $function:ident, $ts:expr) => {{
        let time = $ts;
        $rt.advance($rt.ctx.processing.clone(), time, |t, out, ctx| {
            $function.on_processing_timer(t, out, ctx)
        })?;
    }};
}

macro_rules! event_time {
    ($rt:ident, $function:ident, $ts:expr) => {
        $rt.advance($rt.ctx.event.clone(), $ts, |t, out, ctx| {
            $function.on_event_timer(t, out, ctx)
        })?
    };
}

pub(crate) fn run_one<In, Out, K: Eq + Hash + Clone + 'static>(
    input: Vec<StreamEvent<In>>,
    mut selector: Option<KeySelector<In, K>>,
    mut function: impl OneInputStreamProcessFunction<In, Out>,
    ctx: NonPartitionedContext,
) -> Result<Vec<StreamEvent<Out>>> {
    let mut rt = Runtime::new(ctx, function.uses_states(), function.uses_watermarks())?;
    if selector.is_none() {
        rt.add_partition(None);
    }
    let mut partitions = HashMap::new();
    function.open(&rt.ctx)?;
    for event in input {
        match event {
            StreamEvent::Record(record) => {
                processing_time!(
                    rt,
                    function,
                    rt.ctx.current_processing_time().saturating_add(1)
                );
                let index = match &mut selector {
                    Some(key_of) => {
                        let key = key_of(&record);
                        *partitions
                            .entry(key.clone())
                            .or_insert_with(|| rt.add_partition(Some(Box::new(key))))
                    }
                    None => 0,
                };
                function.process_record(record, &mut rt.output, &mut rt.partitions[index])?;
            }
            StreamEvent::ProcessingTime(time) => {
                processing_time!(rt, function, time);
                rt.output.events.push(StreamEvent::ProcessingTime(time));
            }
            StreamEvent::Watermark(watermark) => {
                rt.incoming.register(watermark.declaration())?;
                if let Some(time) = watermark.timestamp() {
                    event_time!(rt, function, time);
                }
                let handling = function.on_watermark(&watermark, &mut rt.output, &rt.ctx)?;
                if watermark.forward(handling) {
                    rt.output.events.push(StreamEvent::Watermark(watermark));
                }
            }
        }
    }
    event_time!(rt, function, i64::MAX);
    function.end_input(&mut rt.output, &rt.ctx)?;
    function.close()?;
    Ok(rt.output.events)
}

enum Input<A, B> {
    First(A),
    Second(B),
}

/// Alternate available input channels, starting with the first. A channel
/// stopped at an aligned watermark resumes only after the peer reaches it.
pub(crate) fn run_two<A, B, Out>(
    first: Vec<StreamEvent<A>>,
    second: Vec<StreamEvent<B>>,
    mut function: impl TwoInputNonBroadcastStreamProcessFunction<A, B, Out>,
    ctx: NonPartitionedContext,
) -> Result<Vec<StreamEvent<Out>>> {
    let mut rt = Runtime::new(ctx, function.uses_states(), function.uses_watermarks())?;
    rt.add_partition(None);
    function.open(&rt.ctx)?;
    let mut first = first.into_iter();
    let mut second = second.into_iter();
    let mut watermarks: HashMap<String, ChannelWatermarks> = HashMap::new();
    let mut event_times = [i64::MIN; 2];
    let mut blocked: Option<(usize, String)> = None;
    let mut ended = [false; 2];
    let mut side = 0;
    while !ended.iter().all(|done| *done) {
        if let Some((waiting, _)) = &blocked {
            side = 1 - waiting;
            if ended[side] {
                return Err(invalid("input ended during watermark alignment"));
            }
        } else if ended[side] {
            side = 1 - side;
        }
        let event = if side == 0 {
            first.next().map(|e| e.map_record(Input::First))
        } else {
            second.next().map(|e| e.map_record(Input::Second))
        };
        match event {
            Some(StreamEvent::Record(record)) => {
                processing_time!(
                    rt,
                    function,
                    rt.ctx.current_processing_time().saturating_add(1)
                );
                let ctx = &mut rt.partitions[0];
                match record {
                    Input::First(r) => {
                        function.process_record_from_first_input(r, &mut rt.output, ctx)?
                    }
                    Input::Second(r) => {
                        function.process_record_from_second_input(r, &mut rt.output, ctx)?
                    }
                }
            }
            Some(StreamEvent::ProcessingTime(time)) => {
                processing_time!(rt, function, time);
                rt.output.events.push(StreamEvent::ProcessingTime(time));
            }
            Some(StreamEvent::Watermark(w)) => {
                rt.incoming.register(w.declaration())?;
                let id = w.identifier().to_owned();
                // The operator's own event clock follows both inputs even
                // when a callback consumes the watermark for downstream.
                if let Some(time) = w.timestamp() {
                    event_times[side] = event_times[side].max(time);
                    let time = event_times[0].min(event_times[1]);
                    if time > rt.ctx.current_event_time() {
                        event_time!(rt, function, time);
                    }
                }
                if w.aligned() {
                    match blocked.take() {
                        None => blocked = Some((side, id.clone())),
                        Some((_, waiting)) if waiting != id => {
                            return Err(invalid("mismatched aligned watermarks"))
                        }
                        _ => {}
                    }
                }
                let handling = if side == 0 {
                    function.on_watermark_from_first_input(&w, &mut rt.output, &rt.ctx)?
                } else {
                    function.on_watermark_from_second_input(&w, &mut rt.output, &rt.ctx)?
                };
                let forward = w.forward(handling);
                if let Some(combined) =
                    watermarks.entry(id).or_default().update(side, w, forward)?
                {
                    rt.output.events.push(StreamEvent::Watermark(combined));
                }
            }
            None => {
                ended[side] = true;
                if blocked.is_some() {
                    return Err(invalid("input ended during watermark alignment"));
                }
                event_times[side] = i64::MAX;
                let time = event_times[1 - side];
                if time > rt.ctx.current_event_time() {
                    event_time!(rt, function, time);
                }
                if side == 0 {
                    function.end_first_input(&mut rt.output, &rt.ctx)?;
                } else {
                    function.end_second_input(&mut rt.output, &rt.ctx)?;
                }
            }
        }
        side = 1 - side;
    }
    function.close()?;
    Ok(rt.output.events)
}

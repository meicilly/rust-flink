//! Single-node cooperative scheduler. Each visit polls one source item or one
//! channel event. FIFO queues preserve per-channel order and bounded pipelined
//! queues apply backpressure without blocking the mailbox owner thread.
use crate::{
    execution_graph::{config, input_partitions},
    DefaultExecutionGraph, DefaultExecutionGraphBuilder, DistributionPattern, ExecutionGraph,
    ExecutionState, JobGraph, JobStatus,
};
use flink_core::{
    ExecutionAttemptID, IntermediateDataSetID, JavaHashCode, JobVertexID, KeyGroupRange,
    KeyGroupRangeAssignment, OperatorID, StreamRecord, Watermark, WatermarkStatus,
};
use flink_network::InputChannelInfo;
use flink_streaming_runtime::{
    OneInputStreamOperator, OneInputStreamTask, StreamElement, StreamTask, TaskCancellation,
    TaskInput,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    any::{Any, TypeId},
    borrow::Borrow,
    collections::{HashMap, VecDeque},
    rc::Rc,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Default)]
struct Cancellation {
    requested: AtomicBool,
    tasks: Mutex<Vec<TaskCancellation>>,
}

/// May be used from another thread while the scheduler owns the task mailboxes.
#[derive(Clone, Default)]
pub struct LocalCancellationHandle(Arc<Cancellation>);
impl LocalCancellationHandle {
    pub fn cancel(&self) {
        if !self.0.requested.swap(true, Ordering::AcqRel) {
            // A task may be yielding to its mailbox for a state response and
            // cannot check the scheduler flag until that wait is interrupted.
            for task in self.0.tasks.lock().unwrap().drain(..) {
                task.cancel();
            }
        }
    }
    pub fn is_cancelled(&self) -> bool {
        self.0.requested.load(Ordering::Acquire)
    }

    fn register_task(&self, task: TaskCancellation) {
        let mut tasks = self.0.tasks.lock().unwrap();
        if self.is_cancelled() {
            task.cancel();
        } else {
            tasks.push(task);
        }
    }

    fn detach_tasks(&self) {
        self.0.tasks.lock().unwrap().clear();
    }
}

#[derive(Clone)]
pub struct LocalTaskContext {
    pub attempt_id: ExecutionAttemptID,
    pub subtask_index: u32,
    pub parallelism: u32,
    pub max_parallelism: i32,
    pub key_group_range: KeyGroupRange,
    pub operator_ids: Vec<OperatorID>,
    pub input_channels: Vec<InputChannelInfo>,
    pub cancellation: LocalCancellationHandle,
}

// Only the channel boundary erases types. Registration checks adjacent types
// before opening tasks. Broadcast shares a record until each reader takes it.
type Value = Rc<dyn Any>;
type Element = StreamElement<Value>;
type Selector = Arc<dyn Fn(&Value) -> Result<usize> + Send + Sync>;
type Factory = Box<dyn FnMut(&LocalTaskContext) -> Result<Node> + Send>;

fn erase<T: 'static>(element: StreamElement<T>) -> Element {
    match element {
        StreamElement::Record(r) => StreamElement::Record(StreamRecord {
            value: Rc::new(r.value),
            timestamp: r.timestamp,
        }),
        StreamElement::Watermark(w) => StreamElement::Watermark(w),
        StreamElement::WatermarkStatus(s) => StreamElement::WatermarkStatus(s),
        StreamElement::LatencyMarker(m) => StreamElement::LatencyMarker(m),
    }
}

fn typed<T: Clone + 'static>(r: StreamRecord<Value>) -> Result<StreamRecord<T>> {
    let value = r
        .value
        .downcast::<T>()
        .map_err(|_| config("local record type mismatch"))?;
    Ok(StreamRecord {
        value: Rc::unwrap_or_clone(value),
        timestamp: r.timestamp,
    })
}

trait OperatorTask {
    fn open(&mut self) -> Result<()>;
    fn process(
        &mut self,
        channel: InputChannelInfo,
        input: Option<Element>,
    ) -> Result<Vec<Element>>;
    fn finish(&mut self) -> Result<Vec<Element>>;
    fn cancel(&mut self) -> Result<()>;
}

impl<I, O> OperatorTask for OneInputStreamTask<I, O>
where
    I: Clone + 'static,
    O: OneInputStreamOperator<I>,
    O::Output: 'static,
{
    fn open(&mut self) -> Result<()> {
        self.restore(None)
    }
    fn process(
        &mut self,
        channel: InputChannelInfo,
        input: Option<Element>,
    ) -> Result<Vec<Element>> {
        self.mailbox_processor().drain()?;
        let event = match input {
            Some(e) => TaskInput::Element(
                channel,
                match e {
                    StreamElement::Record(r) => StreamElement::Record(typed(r)?),
                    StreamElement::Watermark(w) => StreamElement::Watermark(w),
                    StreamElement::WatermarkStatus(s) => StreamElement::WatermarkStatus(s),
                    StreamElement::LatencyMarker(m) => StreamElement::LatencyMarker(m),
                },
            ),
            None => TaskInput::EndOfPartition(channel),
        };
        self.process_input(event)?;
        Ok(self.take_output().into_iter().map(erase).collect())
    }
    fn finish(&mut self) -> Result<Vec<Element>> {
        self.finish_input()?;
        self.mailbox_processor().quiesce();
        self.mailbox_processor().drain()?;
        self.clean_up()?;
        Ok(self.take_output().into_iter().map(erase).collect())
    }
    fn cancel(&mut self) -> Result<()> {
        StreamTask::cancel(self)
    }
}

enum Node {
    Source(Box<dyn Iterator<Item = Result<Element>>>),
    Operator(Box<dyn OperatorTask>),
    Sink(Box<dyn FnMut(StreamRecord<Value>) -> Result<()>>),
}

struct Registration {
    input: Option<TypeId>,
    output: Option<TypeId>,
    build: Factory,
}

pub struct LocalExecutionScheduler {
    graph: DefaultExecutionGraph,
    factories: HashMap<JobVertexID, Registration>,
    selectors: HashMap<(IntermediateDataSetID, JobVertexID), (TypeId, Selector)>,
    cancellation: LocalCancellationHandle,
}

pub type LocalJobRunner = LocalExecutionScheduler;

impl LocalExecutionScheduler {
    pub fn new(job: impl Borrow<JobGraph>) -> Result<Self> {
        Ok(Self {
            graph: DefaultExecutionGraphBuilder::build(job.borrow())?,
            factories: HashMap::new(),
            selectors: HashMap::new(),
            cancellation: LocalCancellationHandle::default(),
        })
    }

    pub fn execution_graph(&self) -> &DefaultExecutionGraph {
        &self.graph
    }
    pub fn status(&self) -> JobStatus {
        self.graph.status()
    }
    pub fn cancellation_handle(&self) -> LocalCancellationHandle {
        self.cancellation.clone()
    }

    pub fn cancel(&mut self) {
        self.cancellation.cancel();
        self.graph.cancel();
    }

    fn register(&mut self, id: JobVertexID, factory: Registration) -> Result<()> {
        let job = &self
            .graph
            .job_vertex(id)
            .ok_or_else(|| config("unknown local job vertex"))?
            .job_vertex;
        if job.inputs.is_empty() != factory.input.is_none()
            || (factory.output.is_none() && !job.results.is_empty())
        {
            return Err(config(format!("incompatible factory for {}", job.name)));
        }
        if self.factories.contains_key(&id) {
            return Err(config("duplicate local task factory"));
        }
        self.factories.insert(id, factory);
        Ok(())
    }

    pub fn add_source<T, S>(
        &mut self,
        id: JobVertexID,
        mut factory: impl FnMut(&LocalTaskContext) -> Result<S> + Send + 'static,
    ) -> Result<()>
    where
        T: 'static,
        S: IntoIterator<Item = StreamElement<T>>,
        S::IntoIter: 'static,
    {
        self.add_fallible_source(id, move |ctx| Ok(factory(ctx)?.into_iter().map(Ok)))
    }

    pub fn add_fallible_source<T, S>(
        &mut self,
        id: JobVertexID,
        mut factory: impl FnMut(&LocalTaskContext) -> Result<S> + Send + 'static,
    ) -> Result<()>
    where
        T: 'static,
        S: IntoIterator<Item = Result<StreamElement<T>>>,
        S::IntoIter: 'static,
    {
        self.register(
            id,
            Registration {
                input: None,
                output: Some(TypeId::of::<T>()),
                build: Box::new(move |ctx| {
                    Ok(Node::Source(Box::new(
                        factory(ctx)?.into_iter().map(|event| event.map(erase)),
                    )))
                }),
            },
        )
    }

    pub fn add_operator<I, O>(
        &mut self,
        id: JobVertexID,
        mut factory: impl FnMut(&LocalTaskContext) -> Result<O> + Send + 'static,
    ) -> Result<()>
    where
        I: Clone + 'static,
        O: OneInputStreamOperator<I> + 'static,
        O::Output: 'static,
    {
        self.add_task(id, move |ctx| {
            Ok(OneInputStreamTask::with_channels(
                factory(ctx)?,
                ctx.input_channels.iter().copied(),
            ))
        })
    }

    pub fn add_task<I, O>(
        &mut self,
        id: JobVertexID,
        mut factory: impl FnMut(&LocalTaskContext) -> Result<OneInputStreamTask<I, O>> + Send + 'static,
    ) -> Result<()>
    where
        I: Clone + 'static,
        O: OneInputStreamOperator<I> + 'static,
        O::Output: 'static,
    {
        self.register(
            id,
            Registration {
                input: Some(TypeId::of::<I>()),
                output: Some(TypeId::of::<O::Output>()),
                build: Box::new(move |ctx| {
                    let task = factory(ctx)?;
                    ctx.cancellation.register_task(task.cancellation_handle());
                    Ok(Node::Operator(Box::new(task)))
                }),
            },
        )
    }

    pub fn add_sink<T, F>(
        &mut self,
        id: JobVertexID,
        mut factory: impl FnMut(&LocalTaskContext) -> Result<F> + Send + 'static,
    ) -> Result<()>
    where
        T: Clone + 'static,
        F: FnMut(StreamRecord<T>) -> Result<()> + 'static,
    {
        self.register(
            id,
            Registration {
                input: Some(TypeId::of::<T>()),
                output: None,
                build: Box::new(move |ctx| {
                    let mut sink = factory(ctx)?;
                    Ok(Node::Sink(Box::new(move |record| sink(typed(record)?))))
                }),
            },
        )
    }

    /// KeyBy uses the consumer's max parallelism and Java hash code. It is an
    /// edge partitioner, so no extra execution vertex is created.
    pub fn key_by<T: 'static, K: JavaHashCode>(
        &mut self,
        source: IntermediateDataSetID,
        target: JobVertexID,
        selector: impl Fn(&T) -> K + Send + Sync + 'static,
    ) -> Result<()> {
        let consumer = self
            .graph
            .job_vertex(target)
            .ok_or_else(|| config("unknown KeyBy target"))?;
        if !consumer.job_vertex.inputs.iter().any(|e| {
            e.source == source
                && !e.is_broadcast
                && e.distribution_pattern == DistributionPattern::AllToAll
        }) {
            return Err(config("KeyBy requires a non-broadcast all-to-all edge"));
        }
        let max = consumer.max_parallelism;
        let p = consumer.job_vertex.parallelism as i32;
        let route = move |value: &Value| {
            let record = value
                .downcast_ref::<T>()
                .ok_or_else(|| config("KeyBy record type mismatch"))?;
            Ok(
                KeyGroupRangeAssignment::assign_key_to_parallel_operator(&selector(record), max, p)?
                    as usize,
            )
        };
        self.selectors
            .insert((source, target), (TypeId::of::<T>(), Arc::new(route)));
        Ok(())
    }

    /// Run synchronously on the caller's thread. Source iterators are polled
    /// cooperatively and should check their context's cancellation handle if
    /// producing a single item can take a long time.
    pub fn run(&mut self) -> Result<JobStatus> {
        if self.status() == JobStatus::Canceled || self.cancellation.is_cancelled() {
            self.graph.cancel();
            return Ok(self.status());
        }
        self.graph.transition_to_running()?;
        let mut local = match LocalRun::wire(self) {
            Ok(local) => local,
            Err(error) => return self.fail(error),
        };
        let result = local.execute(self);
        self.cancellation.detach_tasks();
        if result.is_err() || self.cancellation.is_cancelled() {
            let cleanup = local.cancel_remaining();
            if let Err(error) = result.and(cleanup) {
                return self.fail(error);
            }
            self.graph.cancel();
        }
        Ok(self.status())
    }

    fn task_error(&mut self, attempt: ExecutionAttemptID, error: RhError) -> Result<()> {
        if error.code == ErrorCode::Cancelled && self.cancellation.is_cancelled() {
            return Ok(());
        }
        self.graph.update_state(attempt, ExecutionState::Failed)?;
        Err(error)
    }

    fn fail(&mut self, error: RhError) -> Result<JobStatus> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        self.graph
            .fail_job(RhError::new(error.code, &error.message), timestamp);
        Err(error)
    }
}

enum Routing {
    RoundRobin(usize),
    Broadcast,
    KeyBy(Selector),
}

struct Route {
    mode: Routing,
    channels: Vec<usize>,
}

struct Channel {
    info: InputChannelInfo,
    blocking: bool,
    sealed: bool,
    events: VecDeque<Element>,
}

struct Slot {
    context: LocalTaskContext,
    node: Option<Node>,
    inputs: VecDeque<usize>,
    output: VecDeque<Element>,
    routes: Vec<Route>,
    idle: bool,
}

struct LocalRun {
    slots: Vec<Slot>,
    channels: Vec<Channel>,
}

impl LocalRun {
    fn wire(scheduler: &LocalExecutionScheduler) -> Result<Self> {
        let graph = scheduler.execution_graph();
        let mut slots = Vec::new();
        let mut starts = HashMap::new();
        let mut channels = Vec::new();
        for job in graph.job_vertices() {
            let vertex = &job.job_vertex;
            let factory = scheduler
                .factories
                .get(&vertex.id)
                .ok_or_else(|| config(format!("missing task factory for {}", vertex.name)))?;
            let start = slots.len();
            starts.insert(vertex.id, start);
            for &id in &job.task_vertices {
                let task = graph.execution_vertex(id).unwrap();
                slots.push(Slot {
                    context: LocalTaskContext {
                        attempt_id: task.attempt_id,
                        subtask_index: id.subtask_index.0,
                        parallelism: vertex.parallelism,
                        max_parallelism: job.max_parallelism,
                        key_group_range: task.key_group_range,
                        operator_ids: vertex.operator_ids.clone(),
                        input_channels: Vec::new(),
                        cancellation: scheduler.cancellation_handle(),
                    },
                    node: None,
                    inputs: VecDeque::new(),
                    output: VecDeque::new(),
                    routes: Vec::new(),
                    idle: false,
                });
            }
            for (gate, edge) in vertex.inputs.iter().enumerate() {
                let result = graph.intermediate_result(edge.source).unwrap();
                let producer = starts[&result.producer];
                let upstream = result.partitions.len() as u32;
                let selector = scheduler
                    .selectors
                    .get(&(edge.source, vertex.id))
                    .filter(|_| {
                        edge.distribution_pattern == DistributionPattern::AllToAll
                            && !edge.is_broadcast
                    });
                if scheduler.factories[&result.producer].output != factory.input
                    || selector.is_some_and(|(ty, _)| Some(*ty) != factory.input)
                {
                    return Err(config(format!(
                        "incompatible input type for {}",
                        vertex.name
                    )));
                }
                for slot in &mut slots[producer..producer + upstream as usize] {
                    let mode = if edge.is_broadcast {
                        Routing::Broadcast
                    } else if let Some((_, key_by)) = selector {
                        Routing::KeyBy(key_by.clone())
                    } else {
                        Routing::RoundRobin(0)
                    };
                    slot.routes.push(Route {
                        mode,
                        channels: Vec::new(),
                    });
                }
                for target in 0..vertex.parallelism {
                    let range = input_partitions(
                        edge.distribution_pattern,
                        upstream,
                        vertex.parallelism,
                        target,
                    );
                    for (index, source) in range.enumerate() {
                        let info = InputChannelInfo {
                            gate_index: gate as u32,
                            channel_index: index as u32,
                        };
                        let consumer = &mut slots[start + target as usize];
                        consumer.context.input_channels.push(info);
                        consumer.inputs.push_back(channels.len());
                        slots[producer + source as usize]
                            .routes
                            .last_mut()
                            .unwrap()
                            .channels
                            .push(channels.len());
                        channels.push(Channel {
                            info,
                            blocking: result.result_type.is_reconsumable(),
                            sealed: false,
                            events: VecDeque::new(),
                        });
                    }
                }
            }
        }
        Ok(Self { slots, channels })
    }

    fn execute(&mut self, scheduler: &mut LocalExecutionScheduler) -> Result<()> {
        // Open every task before polling sources so a deployment failure cannot
        // leave a partially processed stream.
        for slot in &mut self.slots {
            if scheduler.cancellation.is_cancelled() {
                return Ok(());
            }
            if let Err(error) = slot.deploy(scheduler) {
                return scheduler.task_error(slot.context.attempt_id, error);
            }
        }
        while scheduler.status() == JobStatus::Running {
            let mut progress = false;
            for slot in &mut self.slots {
                if scheduler.cancellation.is_cancelled() {
                    return Ok(());
                }
                if slot.is_finished() {
                    continue;
                }
                let attempt = slot.context.attempt_id;
                match slot.step(&mut self.channels) {
                    Ok(false) => continue,
                    Ok(true) => progress = true,
                    Err(error) => return scheduler.task_error(attempt, error),
                }
                if slot.is_finished() && !scheduler.cancellation.is_cancelled() {
                    scheduler
                        .graph
                        .update_state(attempt, ExecutionState::Finished)?;
                }
            }
            if !progress {
                return Err(RhError::new(
                    ErrorCode::State,
                    "local execution made no progress",
                ));
            }
        }
        Ok(())
    }

    fn cancel_remaining(&mut self) -> Result<()> {
        let mut cleanup = Ok(());
        for slot in &mut self.slots {
            if let Some(Node::Operator(mut task)) = slot.node.take() {
                // Close every opened task, preserving the first failure.
                cleanup = cleanup.and(task.cancel());
            }
        }
        cleanup
    }
}

impl Slot {
    fn deploy(&mut self, scheduler: &mut LocalExecutionScheduler) -> Result<()> {
        let id = self.context.attempt_id;
        scheduler
            .graph
            .update_state(id, ExecutionState::Scheduled)?;
        scheduler
            .graph
            .update_state(id, ExecutionState::Deploying)?;
        let factory = scheduler
            .factories
            .get_mut(&id.execution_vertex_id.job_vertex_id)
            .unwrap();
        self.node = Some((factory.build)(&self.context)?);
        scheduler
            .graph
            .update_state(id, ExecutionState::Initializing)?;
        if let Some(Node::Operator(task)) = &mut self.node {
            task.open()?;
        }
        scheduler.graph.update_state(id, ExecutionState::Running)?;
        Ok(())
    }

    // After deployment, dropping the node ends input. Its final output may
    // still need several visits to reach all downstream channels.
    fn is_finished(&self) -> bool {
        self.node.is_none() && self.output.is_empty()
    }

    fn step(&mut self, channels: &mut [Channel]) -> Result<bool> {
        // At most one event per pipelined channel. Keep a multi-record result
        // (e.g. windows fired by a watermark) on its producer until it drains.
        if self
            .routes
            .iter()
            .flat_map(|route| &route.channels)
            .any(|&i| !channels[i].blocking && !channels[i].events.is_empty())
        {
            return Ok(false);
        }
        if self.output.is_empty() && !self.poll(channels)? {
            return Ok(false);
        }
        if let Some(event) = self.output.pop_front() {
            if let StreamElement::WatermarkStatus(status) = event {
                self.idle = status == WatermarkStatus::Idle;
            }
            for route in &mut self.routes {
                route.send(&event, channels)?;
            }
        }
        if self.is_finished() {
            for &index in self.routes.iter().flat_map(|route| &route.channels) {
                channels[index].sealed = true;
            }
        }
        Ok(true)
    }

    // Rotate after every poll. A sealed channel delivers exactly one
    // end-of-partition event after its final queued element.
    fn next_input(
        &mut self,
        channels: &mut [Channel],
    ) -> Option<(InputChannelInfo, Option<Element>)> {
        for _ in 0..self.inputs.len() {
            let index = self.inputs.pop_front().unwrap();
            let channel = &mut channels[index];
            if channel.sealed && channel.events.is_empty() {
                return Some((channel.info, None));
            }
            self.inputs.push_back(index);
            if channel.sealed || !channel.blocking {
                if let Some(event) = channel.events.pop_front() {
                    return Some((channel.info, Some(event)));
                }
            }
        }
        None
    }

    fn poll(&mut self, channels: &mut [Channel]) -> Result<bool> {
        if !self.inputs.is_empty() {
            let Some((info, event)) = self.next_input(channels) else {
                return Ok(false);
            };
            match self.node.as_mut().expect("deployed task") {
                Node::Operator(task) => self.output.extend(task.process(info, event)?),
                Node::Sink(sink) => {
                    if let Some(StreamElement::Record(record)) = event {
                        sink(record)?;
                    }
                }
                Node::Source(_) => unreachable!("sources have no inputs"),
            }
            return Ok(true);
        }

        match self.node.as_mut().expect("deployed task") {
            Node::Source(source) => {
                if let Some(item) = source.next() {
                    self.output.push_back(item?);
                    return Ok(true);
                }
                // The valve ignores watermarks from idle inputs.
                if self.idle {
                    self.output
                        .push_back(StreamElement::WatermarkStatus(WatermarkStatus::Active));
                }
                self.output
                    .push_back(StreamElement::Watermark(Watermark::MAX_WATERMARK));
            }
            Node::Operator(task) => self.output.extend(task.finish()?),
            Node::Sink(_) => {}
        }
        self.node = None;
        Ok(true)
    }
}

impl Route {
    fn send(&mut self, event: &Element, channels: &mut [Channel]) -> Result<()> {
        // Control events must reach even those subtasks that received no keys.
        let target = match (&mut self.mode, event) {
            (Routing::KeyBy(select), StreamElement::Record(record)) => Some(select(&record.value)?),
            (Routing::RoundRobin(next), StreamElement::Record(_)) => {
                let index = *next;
                *next = (index + 1) % self.channels.len();
                Some(index)
            }
            _ => None,
        };
        if let Some(index) = target {
            channels[self.channels[index]]
                .events
                .push_back(event.clone());
        } else {
            for &index in &self.channels {
                channels[index].events.push_back(event.clone());
            }
        }
        Ok(())
    }
}

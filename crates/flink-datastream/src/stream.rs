use crate::process::{run_one, run_two};
use crate::translator::{Declarations, Transformation};
use crate::watermark::Registry;
use crate::{
    invalid, JobGraphTranslationConfig, JobGraphTranslator, KeySelectorMetadata,
    NonPartitionedContext, OneInputStreamProcessFunction, OperatorConfig, OperatorKind, Result,
    RhError, TranslatedJobGraph, TwoInputNonBroadcastStreamProcessFunction, WatermarkEvent,
    WatermarkStrategy,
};
use flink_connectors::{CommitRequest, Committer, Sink, SinkWriter};
use serde::{Deserialize, Serialize};
use std::any::{type_name, type_name_of_val};
use std::cell::RefCell;
use std::collections::HashMap;
use std::hash::Hash;
use std::rc::Rc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RuntimeExecutionMode {
    Streaming,
    Batch,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamEvent<T> {
    Record(T),
    Watermark(WatermarkEvent),
    /// Advance virtual processing time to at least this timestamp. Each
    /// processed record also advances that operator's clock by one tick.
    ProcessingTime(i64),
}

impl<T> StreamEvent<T> {
    pub fn watermark(watermark: impl Into<WatermarkEvent>) -> Self {
        Self::Watermark(watermark.into())
    }

    pub(crate) fn map_record<U>(self, map: impl FnOnce(T) -> U) -> StreamEvent<U> {
        match self {
            Self::Record(value) => StreamEvent::Record(map(value)),
            Self::Watermark(w) => StreamEvent::Watermark(w),
            Self::ProcessingTime(t) => StreamEvent::ProcessingTime(t),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobExecutionResult {
    pub sinks_executed: usize,
    pub records_written: usize,
}

#[derive(Clone, Copy)]
struct Config {
    mode: RuntimeExecutionMode,
    parallelism: usize,
}

impl Config {
    fn context(self) -> NonPartitionedContext {
        NonPartitionedContext::new(self.mode, self.parallelism)
    }
}

type SinkTask = Box<dyn FnOnce(Config) -> Result<usize>>;
type Plan<T> = Box<dyn FnOnce(Config) -> Result<Vec<StreamEvent<T>>>>;
pub(crate) type KeySelector<T, K> = Box<dyn FnMut(&T) -> K>;

struct Execution {
    config: Config,
    sinks: Vec<(Rc<Transformation>, SinkTask)>,
}

/// A local execution environment. Parallelism and mode are available to
/// callbacks. Local tasks run serially in sink-registration order.
#[derive(Clone)]
pub struct ExecutionEnvironment(Rc<RefCell<Execution>>);

impl Default for ExecutionEnvironment {
    fn default() -> Self {
        Self::new()
    }
}

impl ExecutionEnvironment {
    pub fn new() -> Self {
        Self(Rc::new(RefCell::new(Execution {
            config: Config {
                mode: RuntimeExecutionMode::Streaming,
                parallelism: 1,
            },
            sinks: Vec::new(),
        })))
    }

    pub fn set_execution_mode(&self, mode: RuntimeExecutionMode) -> &Self {
        self.0.borrow_mut().config.mode = mode;
        self
    }

    pub fn execution_mode(&self) -> RuntimeExecutionMode {
        self.0.borrow().config.mode
    }

    pub fn set_parallelism(&self, parallelism: usize) -> Result<()> {
        if parallelism == 0 {
            return Err(invalid("parallelism must be positive"));
        }
        self.0.borrow_mut().config.parallelism = parallelism;
        Ok(())
    }

    pub fn parallelism(&self) -> usize {
        self.0.borrow().config.parallelism
    }

    pub fn from_collection<T: 'static>(
        &self,
        records: impl IntoIterator<Item = T>,
    ) -> DataStream<T> {
        self.from_events(records.into_iter().map(StreamEvent::Record))
    }

    pub fn from_events<T: 'static>(
        &self,
        events: impl IntoIterator<Item = StreamEvent<T>>,
    ) -> DataStream<T> {
        let events: Vec<_> = events.into_iter().collect();
        let mut source = Transformation::new(OperatorKind::Source, type_name::<T>(), vec![]);
        let take_events = source.inspect(events, |events| Declarations::source(events));
        DataStream {
            env: self.clone(),
            transformation: Rc::new(source),
            plan: Box::new(move |_| {
                let events = take_events()?;
                let mut registry = Registry::default();
                for event in &events {
                    if let StreamEvent::Watermark(w) = event {
                        registry.register(w.declaration())?;
                    }
                }
                Ok(events)
            }),
        }
    }

    /// Translate all pending sinks in registration order without running them.
    pub fn compile_to_job_graph(
        &self,
        config: impl Into<JobGraphTranslationConfig>,
    ) -> Result<TranslatedJobGraph> {
        JobGraphTranslator::new(config).translate_to_job_graph(self)
    }

    /// Run and drain the pending sinks exactly once. A failed task stops the job.
    pub fn execute(&self) -> Result<JobExecutionResult> {
        let (config, sinks) = {
            let mut execution = self.0.borrow_mut();
            (execution.config, std::mem::take(&mut execution.sinks))
        };
        let sinks_executed = sinks.len();
        let mut records_written = 0;
        for (_, sink) in sinks {
            records_written += sink(config)?;
        }
        Ok(JobExecutionResult {
            sinks_executed,
            records_written,
        })
    }
}

impl JobGraphTranslator {
    pub fn translate_to_job_graph(&self, env: &ExecutionEnvironment) -> Result<TranslatedJobGraph> {
        let roots: Vec<_> = env
            .0
            .borrow()
            .sinks
            .iter()
            .map(|(root, _)| root.clone())
            .collect();
        self.translate(env.execution_mode(), env.parallelism(), &roots)
    }
}

pub struct DataStream<T> {
    env: ExecutionEnvironment,
    plan: Plan<T>,
    transformation: Rc<Transformation>,
}

impl<T: 'static> DataStream<T> {
    /// Translate this stream as the terminal operator, without adding a sink.
    pub fn compile_to_job_graph(
        &self,
        config: impl Into<JobGraphTranslationConfig>,
    ) -> Result<TranslatedJobGraph> {
        JobGraphTranslator::new(config).translate(
            self.env.execution_mode(),
            self.env.parallelism(),
            std::slice::from_ref(&self.transformation),
        )
    }

    /// Configure the current transformation. Forks share their upstream configuration.
    /// These options affect distributed translation only.
    pub fn with_operator_config(self, config: OperatorConfig) -> Self {
        self.transformation.config.replace(config);
        self
    }

    pub fn with_name(self, name: impl Into<String>) -> Self {
        self.transformation.config.borrow_mut().name = Some(name.into());
        self
    }

    pub fn with_parallelism(self, parallelism: u32) -> Self {
        self.transformation.config.borrow_mut().parallelism = Some(parallelism);
        self
    }

    pub fn with_max_parallelism(self, max_parallelism: u32) -> Self {
        self.transformation.config.borrow_mut().max_parallelism = Some(max_parallelism);
        self
    }

    pub fn with_slot_sharing_group(self, group: impl Into<String>) -> Self {
        self.transformation.config.borrow_mut().slot_sharing_group = Some(group.into());
        self
    }

    pub fn with_watermark_strategy(self, strategy: WatermarkStrategy) -> Self {
        self.transformation.config.borrow_mut().watermark_strategy = Some(strategy);
        self
    }

    /// Two consumers of one transformation. The local runner evaluates the
    /// upstream once and keeps the second copy until the other branch runs.
    pub fn fork(self) -> (Self, Self)
    where
        T: Clone,
    {
        let plan = Rc::new(RefCell::new(Some(self.plan)));
        let cached = Rc::new(RefCell::new(None));
        let branch = || {
            let plan = plan.clone();
            let cached = cached.clone();
            Self {
                env: self.env.clone(),
                transformation: self.transformation.clone(),
                plan: Box::new(move |config| {
                    let pending = plan.borrow_mut().take();
                    if let Some(pending) = pending {
                        let result = pending(config);
                        *cached.borrow_mut() = Some(
                            result
                                .as_ref()
                                .cloned()
                                .map_err(|e| RhError::new(e.code(), &e.message)),
                        );
                        result
                    } else {
                        cached
                            .borrow_mut()
                            .take()
                            .ok_or_else(|| invalid("reentrant fork"))?
                    }
                }),
            }
        };
        (branch(), branch())
    }

    pub fn map<U: 'static>(self, mut map: impl FnMut(T) -> U + 'static) -> DataStream<U> {
        self.transform(
            OperatorKind::Map,
            type_name_of_val(&map),
            None,
            move |value| std::iter::once(map(value)),
        )
    }

    pub fn filter(self, mut predicate: impl FnMut(&T) -> bool + 'static) -> Self {
        self.transform(
            OperatorKind::Filter,
            type_name_of_val(&predicate),
            None,
            move |value| predicate(&value).then_some(value),
        )
    }

    pub fn flat_map<U: 'static, Items: IntoIterator<Item = U>>(
        self,
        map: impl FnMut(T) -> Items + 'static,
    ) -> DataStream<U> {
        self.transform(OperatorKind::FlatMap, type_name_of_val(&map), None, map)
    }

    fn transform<U: 'static, Items: IntoIterator<Item = U>>(
        self,
        kind: OperatorKind,
        implementation: &'static str,
        key_selector: Option<KeySelectorMetadata>,
        mut map: impl FnMut(T) -> Items + 'static,
    ) -> DataStream<U> {
        let mut transformation =
            Transformation::new(kind, implementation, vec![self.transformation]);
        transformation.key_selector = key_selector;
        DataStream {
            env: self.env,
            transformation: Rc::new(transformation),
            plan: Box::new(move |config| {
                let mut out = Vec::new();
                for event in (self.plan)(config)? {
                    match event {
                        StreamEvent::Record(value) => {
                            out.extend(map(value).into_iter().map(StreamEvent::Record))
                        }
                        StreamEvent::Watermark(w) => out.push(StreamEvent::Watermark(w)),
                        StreamEvent::ProcessingTime(t) => out.push(StreamEvent::ProcessingTime(t)),
                    }
                }
                Ok(out)
            }),
        }
    }

    pub fn key_by<K>(self, selector: impl FnMut(&T) -> K + 'static) -> KeyedStream<K, T> {
        KeyedStream {
            stream: self,
            metadata: KeySelectorMetadata {
                name: type_name_of_val(&selector).into(),
                key_type: type_name::<K>().into(),
            },
            selector: Box::new(selector),
        }
    }

    pub fn process<Out: 'static>(
        self,
        function: impl OneInputStreamProcessFunction<T, Out> + 'static,
    ) -> DataStream<Out> {
        self.process_with_selector::<(), Out>(None, function)
    }

    fn process_with_selector<K: Eq + Hash + Clone + 'static, Out: 'static>(
        self,
        selector: Option<(KeySelector<T, K>, KeySelectorMetadata)>,
        function: impl OneInputStreamProcessFunction<T, Out> + 'static,
    ) -> DataStream<Out> {
        let mut transformation = Transformation::new(
            OperatorKind::Process,
            type_name_of_val(&function),
            vec![self.transformation],
        );
        let selector = selector.map(|(select, metadata)| {
            transformation.key_selector = Some(metadata);
            select
        });
        let take_function = transformation.inspect(function, |function| {
            Ok(Declarations::process(
                function.uses_states(),
                function.uses_watermarks(),
            ))
        });
        DataStream {
            env: self.env,
            transformation: Rc::new(transformation),
            plan: Box::new(move |config| {
                run_one(
                    (self.plan)(config)?,
                    selector,
                    take_function()?,
                    config.context(),
                )
            }),
        }
    }

    pub fn connect_and_process<Other: 'static, Out: 'static>(
        self,
        other: DataStream<Other>,
        function: impl TwoInputNonBroadcastStreamProcessFunction<T, Other, Out> + 'static,
    ) -> DataStream<Out> {
        let same_env = Rc::ptr_eq(&self.env.0, &other.env.0);
        let mut transformation = Transformation::new(
            OperatorKind::TwoInputProcess,
            type_name_of_val(&function),
            vec![self.transformation, other.transformation],
        );
        let take_function = transformation.inspect(function, move |function| {
            check_connected(same_env)?;
            Ok(Declarations::process(
                function.uses_states(),
                function.uses_watermarks(),
            ))
        });
        DataStream {
            env: self.env,
            transformation: Rc::new(transformation),
            plan: Box::new(move |config| {
                check_connected(same_env)?;
                run_two(
                    (self.plan)(config)?,
                    (other.plan)(config)?,
                    take_function()?,
                    config.context(),
                )
            }),
        }
    }

    pub fn collect_events(self) -> Result<Vec<StreamEvent<T>>> {
        let config = self.env.0.borrow().config;
        (self.plan)(config)
    }

    pub fn collect(self) -> Result<Vec<T>> {
        Ok(records(self.collect_events()?).collect())
    }

    /// Register a local sink. No callbacks run before execute().
    pub fn to_sink(self, sink: impl FnMut(T) + 'static) {
        self.to_sink_with_config(OperatorConfig::default(), sink);
    }

    pub fn to_sink_with_config(self, config: OperatorConfig, mut sink: impl FnMut(T) + 'static) {
        self.register_callback(config, type_name_of_val(&sink), move |record| {
            sink(record);
            Ok(())
        });
    }

    pub fn try_to_sink(self, sink: impl FnMut(T) -> Result<()> + 'static) {
        self.register_callback(OperatorConfig::default(), type_name_of_val(&sink), sink);
    }

    fn register_callback(
        self,
        config: OperatorConfig,
        implementation: &'static str,
        mut sink: impl FnMut(T) -> Result<()> + 'static,
    ) {
        self.register_sink(config, implementation, move |input| {
            let mut count = 0;
            for record in records(input) {
                sink(record)?;
                count += 1;
            }
            Ok(count)
        });
    }

    fn register_sink(
        self,
        config: OperatorConfig,
        implementation: &'static str,
        write: impl FnOnce(Vec<StreamEvent<T>>) -> Result<usize> + 'static,
    ) {
        let sink = Transformation::new(
            OperatorKind::Sink,
            implementation,
            vec![self.transformation],
        );
        sink.config.replace(config);
        let task = Box::new(move |config| write((self.plan)(config)?));
        self.env.0.borrow_mut().sinks.push((Rc::new(sink), task));
    }

    /// Use a flink-connectors Sink V2, flushing and committing the bounded batch.
    pub fn to_connector(self, sink: impl Sink<T> + 'static) {
        self.to_connector_with_config(OperatorConfig::default(), sink);
    }

    pub fn to_connector_with_config(self, config: OperatorConfig, sink: impl Sink<T> + 'static) {
        self.register_sink(config, type_name_of_val(&sink), move |input| {
            let mut writer = sink.create_writer()?;
            let mut count = 0;
            let prepared = (|| {
                for record in records(input) {
                    writer.write(&record, None)?;
                    count += 1;
                }
                writer.flush(true)?;
                writer.prepare_commit()
            })();
            let closed = writer.close();
            let mut requests: Vec<_> = prepared?.into_iter().map(CommitRequest::new).collect();
            closed?;
            if let Some(mut committer) = sink.create_committer()? {
                let result = committer.commit(&mut requests);
                let closed = committer.close();
                result?;
                closed?;
            } else if !requests.is_empty() {
                return Err(invalid("sink prepared committables without a committer"));
            }
            Ok(count)
        });
    }
}

fn check_connected(same_env: bool) -> Result<()> {
    if !same_env {
        return Err(invalid(
            "connected streams must share an execution environment",
        ));
    }
    Ok(())
}

fn records<T>(events: Vec<StreamEvent<T>>) -> impl Iterator<Item = T> {
    events.into_iter().filter_map(|event| match event {
        StreamEvent::Record(value) => Some(value),
        _ => None,
    })
}

pub struct KeyedStream<K, T> {
    stream: DataStream<T>,
    selector: KeySelector<T, K>,
    metadata: KeySelectorMetadata,
}

impl<K: Eq + Hash + Clone + 'static, T: 'static> KeyedStream<K, T> {
    /// Give an anonymous selector a stable deployment name.
    pub fn with_key_selector_name(mut self, name: impl Into<String>) -> Self {
        self.metadata.name = name.into();
        self
    }

    pub fn process<Out: 'static>(
        self,
        function: impl OneInputStreamProcessFunction<T, Out> + 'static,
    ) -> DataStream<Out> {
        self.stream
            .process_with_selector(Some((self.selector, self.metadata)), function)
    }

    /// Emit the running reduction on every record, independently for each key.
    pub fn reduce(mut self, mut reduce: impl FnMut(T, T) -> T + 'static) -> DataStream<T>
    where
        T: Clone,
    {
        let mut values = HashMap::new();
        self.stream.transform(
            OperatorKind::Reduce,
            type_name_of_val(&reduce),
            Some(self.metadata),
            move |value| {
                let key = (self.selector)(&value);
                let next = match values.remove(&key) {
                    Some(previous) => reduce(previous, value),
                    None => value,
                };
                values.insert(key, next.clone());
                std::iter::once(next)
            },
        )
    }
}

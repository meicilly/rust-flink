use super::*;
use std::cell::RefCell;
use std::rc::Rc;
use StreamEvent::{ProcessingTime, Record, Watermark as Mark};
use WatermarkCombiner::{And, Max, Min, Or};

#[test]
fn map_filter_flat_map_and_lazy_sinks() -> Result<()> {
    let env = ExecutionEnvironment::new();
    assert_eq!(env.execution_mode(), RuntimeExecutionMode::Streaming);
    assert!(env.set_parallelism(0).is_err());
    env.set_execution_mode(RuntimeExecutionMode::Batch)
        .set_parallelism(3)?;
    assert_eq!(env.parallelism(), 3);
    let pipeline = || {
        env.from_collection(1..=5)
            .map(|x| x * 2)
            .filter(|x| *x % 4 == 0)
            .flat_map(|x| [x, -x])
    };
    assert_eq!(pipeline().collect()?, [4, -4, 8, -8]);
    let collected = Rc::new(RefCell::new(Vec::new()));
    let first = collected.clone();
    pipeline().to_sink(move |n| first.borrow_mut().push(n));
    let second = collected.clone();
    env.from_collection([100])
        .to_sink(move |n| second.borrow_mut().push(n));
    assert!(collected.borrow().is_empty());
    assert_eq!(
        env.execute()?,
        JobExecutionResult {
            sinks_executed: 2,
            records_written: 5
        }
    );
    assert_eq!(collected.borrow().as_slice(), [4, -4, 8, -8, 100]);
    assert_eq!(env.execute()?.sinks_executed, 0);
    Ok(())
}

#[test]
fn running_reduce_is_per_key_and_preserves_control_events() -> Result<()> {
    let env = ExecutionEnvironment::new();
    let mark = Mark(WatermarkEvent::event_time(5));
    let stream = env.from_events([
        Record(1),
        Record(2),
        mark.clone(),
        Record(3),
        Record(4),
        Record(5),
    ]);
    assert_eq!(
        stream
            .key_by(|n| n % 2)
            .reduce(|a, b| a + b)
            .collect_events()?,
        [Record(1), Record(2), mark, Record(4), Record(6), Record(9)]
    );
    Ok(())
}

struct History {
    total: ValueStateDeclaration<i32>,
    seen: ListStateDeclaration<i32>,
    frequencies: MapStateDeclaration<i32, usize>,
}

type Snapshot = (char, i32, Vec<i32>, Vec<(i32, usize)>);

impl OneInputStreamProcessFunction<(char, i32), Snapshot> for History {
    fn uses_states(&self) -> Vec<StateDeclaration> {
        vec![
            self.total.declaration(),
            (&self.seen).into(),
            (&self.frequencies).into(),
        ]
    }

    fn process_record(
        &mut self,
        (key, n): (char, i32),
        out: &mut Collector<Snapshot>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        assert_eq!(ctx.current_key::<char>()?, &key);
        assert!(ctx.current_key::<String>().is_err());
        let manager = ctx.state_manager();
        let mut total = manager.value_state(&self.total)?;
        if n == 0 {
            total.clear();
        } else {
            total.update(total.value().copied().unwrap_or_default() + n);
        }
        let sum = total.value().copied().unwrap_or_default();

        let mut seen = manager.list_state(&self.seen)?;
        if n == 0 {
            seen.clear();
        } else if seen.get().is_empty() {
            seen.update(vec![n]);
        } else {
            seen.add(n);
        }
        let values = seen.get().to_vec();

        let mut freq = manager.map_state(&self.frequencies)?;
        if n == 0 {
            freq.clear();
        } else {
            let count = freq.get(&n).copied().unwrap_or_default();
            assert_eq!(freq.remove(&n).unwrap_or_default(), count);
            freq.put(n, count + 1);
        }
        let entries = freq.entries().map(|(&k, &v)| (k, v)).collect();
        out.collect((key, sum, values, entries));
        Ok(())
    }
}

#[test]
fn three_state_kinds_are_isolated_across_interleaved_keys() -> Result<()> {
    let history = History {
        total: ValueStateDeclaration::new("total"),
        seen: ListStateDeclaration::new("seen"),
        frequencies: MapStateDeclaration::new("frequencies"),
    };
    assert_eq!(
        history.total.redistribution_mode(),
        RedistributionMode::None
    );
    let list = history
        .seen
        .clone()
        .redistribute_by(RedistributionStrategy::Union);
    assert_eq!(
        list.redistribution_mode(),
        RedistributionMode::Redistributable
    );
    assert_eq!(
        list.declaration().redistribution_strategy,
        Some(RedistributionStrategy::Union)
    );
    let stream = ExecutionEnvironment::new().from_collection([
        ('a', 2),
        ('b', 2),
        ('a', 2),
        ('b', 1),
        ('a', 0),
        ('b', 1),
        ('a', 7),
    ]);
    let result = stream.key_by(|v| v.0).process(history).collect()?;
    assert_eq!(
        result,
        [
            ('a', 2, vec![2], vec![(2, 1)]),
            ('b', 2, vec![2], vec![(2, 1)]),
            ('a', 4, vec![2, 2], vec![(2, 2)]),
            ('b', 3, vec![2, 1], vec![(1, 1), (2, 1)]),
            ('a', 0, vec![], vec![]),
            ('b', 4, vec![2, 1, 1], vec![(1, 2), (2, 1)]),
            ('a', 7, vec![7], vec![(7, 1)]),
        ]
    );
    Ok(())
}

#[test]
fn state_declaration_type_and_name_are_checked() -> Result<()> {
    struct Invalid(bool);
    impl OneInputStreamProcessFunction<(), ()> for Invalid {
        fn uses_states(&self) -> Vec<StateDeclaration> {
            let mut states = vec![ValueStateDeclaration::<String>::new("s").into()];
            if self.0 {
                states.push(ListStateDeclaration::<String>::new("s").into());
            }
            states
        }

        fn process_record(
            &mut self,
            _: (),
            _: &mut Collector<()>,
            ctx: &mut PartitionedContext,
        ) -> Result<()> {
            let manager = ctx.state_manager();
            assert!(manager
                .list_state(&ListStateDeclaration::<i32>::new("absent"))
                .is_err());
            manager.value_state(&ValueStateDeclaration::<u32>::new("s"))?;
            Ok(())
        }
    }
    let env = ExecutionEnvironment::new();
    let err = env
        .from_collection([()])
        .process(Invalid(false))
        .collect()
        .unwrap_err();
    assert_eq!(err.code(), rh_common_error::ErrorCode::State);
    let err = env
        .from_collection([])
        .process(Invalid(true))
        .collect()
        .unwrap_err();
    assert!(err.message.contains("conflicting"));
    Ok(())
}

struct Emit {
    declaration: WatermarkDeclaration<i64>,
    declared: bool,
}

impl OneInputStreamProcessFunction<i64, i64> for Emit {
    fn uses_watermarks(&self) -> Vec<WatermarkSpec> {
        if self.declared {
            vec![(&self.declaration).into()]
        } else {
            vec![]
        }
    }

    fn process_record(
        &mut self,
        n: i64,
        out: &mut Collector<i64>,
        _: &mut PartitionedContext,
    ) -> Result<()> {
        out.collect(n);
        out.emit_watermark(self.declaration.watermark(n))
    }
}

struct Observe;

impl OneInputStreamProcessFunction<i64, i64> for Observe {
    fn process_record(
        &mut self,
        n: i64,
        out: &mut Collector<i64>,
        _: &mut PartitionedContext,
    ) -> Result<()> {
        out.collect(n);
        Ok(())
    }

    fn on_watermark(
        &mut self,
        w: &WatermarkEvent,
        out: &mut Collector<i64>,
        ctx: &NonPartitionedContext,
    ) -> Result<WatermarkHandlingResult> {
        assert_eq!(ctx.current_event_time(), i64::MIN);
        if let WatermarkEvent::Long(mark) = w {
            out.collect(-mark.value);
        }
        Ok(if w.identifier() == "consume" {
            WatermarkHandlingResult::Poll
        } else {
            WatermarkHandlingResult::Peek
        })
    }

    fn end_input(&mut self, out: &mut Collector<i64>, _: &NonPartitionedContext) -> Result<()> {
        out.collect(99);
        Ok(())
    }
}

#[test]
fn declarations_propagate_in_order_and_callbacks_control_forwarding() -> Result<()> {
    let env = ExecutionEnvironment::new();
    let d = WatermarkDeclaration::<i64>::new("progress", Max);
    let result = env
        .from_collection([1, 2])
        .process(Emit {
            declaration: d.clone(),
            declared: true,
        })
        .map(|v| v + 10)
        .filter(|v| *v > 11)
        .process(Observe)
        .collect_events()?;
    assert_eq!(
        result,
        [
            Record(-1),
            StreamEvent::watermark(d.watermark(1)),
            Record(12),
            Record(-2),
            StreamEvent::watermark(d.watermark(2)),
            Record(99),
        ]
    );
    assert!(env
        .from_collection([1])
        .process(Emit {
            declaration: d,
            declared: false
        })
        .collect()
        .is_err());
    let ignored = WatermarkDeclaration::<i64>::new("ignored", Min)
        .with_handling_strategy(HandlingStrategy::Ignore);
    let consumed = WatermarkDeclaration::<i64>::new("consume", Min);
    let result = env
        .from_events([
            StreamEvent::watermark(ignored.watermark(2)),
            StreamEvent::watermark(consumed.watermark(3)),
        ])
        .process(Observe)
        .collect_events()?;
    assert_eq!(result, [Record(-2), Record(-3), Record(99)]);
    Ok(())
}

#[test]
fn conflicting_and_invalid_watermark_policies_are_rejected() {
    let env = ExecutionEnvironment::new();
    let invalid_bool = WatermarkDeclaration::<bool>::new("flag", Min);
    assert!(env
        .from_events::<()>([StreamEvent::watermark(invalid_bool.watermark(false))])
        .collect()
        .is_err());
    let a = WatermarkDeclaration::<i64>::new("one", Min);
    let b = WatermarkDeclaration::<i64>::new("one", Max);
    assert!(env
        .from_events::<()>([
            StreamEvent::watermark(a.watermark(1)),
            StreamEvent::watermark(b.watermark(1))
        ])
        .collect()
        .is_err());
}

struct Timed;
impl OneInputStreamProcessFunction<char, String> for Timed {
    fn uses_states(&self) -> Vec<StateDeclaration> {
        vec![ValueStateDeclaration::<usize>::new("calls").into()]
    }

    fn open(&mut self, ctx: &NonPartitionedContext) -> Result<()> {
        assert_eq!(ctx.parallelism, 2);
        assert_eq!(ctx.execution_mode, RuntimeExecutionMode::Batch);
        Ok(())
    }

    fn process_record(
        &mut self,
        c: char,
        out: &mut Collector<String>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        let mut calls = ctx
            .state_manager()
            .value_state(&ValueStateDeclaration::new("calls"))?;
        let next = calls.value().copied().unwrap_or(0_usize) + 1;
        calls.update(next);
        let processing = ctx.processing_time_manager();
        processing.register_timer(8);
        assert!(!processing.register_timer(8));
        processing.register_timer(7);
        assert!(processing.delete_timer(7));
        let event = ctx.event_time_manager();
        event.register_timer(20);
        event.register_timer(10);
        if c == 'b' {
            event.delete_timer(10);
        }
        out.collect(c.to_string());
        Ok(())
    }

    fn on_processing_timer(
        &mut self,
        t: i64,
        out: &mut Collector<String>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        let key = *ctx.current_key::<char>()?;
        let calls = ctx
            .state_manager()
            .value_state(&ValueStateDeclaration::<usize>::new("calls"))?;
        out.collect(format!("p{t}{key}={}", calls.value().unwrap()));
        Ok(())
    }

    fn on_event_timer(
        &mut self,
        t: i64,
        out: &mut Collector<String>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        assert!(ctx.event_time_manager().current_time() >= t);
        out.collect(format!("e{t}{}", ctx.current_key::<char>()?));
        Ok(())
    }

    fn on_watermark(
        &mut self,
        _: &WatermarkEvent,
        out: &mut Collector<String>,
        ctx: &NonPartitionedContext,
    ) -> Result<WatermarkHandlingResult> {
        out.collect(format!("wm{}", ctx.current_event_time()));
        Ok(WatermarkHandlingResult::Peek)
    }
}

#[test]
fn timers_reenter_the_owning_key_and_drain_in_time_order() -> Result<()> {
    let env = ExecutionEnvironment::new();
    env.set_execution_mode(RuntimeExecutionMode::Batch)
        .set_parallelism(2)?;
    let result = env
        .from_events([
            Record('b'),
            Record('a'),
            Record('b'),
            ProcessingTime(9),
            Mark(WatermarkEvent::event_time(15)),
        ])
        .key_by(|c| *c)
        .process(Timed)
        .collect()?;
    assert_eq!(
        result,
        ["b", "a", "b", "p8b=2", "p8a=1", "e10a", "wm15", "e20b", "e20a"]
    );
    Ok(())
}

struct Merge;

impl TwoInputNonBroadcastStreamProcessFunction<i32, &'static str, String> for Merge {
    fn process_record_from_first_input(
        &mut self,
        n: i32,
        out: &mut Collector<String>,
        _: &mut PartitionedContext,
    ) -> Result<()> {
        out.collect(format!("left {n}"));
        Ok(())
    }

    fn process_record_from_second_input(
        &mut self,
        text: &'static str,
        out: &mut Collector<String>,
        _: &mut PartitionedContext,
    ) -> Result<()> {
        out.collect(format!("right {text}"));
        Ok(())
    }

    fn end_first_input(
        &mut self,
        out: &mut Collector<String>,
        _: &NonPartitionedContext,
    ) -> Result<()> {
        out.collect("left end".into());
        Ok(())
    }

    fn end_second_input(
        &mut self,
        out: &mut Collector<String>,
        _: &NonPartitionedContext,
    ) -> Result<()> {
        out.collect("right end".into());
        Ok(())
    }
}

#[test]
fn dual_inputs_alternate_and_end_independently() -> Result<()> {
    let env = ExecutionEnvironment::new();
    let result = env
        .from_collection([1, 2, 3])
        .connect_and_process(env.from_collection(["x"]), Merge)
        .collect()?;
    assert_eq!(
        result,
        [
            "left 1",
            "right x",
            "left 2",
            "right end",
            "left 3",
            "left end"
        ]
    );
    assert!(env
        .from_collection([1])
        .connect_and_process(ExecutionEnvironment::new().from_collection(["x"]), Merge)
        .collect()
        .is_err());
    Ok(())
}

#[test]
fn two_channels_combine_latest_values_and_suppress_duplicates() -> Result<()> {
    let env = ExecutionEnvironment::new();
    let low = WatermarkDeclaration::<i64>::new("low", Min).with_wait_for_all_channels(true);
    let high = WatermarkDeclaration::<i64>::new("high", Max);
    let all = WatermarkDeclaration::<bool>::new("all", And).with_wait_for_all_channels(true);
    let any = WatermarkDeclaration::<bool>::new("any", Or).with_wait_for_all_channels(true);
    let left = env.from_events([
        StreamEvent::watermark(low.watermark(7)),
        StreamEvent::watermark(low.watermark(9)),
        StreamEvent::watermark(high.watermark(4)),
        StreamEvent::watermark(all.watermark(true)),
        StreamEvent::watermark(any.watermark(false)),
    ]);
    let right = env.from_events([
        StreamEvent::watermark(low.watermark(5)),
        StreamEvent::watermark(low.watermark(8)),
        StreamEvent::watermark(high.watermark(6)),
        StreamEvent::watermark(all.watermark(false)),
        StreamEvent::watermark(any.watermark(true)),
    ]);
    let result = left.connect_and_process(right, Merge).collect_events()?;
    assert_eq!(
        result,
        [
            StreamEvent::watermark(low.watermark(5)),
            StreamEvent::watermark(low.watermark(8)),
            StreamEvent::watermark(high.watermark(4)),
            StreamEvent::watermark(high.watermark(6)),
            StreamEvent::watermark(all.watermark(false)),
            StreamEvent::watermark(any.watermark(true)),
            Record("left end".to_string()),
            Record("right end".to_string()),
        ]
    );
    Ok(())
}

#[test]
fn aligned_watermark_blocks_the_early_channel_until_its_peer_arrives() -> Result<()> {
    let env = ExecutionEnvironment::new();
    let sync = WatermarkDeclaration::<i64>::new("sync", Min).with_alignment(true);
    assert!(sync.wait_for_all_channels);
    let left = || env.from_events([StreamEvent::watermark(sync.watermark(1)), Record(2)]);
    let right = env.from_events([
        Record("a"),
        Record("b"),
        StreamEvent::watermark(sync.watermark(1)),
    ]);
    let result = left().connect_and_process(right, Merge).collect_events()?;
    assert_eq!(
        result,
        [
            Record("right a".into()),
            Record("right b".into()),
            StreamEvent::watermark(sync.watermark(1)),
            Record("left 2".into()),
            Record("right end".into()),
            Record("left end".into()),
        ]
    );
    let mismatch = env.from_events([StreamEvent::watermark(sync.watermark(9))]);
    assert!(left()
        .connect_and_process(mismatch, Merge)
        .collect()
        .is_err());
    assert!(left()
        .connect_and_process(env.from_collection([]), Merge)
        .collect()
        .is_err());
    Ok(())
}

#[test]
fn sink_error_stops_execution_and_is_not_replayed() -> Result<()> {
    let env = ExecutionEnvironment::new();
    env.from_collection([1])
        .try_to_sink(|_| Err(invalid("sink rejected row")));
    env.from_collection([2])
        .to_sink(|_| panic!("later sinks must not run"));
    assert_eq!(env.execute().unwrap_err().message, "sink rejected row");
    assert_eq!(env.execute()?.sinks_executed, 0);
    Ok(())
}

#[test]
fn consumed_watermark_does_not_reappear_when_the_other_input_advances() -> Result<()> {
    struct ConsumeFirst;
    impl TwoInputNonBroadcastStreamProcessFunction<(), (), i64> for ConsumeFirst {
        fn process_record_from_first_input(
            &mut self,
            _: (),
            _: &mut Collector<i64>,
            ctx: &mut PartitionedContext,
        ) -> Result<()> {
            ctx.event_time_manager().register_timer(4);
            Ok(())
        }
        fn process_record_from_second_input(
            &mut self,
            _: (),
            _: &mut Collector<i64>,
            _: &mut PartitionedContext,
        ) -> Result<()> {
            Ok(())
        }
        fn on_watermark_from_first_input(
            &mut self,
            _: &WatermarkEvent,
            _: &mut Collector<i64>,
            _: &NonPartitionedContext,
        ) -> Result<WatermarkHandlingResult> {
            Ok(WatermarkHandlingResult::Poll)
        }
        fn on_event_timer(
            &mut self,
            time: i64,
            out: &mut Collector<i64>,
            _: &mut PartitionedContext,
        ) -> Result<()> {
            out.collect(time);
            Ok(())
        }
        fn on_watermark_from_second_input(
            &mut self,
            _: &WatermarkEvent,
            out: &mut Collector<i64>,
            ctx: &NonPartitionedContext,
        ) -> Result<WatermarkHandlingResult> {
            out.collect(ctx.current_event_time());
            Ok(WatermarkHandlingResult::Peek)
        }
    }
    let env = ExecutionEnvironment::new();
    let left = env.from_events([Record(()), Mark(WatermarkEvent::event_time(5))]);
    let right = env.from_events([Record(()), Mark(WatermarkEvent::event_time(7))]);
    let events = left
        .connect_and_process(right, ConsumeFirst)
        .collect_events()?;
    assert_eq!(events, [Record(4), Record(5)]);
    Ok(())
}

#[test]
fn timer_callback_can_cancel_a_due_timer_and_reschedule_for_next_advance() -> Result<()> {
    struct Reschedule;
    impl OneInputStreamProcessFunction<(), i64> for Reschedule {
        fn process_record(
            &mut self,
            _: (),
            _: &mut Collector<i64>,
            ctx: &mut PartitionedContext,
        ) -> Result<()> {
            ctx.event_time_manager().register_timer(5);
            ctx.event_time_manager().register_timer(6);
            Ok(())
        }
        fn on_event_timer(
            &mut self,
            t: i64,
            out: &mut Collector<i64>,
            ctx: &mut PartitionedContext,
        ) -> Result<()> {
            assert_eq!(t, 5);
            let manager = ctx.event_time_manager();
            if manager.current_time() == 10 {
                assert!(manager.delete_timer(6));
                assert!(manager.register_timer(5));
            }
            out.collect(manager.current_time());
            Ok(())
        }
    }
    let stream = ExecutionEnvironment::new().from_events([
        Record(()),
        Mark(WatermarkEvent::event_time(10)),
        Mark(WatermarkEvent::event_time(15)),
    ]);
    assert_eq!(stream.process(Reschedule).collect()?, [10, 15]);
    Ok(())
}

#[test]
fn connector_sink_flushes_and_commits_a_bounded_batch() -> Result<()> {
    use flink_connectors::{CommitRequest, CommitStatus, Committer, Sink, SinkWriter};

    #[derive(Clone, Default)]
    struct Local(Rc<RefCell<Vec<i32>>>);
    impl Sink<i32> for Local {
        type Committable = Vec<i32>;
        type Writer = Writer;
        type Committer = Self;
        fn create_writer(&self) -> Result<Writer> {
            Ok(Writer::default())
        }
        fn create_committer(&self) -> Result<Option<Self>> {
            Ok(Some(self.clone()))
        }
    }
    #[derive(Default)]
    struct Writer {
        pending: Vec<i32>,
        flushed: bool,
    }
    impl SinkWriter<i32> for Writer {
        type Committable = Vec<i32>;
        fn write(&mut self, element: &i32, _: Option<i64>) -> Result<()> {
            self.pending.push(*element);
            Ok(())
        }
        fn flush(&mut self, end_of_input: bool) -> Result<()> {
            self.flushed = end_of_input;
            Ok(())
        }
        fn prepare_commit(&mut self) -> Result<Vec<Vec<i32>>> {
            assert!(self.flushed);
            Ok(vec![std::mem::take(&mut self.pending)])
        }
        fn close(&mut self) -> Result<()> {
            assert!(self.pending.is_empty());
            Ok(())
        }
    }
    impl Committer<Vec<i32>> for Local {
        fn commit(&mut self, batch: &mut [CommitRequest<Vec<i32>>]) -> Result<()> {
            for request in batch {
                self.0.borrow_mut().append(&mut request.committable);
                request.status = CommitStatus::Committed;
            }
            Ok(())
        }
    }

    let env = ExecutionEnvironment::new();
    let sink = Local::default();
    env.from_collection([2, 4, 6]).to_connector(sink.clone());
    assert!(sink.0.borrow().is_empty());
    assert_eq!(env.execute()?.records_written, 3);
    assert_eq!(*sink.0.borrow(), [2, 4, 6]);
    Ok(())
}

mod translation {
    use super::*;
    use flink_core::{KeyGroupRangeAssignment as Groups, OperatorID, StreamRecord, SubtaskIndex};
    use flink_runtime_control::{
        DefaultExecutionGraphBuilder,
        DistributionPattern::{AllToAll, Pointwise},
        JobGraph, JobStatus, LocalExecutionScheduler, ResultPartitionType,
    };
    use flink_state::{OperatorStates, OperatorSubtaskState};
    use flink_streaming_runtime::{
        DefaultKeyedProcessOperator, KeyedProcessFunction, OneInputStreamOperator, ProcessContext,
        StreamElement, StreamOperator, TimestampedCollector,
    };
    use serde_json::{json, Value};
    use std::{
        cell::Cell,
        sync::{mpsc, Arc},
    };

    fn round_trip(plan: &TranslatedJobGraph) -> Result<TranslatedJobGraph> {
        let native = serde_json::to_value(&plan.job_graph).unwrap();
        let graph: JobGraph = serde_json::from_value(native.clone()).unwrap();
        assert_eq!(serde_json::to_value(&graph).unwrap(), native);
        DefaultExecutionGraphBuilder::build(&graph)?;
        let bytes = serde_json::to_vec(plan).unwrap();
        let restored: TranslatedJobGraph = serde_json::from_slice(&bytes).unwrap();
        restored.validate()?;
        assert_eq!(serde_json::to_vec(&restored).unwrap(), bytes);
        Ok(restored)
    }

    #[test]
    fn linear_job_round_trips_and_compilation_preserves_lazy_sinks() -> Result<()> {
        let env = ExecutionEnvironment::new();
        let values = Rc::new(RefCell::new(Vec::new()));
        let output = values.clone();
        let stream = env
            .from_collection([1_i64, 2, 3])
            .map(|n| n + 1)
            .with_name("increment")
            .filter(|&n| n > 2)
            .flat_map(|n| [n, n * 2])
            .process(Observe);
        assert_eq!(
            stream
                .compile_to_job_graph("preview")?
                .job_graph
                .vertices
                .len(),
            5
        );
        stream.to_sink_with_config(
            OperatorConfig {
                name: Some("output".into()),
                slot_sharing_group: Some("writers".into()),
                ..Default::default()
            },
            move |n| output.borrow_mut().push(n),
        );
        // Compilation takes a snapshot of the current environment.
        env.set_parallelism(3)?;
        let config = JobGraphTranslationConfig::new("线性作业");
        let plan = round_trip(&env.compile_to_job_graph(config.clone())?)?;
        let again = JobGraphTranslator::new(config).translate_to_job_graph(&env)?;
        assert_eq!(plan.to_submission_json()?, again.to_submission_json()?);
        assert!(values.borrow().is_empty());
        let vertices = &plan.job_graph.vertices;
        let kinds: Vec<_> = vertices
            .iter()
            .map(|v| plan.vertices[&v.id].operators[0].kind)
            .collect();
        use OperatorKind::*;
        assert_eq!(kinds, [Source, Map, Filter, FlatMap, Process, Sink]);
        assert_eq!(vertices[1].name, "increment");
        assert!(vertices.iter().all(|v| v.parallelism == 3));
        for pair in vertices.windows(2) {
            let edge = &pair[1].inputs[0];
            assert_eq!(edge.source, pair[0].results[0].id);
            assert_eq!(edge.distribution_pattern, Pointwise);
            assert!(edge.is_forward && !edge.is_broadcast);
            assert_eq!(edge.type_number, 0);
        }
        let wire: Value = serde_json::from_str(&plan.to_submission_json()?).unwrap();
        assert_eq!(wire["schema_version"], 1);
        assert_eq!(wire["vertices"][0]["values"], json!([1, 2, 3]));
        assert_eq!(wire["vertices"][5]["slot_sharing_group"], "writers");
        assert_eq!(
            wire["edges"][0],
            json!({
                "source": vertices[0].id, "target": vertices[1].id,
                "data_set_id": vertices[0].results[0].id,
                "distribution_pattern":"POINTWISE", "result_type":"PIPELINED_BOUNDED",
                "type_number":0, "is_forward":true, "is_broadcast":false,
            })
        );
        assert_eq!(env.execute()?.records_written, 5);
        assert_eq!(*values.borrow(), [3, 6, 4, 8, 99]);
        assert!(env.compile_to_job_graph("drained").is_err());
        Ok(())
    }

    #[test]
    fn branch_join_and_two_sinks_preserve_ports_and_shared_producers() -> Result<()> {
        let env = ExecutionEnvironment::new();
        env.set_execution_mode(RuntimeExecutionMode::Batch);
        let visits = Rc::new(Cell::new(0));
        let count = visits.clone();
        let (left, right) = env
            .from_collection([1, 2])
            .map(move |n| {
                count.set(count.get() + 1);
                n
            })
            .fork();
        let joined = left
            .filter(|&n| n > 1)
            .connect_and_process(right.map(|_| "a").with_parallelism(2), Merge);
        let (a, b) = joined.fork();
        a.to_sink(drop);
        b.try_to_sink(|_| Ok(()));
        let plan = round_trip(&env.compile_to_job_graph(JobGraphTranslationConfig {
            operator_chaining: true,
            ..Default::default()
        })?)?;
        let v = &plan.job_graph.vertices;
        assert_eq!(v.len(), 7);
        assert_eq!(v[1].results.len(), 2);
        assert_eq!(v[4].results.len(), 2);
        assert_eq!(v[4].name, "TwoInputProcess");
        assert_eq!(v[4].inputs[0].type_number, 1);
        assert_eq!(v[4].inputs[1].type_number, 2);
        assert_eq!(v[4].inputs[0].source, v[2].results[0].id);
        assert_eq!(v[4].inputs[1].source, v[3].results[0].id);
        assert_eq!(v[4].inputs[0].distribution_pattern, Pointwise);
        assert_eq!(v[4].inputs[1].distribution_pattern, AllToAll);
        assert_eq!(
            plan.partitioners[&v[4].inputs[1].source],
            StreamPartitioner::Rebalance
        );
        assert!(v
            .iter()
            .flat_map(|v| &v.results)
            .all(|d| d.result_type == ResultPartitionType::Blocking));
        assert_eq!(visits.get(), 0);
        assert_eq!(env.execute()?.records_written, 10);
        assert_eq!(visits.get(), 2);
        Ok(())
    }

    #[test]
    fn chaining_preserves_ids_and_stops_at_slot_group_and_key_by() -> Result<()> {
        let env = ExecutionEnvironment::new();
        env.set_parallelism(2)?;
        let stream = env
            .from_collection([1, 2, 3])
            .map(|n| n)
            .filter(|_| true)
            .map(|n| n * 2)
            .with_slot_sharing_group("stateful")
            .key_by(|n| n % 2)
            .with_key_selector_name("parity")
            .reduce(|a, b| a + b);
        let standalone = stream.compile_to_job_graph("standalone")?;
        let chained = round_trip(&stream.compile_to_job_graph(JobGraphTranslationConfig {
            operator_chaining: true,
            ..Default::default()
        })?)?;
        let ids = |plan: &TranslatedJobGraph| {
            plan.job_graph
                .vertices
                .iter()
                .flat_map(|v| v.operator_ids.iter().copied())
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&standalone), ids(&chained));
        let v = &chained.job_graph.vertices;
        assert_eq!(v.len(), 4);
        assert_eq!(v[1].name, "Map -> Filter");
        assert_eq!(v[1].operator_ids.len(), 2);
        assert_eq!(chained.vertices[&v[3].id].slot_sharing_group, "stateful");
        assert_eq!(v[3].inputs[0].distribution_pattern, AllToAll);
        assert!(!v[3].inputs[0].is_forward);
        assert_eq!(
            chained.vertices[&v[3].id].operators[0].states[0].name,
            "_op_state"
        );
        assert_eq!(stream.collect()?, [2, 6, 12]);
        Ok(())
    }

    #[test]
    fn keyed_process_carries_state_and_selector_declarations() -> Result<()> {
        let stream = ExecutionEnvironment::new()
            .from_collection([('a', 1)])
            .key_by(|item| item.0)
            .with_key_selector_name("account")
            .process(History {
                total: ValueStateDeclaration::new("total"),
                seen: ListStateDeclaration::new("seen")
                    .redistribute_by(RedistributionStrategy::Union),
                frequencies: MapStateDeclaration::new("frequencies"),
            })
            .with_parallelism(4)
            .with_max_parallelism(64);
        let plan = round_trip(&stream.compile_to_job_graph("state")?)?;
        let vertex = &plan.job_graph.vertices[1];
        let op = &plan.vertices[&vertex.id].operators[0];
        assert_eq!(op.kind, OperatorKind::Process);
        assert_eq!(op.states.len(), 3);
        assert_eq!(
            op.states[1].redistribution_strategy,
            Some(RedistributionStrategy::Union)
        );
        assert_eq!(
            plan.partitioners[&vertex.inputs[0].source],
            StreamPartitioner::KeyBy {
                selector: KeySelectorMetadata {
                    name: "account".into(),
                    key_type: "char".into()
                },
                parallelism: 4,
                max_parallelism: 64,
            }
        );
        assert_eq!(stream.collect()?.len(), 1);
        Ok(())
    }

    #[test]
    fn rejects_invalid_parallelism_and_configuration_before_execution() {
        let env = ExecutionEnvironment::new();
        let source = || env.from_collection([1_i32]);
        for p in [0, 32769, u32::MAX] {
            assert!(source()
                .with_parallelism(p)
                .compile_to_job_graph("bad")
                .is_err());
        }
        assert!(source()
            .with_parallelism(4)
            .with_max_parallelism(3)
            .compile_to_job_graph("bad")
            .is_err());
        assert!(source()
            .with_slot_sharing_group(" ")
            .compile_to_job_graph("bad")
            .is_err());
        assert!(source().compile_to_job_graph("").is_err());
        assert!(source()
            .compile_to_job_graph(JobGraphTranslationConfig {
                checkpoint: Some(CheckpointConfig::new(0)),
                ..Default::default()
            })
            .is_err());
        assert!(source()
            .connect_and_process(ExecutionEnvironment::new().from_collection(["x"]), Merge)
            .compile_to_job_graph("mixed")
            .is_err());
        let repeated_id = OperatorConfig {
            id: Some(OperatorID::new()),
            ..Default::default()
        };
        assert!(source()
            .with_operator_config(repeated_id.clone())
            .map(|x| x)
            .with_operator_config(repeated_id)
            .compile_to_job_graph("collision")
            .is_err());
        env.set_parallelism(usize::MAX).unwrap();
        assert!(source().compile_to_job_graph("overflow").is_err());
    }

    #[test]
    fn rejects_corrupt_topology_and_inconsistent_partitioner_metadata() -> Result<()> {
        let plan = ExecutionEnvironment::new()
            .from_collection([1])
            .map(|x| x)
            .filter(|_| true)
            .compile_to_job_graph("check")?;
        let corrupt = |change: fn(&mut JobGraph)| {
            let mut bad = plan.clone();
            change(&mut bad.job_graph);
            bad.validate().unwrap_err()
        };
        let cycle = corrupt(|g| g.vertices[1].inputs[0].source = g.vertices[1].results[0].id);
        assert!(cycle.message.contains("cycle"));
        corrupt(|g| g.vertices[2].id = g.vertices[1].id);
        corrupt(|g| g.vertices[0].parallelism = 0);
        corrupt(|g| g.vertices[1].inputs[0].source = flink_core::IntermediateDataSetID::new());
        corrupt(|g| g.vertices[1].inputs[0].target = g.vertices[0].id);
        let mut bad = plan.clone();
        *bad.partitioners.values_mut().next().unwrap() = StreamPartitioner::Rebalance;
        assert!(bad.to_submission_json().is_err());
        Ok(())
    }

    #[test]
    fn compiled_watermarks_pause_fast_partitions_until_the_group_advances() -> Result<()> {
        use flink_core::{Watermark as Time, WatermarkStatus};
        use flink_streaming_runtime::{
            WatermarkAlignmentController, WatermarkAlignmentCoordinator, WatermarkEvent as Event,
        };
        let barrier = WatermarkDeclaration::<i64>::new("cut", Min).with_alignment(true);
        let strategy = WatermarkStrategy {
            out_of_orderness_ms: 4,
            idle_timeout_ms: Some(2000),
            alignment: Some(WatermarkAlignment {
                watermark_group: "orders".into(),
                max_allowed_watermark_drift_ms: 5,
                update_interval_ms: 100,
            }),
        };
        let plan = ExecutionEnvironment::new()
            .from_events([
                Record(1_i64),
                StreamEvent::watermark(barrier.watermark(7)),
                StreamEvent::watermark(barrier.watermark(8)),
            ])
            .with_parallelism(3)
            .with_watermark_strategy(strategy.clone())
            .process(Emit {
                declaration: barrier.clone(),
                declared: true,
            })
            .compile_to_job_graph("watermarks")?;
        let plan = round_trip(&plan)?;
        let source = &plan.job_graph.vertices[0];
        let op = &plan.vertices[&source.id].operators[0];
        assert_eq!(op.watermarks.len(), 2);
        assert!(op
            .watermarks
            .contains(&WatermarkDeclaration::event_time().into()));
        assert!(op.watermarks.contains(&(&barrier).into()));
        let process = &plan.vertices[&plan.job_graph.vertices[1].id].operators[0];
        assert_eq!(process.watermarks, [WatermarkSpec::Long(barrier)]);
        let compiled = op.watermark_strategy.as_ref().unwrap();
        assert_eq!(compiled, &strategy);
        let params = compiled.alignment.as_ref().unwrap().params()?;
        let mut coordinator = WatermarkAlignmentCoordinator::new();
        let mut readers = Vec::new();
        for subtask in 0..source.parallelism {
            let id = format!("{}/{subtask}", source.id);
            coordinator.register(&params, &id);
            let mut reader = WatermarkAlignmentController::new(params.clone());
            reader.register_split("split");
            readers.push((id, reader));
        }
        let mut report = |i: usize, event| -> Result<(i64, Vec<bool>)> {
            let (id, reader) = &mut readers[i];
            reader.on_split_event("split", event)?;
            coordinator.report_watermark(&params, id, reader.current_report().unwrap())?;
            let limit = coordinator.alignment_event(&params).unwrap();
            for (_, reader) in &mut readers {
                reader.handle_event(&limit);
            }
            Ok((
                limit.max_watermark.0,
                readers
                    .iter()
                    .map(|(_, r)| r.can_consume("split"))
                    .collect(),
            ))
        };
        let mark = |t| Event::Watermark(Time(compiled.watermark_for_max_timestamp(t)));
        report(0, mark(105))?;
        report(1, mark(95))?;
        assert_eq!(report(2, mark(75))?, (75, vec![false, false, true]));
        assert_eq!(report(2, mark(93))?, (93, vec![false, true, true]));
        assert_eq!(report(2, Event::Status(WatermarkStatus::Idle))?.0, 95);
        assert_eq!(report(1, mark(100))?, (100, vec![true, true, true]));
        assert_eq!(report(1, mark(90))?.0, 100);
        assert_eq!(coordinator.min_active_watermark("orders"), Some(Time(95)));
        Ok(())
    }

    #[test]
    fn invalid_watermark_strategy_and_conflicting_declarations_fail_translation() {
        let env = ExecutionEnvironment::new();
        let mark = WatermarkDeclaration::<i64>::new("shared", Min);
        let stream = env
            .from_events([StreamEvent::watermark(mark.watermark(3))])
            .process(Emit {
                declaration: WatermarkDeclaration::new("shared", Max),
                declared: true,
            });
        assert!(stream.compile_to_job_graph("conflict").is_err());
        let strategy = WatermarkStrategy {
            alignment: Some(WatermarkAlignment {
                watermark_group: "group".into(),
                max_allowed_watermark_drift_ms: 5,
                update_interval_ms: 0,
            }),
            ..Default::default()
        };
        assert!(env
            .from_collection([1])
            .with_watermark_strategy(strategy)
            .compile_to_job_graph("bad interval")
            .is_err());
    }

    fn account(id: &i32) -> i32 {
        id % 7
    }

    // Both implementations emit the unique record ID and the running count
    // for its account. The serial V2 run is the oracle for the recovery test.
    type Receipt = (i32, i32);
    struct CountByAccount;

    impl OneInputStreamProcessFunction<i32, Receipt> for CountByAccount {
        fn uses_states(&self) -> Vec<StateDeclaration> {
            vec![ValueStateDeclaration::<i32>::new("count").into()]
        }

        fn process_record(
            &mut self,
            id: i32,
            out: &mut Collector<Receipt>,
            ctx: &mut PartitionedContext,
        ) -> Result<()> {
            let mut state = ctx
                .state_manager()
                .value_state(&ValueStateDeclaration::<i32>::new("count"))?;
            let count = state.value().copied().unwrap_or_default() + 1;
            state.update(count);
            out.collect((id, count));
            Ok(())
        }
    }

    impl KeyedProcessFunction<i32, i32> for CountByAccount {
        type State = i32;
        type Output = Receipt;
        fn process_element(
            &mut self,
            id: i32,
            ctx: &mut ProcessContext<i32, i32>,
            out: &mut TimestampedCollector<Receipt>,
        ) -> Result<()> {
            let count = ctx.value().copied().unwrap_or_default() + 1;
            ctx.update(count);
            out.collect((id, count))
        }
    }

    fn counters(env: &ExecutionEnvironment) -> DataStream<Receipt> {
        env.from_collection(0..70)
            .with_parallelism(2)
            .key_by(account)
            .process(CountByAccount)
            .with_parallelism(3)
            .with_max_parallelism(16)
    }

    #[test]
    fn runtime_scheduler_routes_two_sources_by_key_to_three_subtasks() -> Result<()> {
        let env = ExecutionEnvironment::new();
        env.set_parallelism(3)?;
        counters(&env).to_sink(drop);
        let plan = round_trip(&env.compile_to_job_graph("routes")?)?;
        let vertices = &plan.job_graph.vertices;
        let (source, keyed, sink) = (&vertices[0], &vertices[1], &vertices[2]);
        let edge = &keyed.inputs[0];
        let partitioner = &plan.partitioners[&edge.source];
        assert_eq!(edge.distribution_pattern, AllToAll);
        assert_eq!(sink.inputs[0].distribution_pattern, Pointwise);
        assert!(plan.partitioners[&sink.inputs[0].source]
            .partition_for_key(&1)
            .is_err());
        // Java-compatible hashes for 1, 2, 3 map to groups 6, 15, 1.
        assert_eq!(partitioner.partition_for_key(&1)?, 1);
        assert_eq!(partitioner.partition_for_key(&2)?, 2);
        assert_eq!(partitioner.partition_for_key(&3)?, 0);
        let mut scheduler = LocalExecutionScheduler::new(&plan.job_graph)?;
        let values = plan.vertices[&source.id].operators[0]
            .source_values
            .clone()
            .unwrap();
        scheduler.add_source(source.id, move |ctx| {
            Ok(values
                .iter()
                .skip(ctx.subtask_index as usize)
                .step_by(ctx.parallelism as usize)
                .map(|&id| StreamElement::Record(StreamRecord::new(id as i32)))
                .collect::<Vec<_>>())
        })?;
        scheduler.key_by(edge.source, edge.target, account)?;
        scheduler.add_operator(keyed.id, |ctx| {
            assert_eq!(ctx.input_channels.len(), 2);
            DefaultKeyedProcessOperator::new(
                ctx.operator_ids[0],
                ctx.max_parallelism,
                ctx.key_group_range,
                account,
                CountByAccount,
            )
        })?;
        let (tx, rx) = mpsc::channel();
        scheduler.add_sink(sink.id, move |ctx| {
            let (tx, subtask) = (tx.clone(), ctx.subtask_index);
            Ok(move |row: StreamRecord<Receipt>| {
                tx.send((subtask, row.value)).unwrap();
                Ok(())
            })
        })?;
        assert_eq!(scheduler.run()?, JobStatus::Finished);
        let mut seen = Vec::new();
        let mut counts = [0; 7];
        for (subtask, (id, count)) in rx.try_iter() {
            let key = account(&id);
            assert_eq!(subtask, partitioner.partition_for_key(&key)?);
            counts[key as usize] += 1;
            assert_eq!(count, counts[key as usize]);
            seen.push(id);
        }
        seen.sort_unstable();
        assert_eq!(seen, (0..70).collect::<Vec<_>>());
        Ok(())
    }

    type Worker = DefaultKeyedProcessOperator<i32, i32, CountByAccount>;

    fn start_workers(
        plan: &TranslatedJobGraph,
        restored: Option<&OperatorStates>,
    ) -> Result<Vec<Worker>> {
        let target = &plan.job_graph.vertices[1];
        let operator = target.operator_ids[0];
        let max = target.max_parallelism.unwrap() as i32;
        (0..target.parallelism)
            .map(|index| {
                let range = Groups::compute_key_group_range_for_operator_index(
                    max,
                    target.parallelism as i32,
                    index as i32,
                )?;
                let mut worker = Worker::new(operator, max, range, account, CountByAccount)?;
                worker.initialize_state(
                    restored.map(|states| states[&operator][&SubtaskIndex(index)].clone()),
                )?;
                worker.open()?;
                Ok(worker)
            })
            .collect()
    }

    // One worker thread per simulated TaskManager. Each epoch drains all
    // input channels before snapshotting, as at an aligned checkpoint.
    fn dispatch(
        workers: &mut [Worker],
        partitioner: &StreamPartitioner,
        ids: &[i32],
    ) -> Result<Vec<Receipt>> {
        let mut queues = vec![Vec::new(); workers.len()];
        for &id in ids {
            queues[partitioner.partition_for_key(&account(&id))? as usize].push(id);
        }
        std::thread::scope(|scope| {
            let tasks: Vec<_> = workers
                .iter_mut()
                .zip(queues)
                .map(|(worker, queue)| {
                    scope.spawn(move || -> Result<_> {
                        let mut out = Vec::new();
                        for id in queue {
                            worker.process_element(StreamRecord::new(id), &mut out)?;
                        }
                        Ok(out)
                    })
                })
                .collect();
            let mut receipts = Vec::new();
            for task in tasks {
                for event in task.join().unwrap()? {
                    if let StreamElement::Record(row) = event {
                        receipts.push(row.value);
                    }
                }
            }
            receipts.sort_unstable();
            Ok(receipts)
        })
    }

    #[tokio::test]
    async fn disk_checkpoint_recovers_positions_keyed_counts_and_committed_output() -> Result<()> {
        use flink_state::{
            BarrierOptions, CheckpointBarrier, CheckpointStorageAccess, CheckpointType,
            CompletedCheckpointPayload, FsCheckpointStorage, OperatorStateHandle,
            StreamStateHandle,
        };
        // Store source offsets and the transactional sink's committed batch in
        // the same checkpoint metadata as the workers' external state handles.
        fn raw_state(value: impl serde::Serialize) -> OperatorSubtaskState {
            OperatorSubtaskState {
                raw_operator_state: vec![OperatorStateHandle {
                    state_name_to_partition_offsets: Default::default(),
                    delegate: StreamStateHandle::Inline(serde_json::to_vec(&value).unwrap().into()),
                }],
                ..Default::default()
            }
        }
        fn read_state<T: serde::de::DeserializeOwned>(state: &OperatorSubtaskState) -> T {
            let StreamStateHandle::Inline(bytes) = &state.raw_operator_state[0].delegate else {
                panic!("expected inline operator state")
            };
            serde_json::from_slice(bytes).unwrap()
        }

        let env = ExecutionEnvironment::new();
        counters(&env).to_sink(drop);
        let mut config = JobGraphTranslationConfig::new("restart");
        let dir = std::env::temp_dir().join(format!("flink-v2-{}", config.job_id));
        config.checkpoint = Some(CheckpointConfig {
            storage: Some(dir.to_string_lossy().into_owned()),
            timeout_ms: Some(10_000),
            ..CheckpointConfig::new(500)
        });
        config.restart_strategy = RestartStrategy::FixedDelay {
            attempts: 2,
            delay_ms: 100,
        };
        config.restore_savepoint_path = Some("/tmp/saved".into());
        let plan = round_trip(&env.compile_to_job_graph(config.clone())?)?;
        let settings = plan.config.checkpoint.as_ref().unwrap();
        assert_eq!(settings.mode, CheckpointingMode::ExactlyOnce);
        assert_eq!(plan.config.state_backend, StateBackend::HashMap);
        assert_eq!(plan.config.restart_strategy, config.restart_strategy);
        let wire: Value = serde_json::from_str(&plan.to_submission_json()?).unwrap();
        assert_eq!(
            wire["checkpoint"],
            json!({"enabled":true, "interval_ms":500, "timeout_ms":10000})
        );
        assert_eq!(wire["restore_savepoint_path"], "/tmp/saved");

        let vertices = &plan.job_graph.vertices;
        let (source, keyed, sink) = (&vertices[0], &vertices[1], &vertices[2]);
        let (src, op, dst) = (
            source.operator_ids[0],
            keyed.operator_ids[0],
            sink.operator_ids[0],
        );
        let width = source.parallelism as usize;
        let input: Vec<_> = plan.vertices[&source.id].operators[0]
            .source_values
            .as_ref()
            .unwrap()
            .iter()
            .map(|&n| n as i32)
            .collect();
        let partitioner = &plan.partitioners[&keyed.inputs[0].source];
        let storage = || {
            FsCheckpointStorage::new(
                Default::default(),
                settings.storage.as_ref().unwrap(),
                None,
                0,
                128,
            )
        };
        let pointer = {
            let mut workers = start_workers(&plan, None)?;
            let cut = 31;
            let prefix = dispatch(&mut workers, partitioner, &input[..cut])?;
            let access = storage()?.create_access();
            access.initialize_base_locations_for_checkpoint()?;
            let location = access.initialize_location_for_checkpoint(1)?;
            let location = Arc::new(access.storage_location(1, &location)?);
            let mut states = OperatorStates::new();
            for i in 0..width {
                let offset = input[..cut].iter().skip(i).step_by(width).count();
                states
                    .entry(src)
                    .or_default()
                    .insert(SubtaskIndex(i as u32), raw_state(offset));
            }
            for (i, worker) in workers.iter_mut().enumerate() {
                let barrier = CheckpointBarrier {
                    id: 1,
                    timestamp: 500,
                    options: BarrierOptions::Aligned,
                };
                worker.prepare_snapshot_pre_barrier(barrier.id)?;
                let snapshot = worker.snapshot_state(barrier, location.clone()).await?;
                assert!(matches!(
                    snapshot.managed_operator_state[0].delegate,
                    StreamStateHandle::File { .. }
                ));
                states
                    .entry(op)
                    .or_default()
                    .insert(SubtaskIndex(i as u32), snapshot);
            }
            states
                .entry(dst)
                .or_default()
                .insert(SubtaskIndex(0), raw_state(prefix));
            let stored = location.finalize_checkpoint(
                CompletedCheckpointPayload {
                    job_id: plan.job_graph.job_id,
                    checkpoint_id: 1,
                    timestamp: 500,
                    completion_timestamp: 503,
                    operator_states: states,
                },
                CheckpointType::Checkpoint,
            )?;
            // Crash after speculative work. No operator instance, pending
            // output or in-memory checkpoint handle survives this scope.
            assert_eq!(
                dispatch(&mut workers, partitioner, &input[cut..47])?.len(),
                16
            );
            stored.external_pointer
        };
        assert!(dir.join("chk-1/_metadata").is_file());
        let (kind, restored) = storage()?.restore_checkpoint(&pointer)?;
        assert_eq!(kind, CheckpointType::Checkpoint);
        assert_eq!(restored.job_id, plan.job_graph.job_id);
        let states = restored.operator_states;
        let mut workers = start_workers(&plan, Some(&states))?;
        let offsets: Vec<usize> = (0..width)
            .map(|i| read_state(&states[&src][&SubtaskIndex(i as u32)]))
            .collect();
        assert_eq!(offsets, [16, 15]);
        let remaining: Vec<_> = input
            .iter()
            .enumerate()
            .filter_map(|(i, &id)| (i / width >= offsets[i % width]).then_some(id))
            .collect();
        let mut output: Vec<Receipt> = read_state(&states[&dst][&SubtaskIndex(0)]);
        output.extend(dispatch(&mut workers, partitioner, &remaining)?);
        std::fs::remove_dir_all(dir)?;
        assert_eq!(output, counters(&ExecutionEnvironment::new()).collect()?);
        assert!(output.iter().map(|&(id, _)| id).eq(0..70));
        Ok(())
    }
}

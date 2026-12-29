use super::{connect, job, vertex};
use crate::{
    DistributionPattern::*, ExecutionState as Task, JobStatus as Job, LocalExecutionScheduler,
    ResultPartitionType::*, SchedulingTopology,
};
use flink_core::{StreamRecord, Watermark, WatermarkStatus};
use flink_streaming_runtime::{
    AsyncTaskController, DefaultKeyedProcessOperator, EventTimeWindows, KeyedProcessFunction,
    MailboxExecutor, OnTimerContext, OneInputStreamTask, ProcessContext, StreamElement, StreamTask,
    TimeDomain, TimestampedCollector, WindowOperator, DEFAULT_PRIORITY,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc,
};

type Item = (i32, i32);

fn record(key: i32, amount: i32, timestamp: i64) -> StreamElement<Item> {
    StreamElement::Record(StreamRecord::with_timestamp((key, amount), timestamp))
}

struct RunningTotal;
impl KeyedProcessFunction<i32, Item> for RunningTotal {
    type State = i32;
    type Output = (i32, i32, i64);

    fn process_element(
        &mut self,
        (_, delta): Item,
        ctx: &mut ProcessContext<i32, i32>,
        _: &mut TimestampedCollector<Self::Output>,
    ) -> Result<()> {
        ctx.update(ctx.value().copied().unwrap_or_default() + delta);
        ctx.timer_service
            .register_event_time_timer(ctx.timestamp.unwrap())
    }

    fn on_timer(
        &mut self,
        _: i64,
        ctx: &mut OnTimerContext<i32, i32>,
        out: &mut TimestampedCollector<Self::Output>,
    ) -> Result<()> {
        assert_eq!(ctx.time_domain, TimeDomain::EventTime);
        out.collect((
            *ctx.key,
            *ctx.value().unwrap(),
            ctx.timer_service.current_watermark(),
        ))
    }
}

#[test]
fn key_by_windows_and_stateful_timers_finish_with_exact_parallel_output() -> Result<()> {
    let mut source = vertex("source", 2);
    let mut windows = vertex("window", 2);
    let mut totals = vertex("running total", 2);
    let mut sink = vertex("sink", 2);
    let data = connect(&mut source, &mut windows, AllToAll, PipelinedBounded);
    connect(&mut windows, &mut totals, Pointwise, Pipelined);
    connect(&mut totals, &mut sink, Pointwise, Pipelined);
    let ids = (source.id, windows.id, totals.id, sink.id);
    let mut runner = LocalExecutionScheduler::new(job(vec![sink, totals, source, windows]))?;
    runner.add_source(ids.0, |ctx| {
        assert!(ctx.input_channels.is_empty());
        let wm = |t| StreamElement::Watermark(Watermark(t));
        Ok(match ctx.subtask_index {
            0 => vec![
                record(1, 3, 1),
                record(2, 4, 4),
                record(3, 2, 1),
                wm(9),
                record(2, 8, 12),
                record(1, 5, 10),
                wm(19),
                record(1, 1, 20),
                StreamElement::WatermarkStatus(WatermarkStatus::Idle),
            ],
            1 => vec![
                record(1, 7, 3),
                record(2, 6, 9),
                record(3, 1, 7),
                wm(9),
                record(2, 2, 10),
                record(3, 8, 17),
                wm(19),
                record(2, 7, 21),
            ],
            _ => unreachable!(),
        })
    })?;
    let key = |row: &Item| row.0;
    runner.key_by(data, ids.1, key)?;
    runner.add_operator(ids.1, move |ctx| {
        assert_eq!(ctx.input_channels.len(), 2);
        assert_eq!(ctx.parallelism, 2);
        assert_eq!(ctx.key_group_range.number_of_key_groups(), 8);
        WindowOperator::reduce(
            ctx.operator_ids[0],
            ctx.max_parallelism,
            ctx.key_group_range,
            EventTimeWindows::tumbling(10)?,
            key,
            Arc::new(|a, b| Ok((a.0, a.1 + b.1))),
        )
    })?;
    runner.add_operator(ids.2, move |ctx| {
        assert_eq!(ctx.input_channels.len(), 1);
        DefaultKeyedProcessOperator::new(
            ctx.operator_ids[0],
            ctx.max_parallelism,
            ctx.key_group_range,
            key,
            RunningTotal,
        )
    })?;
    let (send, recv) = mpsc::channel();
    runner.add_sink(ids.3, move |ctx| {
        let send = send.clone();
        let subtask = ctx.subtask_index;
        Ok(move |row: StreamRecord<(i32, i32, i64)>| {
            send.send((subtask, row.timestamp.unwrap(), row.value))
                .unwrap();
            Ok(())
        })
    })?;
    assert_eq!(runner.run()?, Job::Finished);
    let mut rows: Vec<_> = recv.try_iter().collect();
    rows.sort_unstable();
    // For max parallelism 16, keys 1 and 3 are in groups 6 and 1, key 2 is in 15.
    // The final windows have no explicit watermark, so bounded input must flush them.
    assert_eq!(
        rows,
        [
            (0, 9, (1, 10, 9)),
            (0, 9, (3, 3, 9)),
            (0, 19, (1, 15, 19)),
            (0, 19, (3, 11, 19)),
            (0, 29, (1, 16, i64::MAX)),
            (1, 9, (2, 10, 9)),
            (1, 19, (2, 20, 19)),
            (1, 29, (2, 27, i64::MAX)),
        ]
    );
    let graph = runner.execution_graph();
    assert_eq!(
        graph.status_history(),
        [Job::Initializing, Job::Created, Job::Running, Job::Finished]
    );
    for task in graph.execution_vertices() {
        assert_eq!(
            task.state_history,
            [
                Task::Created,
                Task::Scheduled,
                Task::Deploying,
                Task::Initializing,
                Task::Running,
                Task::Finished,
            ]
        );
        assert_eq!(graph.vertex(task.id()).unwrap().state, Task::Finished);
    }
    Ok(())
}

#[test]
fn blocking_broadcast_waits_for_exhaustion_and_pipelined_round_robin_streams() -> Result<()> {
    let mut source = vertex("source", 1);
    let mut streamed = vertex("streamed", 2);
    let mut copied = vertex("copied", 2);
    connect(&mut source, &mut streamed, Pointwise, Pipelined);
    let broadcast = connect(&mut source, &mut copied, AllToAll, Blocking);
    copied.inputs[0].is_broadcast = true;
    let (src, piped, blocked) = (source.id, streamed.id, copied.id);
    let mut runner = LocalExecutionScheduler::new(job(vec![source, streamed, copied]))?;
    assert!(runner.key_by(broadcast, blocked, |n: &i32| *n).is_err());
    let exhausted = Arc::new(AtomicBool::new(false));
    let end = exhausted.clone();
    runner.add_source(src, move |_| {
        let end = end.clone();
        let mut records = 0..6;
        Ok(std::iter::from_fn(move || {
            let next = records.next();
            end.store(next.is_none(), Ordering::SeqCst);
            next.map(|n| StreamElement::Record(StreamRecord::new(n)))
        }))
    })?;
    let (send, recv) = mpsc::channel();
    for (id, blocking) in [(piped, false), (blocked, true)] {
        let send = send.clone();
        let exhausted = exhausted.clone();
        runner.add_sink(id, move |ctx| {
            let send = send.clone();
            let exhausted = exhausted.clone();
            let subtask = ctx.subtask_index;
            Ok(move |row: StreamRecord<i32>| {
                assert_eq!(exhausted.load(Ordering::SeqCst), blocking);
                send.send((blocking, subtask, row.value)).unwrap();
                Ok(())
            })
        })?;
    }
    assert_eq!(runner.run()?, Job::Finished);
    let rows: Vec<_> = recv.try_iter().collect();
    for index in 0..2 {
        let values = |blocking| {
            rows.iter()
                .filter_map(|&(b, i, n)| (b == blocking && i == index).then_some(n))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            values(false),
            if index == 0 { [0, 2, 4] } else { [1, 3, 5] }
        );
        assert_eq!(values(true), [0, 1, 2, 3, 4, 5]);
    }
    Ok(())
}

struct Echo {
    closes: Arc<AtomicUsize>,
    fail_close: bool,
}

impl KeyedProcessFunction<i32, i32> for Echo {
    type State = ();
    type Output = i32;

    fn process_element(
        &mut self,
        value: i32,
        _: &mut ProcessContext<i32, ()>,
        out: &mut TimestampedCollector<i32>,
    ) -> Result<()> {
        out.collect(value)
    }

    fn close(&mut self) -> Result<()> {
        self.closes.fetch_add(1, Ordering::SeqCst);
        if self.fail_close {
            return Err(RhError::new(ErrorCode::State, "close failed"));
        }
        Ok(())
    }
}

#[test]
fn sink_cancels_unbounded_source_and_closes_open_task_once() -> Result<()> {
    let mut source = vertex("source", 1);
    let mut echo = vertex("echo", 1);
    let mut sink = vertex("sink", 1);
    connect(&mut source, &mut echo, Pointwise, Pipelined);
    connect(&mut echo, &mut sink, Pointwise, Pipelined);
    let (src, op, dst) = (source.id, echo.id, sink.id);
    let mut runner = LocalExecutionScheduler::new(job(vec![source, echo, sink]))?;
    let handle = runner.cancellation_handle();
    runner.add_source(src, |_| {
        Ok((1..).map(|n| StreamElement::Record(StreamRecord::new(n))))
    })?;
    let closes = Arc::new(AtomicUsize::new(0));
    let close_count = closes.clone();
    let (send, recv) = mpsc::channel();
    let mail = send.clone();
    runner.add_task(op, move |ctx| {
        let operator = DefaultKeyedProcessOperator::new(
            ctx.operator_ids[0],
            ctx.max_parallelism,
            ctx.key_group_range,
            |n| *n,
            Echo {
                closes: close_count.clone(),
                fail_close: false,
            },
        )?;
        let task = OneInputStreamTask::with_channels(operator, ctx.input_channels.clone());
        let mail = mail.clone();
        task.mailbox_processor()
            .executor(DEFAULT_PRIORITY)
            .execute(Box::new(move || {
                mail.send(0).unwrap();
                Ok(())
            }))?;
        Ok(task)
    })?;
    runner.add_sink(dst, move |ctx| {
        let send = send.clone();
        let cancel = ctx.cancellation.clone();
        Ok(move |row: StreamRecord<i32>| {
            send.send(row.value).unwrap();
            if row.value == 3 {
                cancel.cancel();
            }
            Ok(())
        })
    })?;
    assert_eq!(runner.run()?, Job::Canceled);
    assert!(handle.is_cancelled());
    assert_eq!(recv.try_iter().collect::<Vec<_>>(), [0, 1, 2, 3]);
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    assert!(runner
        .execution_graph()
        .status_history()
        .ends_with(&[Job::Cancelling, Job::Canceled]));
    for task in runner.execution_graph().execution_vertices() {
        assert!(task
            .state_history
            .ends_with(&[Task::Running, Task::Canceling, Task::Canceled]));
    }
    Ok(())
}

#[test]
fn pre_cancel_skips_deployment_and_is_idempotent() -> Result<()> {
    let mut runner = LocalExecutionScheduler::new(job(vec![vertex("source", 1)]))?;
    runner.cancellation_handle().cancel();
    assert_eq!(runner.run()?, Job::Canceled);
    runner.cancel();
    assert_eq!(runner.run()?, Job::Canceled);
    assert_eq!(
        runner.execution_graph().status_history(),
        [
            Job::Initializing,
            Job::Created,
            Job::Cancelling,
            Job::Canceled,
        ]
    );
    Ok(())
}

struct PendingRead {
    mailbox: Arc<dyn MailboxExecutor>,
    waiting: mpsc::Sender<Arc<dyn MailboxExecutor>>,
}

impl AsyncTaskController for PendingRead {
    fn barrier(&self) -> Result<()> {
        self.waiting.send(self.mailbox.clone()).unwrap();
        self.mailbox.yield_mail()
    }
    fn drain(&self) -> Result<()> {
        Ok(())
    }
    fn shutdown(&self) -> Result<()> {
        Ok(())
    }
}

#[test]
fn external_cancellation_wakes_a_task_waiting_for_state() -> Result<()> {
    let mut source = vertex("source", 1);
    let mut totals = vertex("totals", 1);
    connect(&mut source, &mut totals, Pointwise, Pipelined);
    let (src, op) = (source.id, totals.id);
    let mut runner = LocalExecutionScheduler::new(job(vec![source, totals]))?;
    runner.add_source::<Item, _>(src, |_| Ok([StreamElement::Watermark(Watermark(1))]))?;
    let (waiting, ready) = mpsc::channel();
    runner.add_task(op, move |ctx| {
        let operator = DefaultKeyedProcessOperator::new(
            ctx.operator_ids[0],
            ctx.max_parallelism,
            ctx.key_group_range,
            |row: &Item| row.0,
            RunningTotal,
        )?;
        let mut task = OneInputStreamTask::new(operator);
        task.set_async_state_controller(Arc::new(PendingRead {
            mailbox: task.mailbox_processor().executor(DEFAULT_PRIORITY),
            waiting: waiting.clone(),
        }));
        Ok(task)
    })?;
    let handle = runner.cancellation_handle();
    let canceller = std::thread::spawn(move || {
        let mailbox = ready.recv().unwrap();
        handle.cancel();
        // If cancellation fails to wake the mailbox, fail instead of hanging.
        let _ = mailbox.execute(Box::new(|| {
            Err(RhError::new(ErrorCode::State, "missed wakeup"))
        }));
    });
    let status = runner.run()?;
    canceller.join().unwrap();
    assert_eq!(status, Job::Canceled);
    assert!(runner.execution_graph().failure().is_none());
    assert!(runner
        .execution_graph()
        .vertices()
        .iter()
        .all(|v| v.state == Task::Canceled));
    Ok(())
}

#[test]
fn sink_errors_identify_the_failed_attempt_and_preserve_finished_producers() -> Result<()> {
    let mut source = vertex("source", 1);
    let mut sink = vertex("sink", 1);
    connect(&mut source, &mut sink, Pointwise, Blocking);
    let (src, dst) = (source.id, sink.id);
    let graph = job(vec![source, sink]);
    for fail_deploy in [true, false] {
        let mut runner = LocalExecutionScheduler::new(&graph)?;
        runner.add_source(src, |_| Ok([record(1, 2, 3)]))?;
        runner.add_sink(dst, move |_| {
            if fail_deploy {
                return Err(RhError::new(ErrorCode::Config, "sink configuration"));
            }
            Ok(|_: StreamRecord<Item>| Err(RhError::new(ErrorCode::Network, "sink write")))
        })?;
        let error = runner.run().unwrap_err();
        assert_eq!(runner.status(), Job::Failed);
        let tasks = runner.execution_graph().execution_vertices();
        if fail_deploy {
            assert_eq!(error.code, ErrorCode::Config);
            assert!(tasks[1]
                .state_history
                .ends_with(&[Task::Deploying, Task::Failed]));
            assert_eq!(tasks[0].state(), Task::Canceled);
        } else {
            assert_eq!(error.code, ErrorCode::Network);
            assert!(tasks[1]
                .state_history
                .ends_with(&[Task::Running, Task::Failed]));
            assert_eq!(tasks[0].state(), Task::Finished);
        }
    }
    Ok(())
}

#[test]
fn source_failure_marks_attempt_and_preserves_original_error_during_cleanup() -> Result<()> {
    let mut source = vertex("source", 1);
    let mut echo = vertex("echo", 2);
    connect(&mut source, &mut echo, AllToAll, Pipelined);
    let (src, op) = (source.id, echo.id);
    let mut runner = LocalExecutionScheduler::new(job(vec![source, echo]))?;
    runner.add_fallible_source::<i32, _>(src, |_| {
        Ok([Err(RhError::new(ErrorCode::Network, "source failed"))])
    })?;
    let closes = Arc::new(AtomicUsize::new(0));
    let close_count = closes.clone();
    runner.add_operator(op, move |ctx| {
        DefaultKeyedProcessOperator::new(
            ctx.operator_ids[0],
            ctx.max_parallelism,
            ctx.key_group_range,
            |n| *n,
            Echo {
                closes: close_count.clone(),
                fail_close: true,
            },
        )
    })?;
    let error = runner.run().unwrap_err();
    assert_eq!(error.code, ErrorCode::Network);
    assert_eq!(error.message, "source failed");
    assert_eq!(closes.load(Ordering::SeqCst), 2);
    let graph = runner.execution_graph();
    assert!(graph
        .status_history()
        .ends_with(&[Job::Running, Job::Failing, Job::Failed]));
    let (cause, timestamp) = graph.failure().unwrap();
    assert_eq!(cause.message, error.message);
    assert!(*timestamp > 0);
    assert_eq!(graph.vertices()[0].state, Task::Failed);
    assert!(graph.vertices()[1..]
        .iter()
        .all(|task| task.state == Task::Canceled));
    Ok(())
}

#[test]
fn wiring_rejects_missing_or_mismatched_factories_before_open() -> Result<()> {
    let mut source = vertex("source", 1);
    let mut sink = vertex("sink", 1);
    let data = connect(&mut source, &mut sink, AllToAll, Pipelined);
    let (src, dst) = (source.id, sink.id);
    let graph = job(vec![source, sink]);
    for case in 0..3 {
        let mut runner = LocalExecutionScheduler::new(&graph)?;
        runner.add_source::<i32, Vec<_>>(src, |_| panic!("invalid graph deployed"))?;
        assert!(runner.add_source::<i32, _>(src, |_| Ok([])).is_err());
        assert!(runner.add_source::<i32, _>(dst, |_| Ok([])).is_err());
        if case == 1 {
            runner.add_sink(dst, |_| Ok(|_: StreamRecord<String>| Ok(())))?;
        } else if case == 2 {
            runner.add_sink(dst, |_| Ok(|_: StreamRecord<i32>| Ok(())))?;
            runner.key_by(data, dst, |_: &String| 0_i32)?;
        }
        assert_eq!(runner.run().unwrap_err().code, ErrorCode::Config);
        assert_eq!(runner.status(), Job::Failed);
        assert!(runner
            .execution_graph()
            .vertices()
            .iter()
            .all(|v| v.state == Task::Canceled));
    }
    Ok(())
}

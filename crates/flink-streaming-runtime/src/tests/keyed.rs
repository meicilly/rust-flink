use super::{barrier, record, watermark};
use crate::{
    DefaultKeyedProcessOperator, KeyedProcessFunction, KeyedProcessOperator, OnTimerContext,
    ProcessContext, ProcessingTimeService, StreamElement, StreamOperatorTestHarness, TimeDomain,
    TimerService, TimestampedCollector,
};
use flink_core::{KeyGroupRange, OperatorID, StreamRecord, Watermark};
use parking_lot::Mutex;
use rh_common_error::{ErrorCode, Result};
use std::sync::{mpsc, Arc};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Action {
    Open,
    Complete(u64),
    Abort(u64),
    Close,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Emission {
    Update(i32, i32),
    Timer(TimeDomain, i32, i32),
}

#[derive(Clone, Default)]
pub(super) struct Sum(pub Arc<Mutex<Vec<Action>>>);

pub(super) type SumOperator = DefaultKeyedProcessOperator<i32, (i32, i32), Sum>;

impl Sum {
    pub fn operator(&self, id: OperatorID) -> Result<SumOperator> {
        SumOperator::new(id, 16, KeyGroupRange::new(0, 15)?, |r| r.0, self.clone())
    }
}

impl KeyedProcessFunction<i32, (i32, i32)> for Sum {
    type State = i32;
    type Output = Emission;

    fn open(&mut self) -> Result<()> {
        self.0.lock().push(Action::Open);
        Ok(())
    }

    fn process_element(
        &mut self,
        (_, amount): (i32, i32),
        ctx: &mut ProcessContext<i32, i32>,
        out: &mut TimestampedCollector<Emission>,
    ) -> Result<()> {
        let total = ctx.value().copied().unwrap_or_default() + amount;
        ctx.update(total);
        ctx.timer_service.register_event_time_timer(10)?;
        ctx.timer_service.register_processing_time_timer(20)?;
        out.collect(Emission::Update(*ctx.key, total))
    }

    fn on_timer(
        &mut self,
        time: i64,
        ctx: &mut OnTimerContext<i32, i32>,
        out: &mut TimestampedCollector<Emission>,
    ) -> Result<()> {
        assert_eq!(ctx.timestamp, Some(time));
        let total = ctx.value().copied().unwrap_or_default();
        match ctx.time_domain {
            TimeDomain::ProcessingTime => {
                assert!(ctx.timer_service.current_processing_time() >= time);
                ctx.update(total + 1);
            }
            TimeDomain::EventTime => {
                assert!(ctx.timer_service.current_watermark() >= time);
                ctx.clear();
            }
        }
        out.collect(Emission::Timer(ctx.time_domain, *ctx.key, total))
    }

    fn notify_checkpoint_complete(&mut self, id: u64) -> Result<()> {
        self.0.lock().push(Action::Complete(id));
        Ok(())
    }
    fn notify_checkpoint_aborted(&mut self, id: u64) -> Result<()> {
        self.0.lock().push(Action::Abort(id));
        Ok(())
    }
    fn close(&mut self) -> Result<()> {
        self.0.lock().push(Action::Close);
        Ok(())
    }
}

#[test]
fn harness_isolates_keys_and_fires_deduplicated_timers_in_their_time_domains() -> Result<()> {
    use Emission::*;
    use TimeDomain::*;
    let sum = Sum::default();
    let mut h = StreamOperatorTestHarness::new(sum.operator(OperatorID::new())?);
    h.open(None)?;
    h.set_processing_time(0)?;
    for (key, amount, time) in [(1, 2, 1), (2, 6, 3), (1, 3, 4)] {
        h.process_element(StreamRecord::with_timestamp((key, amount), time))?;
    }
    assert_eq!(
        h.output,
        [
            record(Update(1, 2), 1),
            record(Update(2, 6), 3),
            record(Update(1, 5), 4)
        ]
    );
    h.output.clear();
    assert_eq!(h.operator.state_for_key(&1), Some(&5));
    assert_eq!(h.operator.state_for_key(&2), Some(&6));
    assert_eq!(h.operator.timers().num_event_time_timers(), 2);
    assert_eq!(h.operator.timers().num_processing_time_timers(), 2);

    let (tx, rx) = mpsc::channel();
    h.clock.register_timer(
        20,
        Box::new(move |t| {
            tx.send(t).unwrap();
            Ok(())
        }),
    )?;
    h.set_processing_time(19)?;
    assert!(rx.try_recv().is_err());
    assert!(h.output.is_empty());
    h.set_processing_time(20)?;
    assert_eq!(rx.try_recv().unwrap(), 20);
    assert_eq!(h.clock.current_processing_time(), 20);
    assert_eq!(h.operator.timers().current_processing_time(), 20);
    assert_eq!(h.operator.state_for_key(&1), Some(&6));
    assert_eq!(h.operator.state_for_key(&2), Some(&7));
    assert_eq!(h.operator.timers().num_processing_time_timers(), 0);
    for t in [9, 10, 10, 8] {
        h.process_watermark(Watermark(t))?;
    }
    assert_eq!(
        h.output,
        [
            StreamElement::Record(StreamRecord::new(Timer(ProcessingTime, 1, 5))),
            StreamElement::Record(StreamRecord::new(Timer(ProcessingTime, 2, 6))),
            watermark(9),
            record(Timer(EventTime, 1, 6), 10),
            record(Timer(EventTime, 2, 7), 10),
            watermark(10),
        ]
    );
    assert_eq!(h.operator.timers().current_watermark(), 10);
    assert_eq!(h.operator.timers().num_event_time_timers(), 0);
    assert_eq!(h.operator.state_for_key(&1), None);
    assert_eq!(h.operator.state_for_key(&2), None);
    h.close()?;
    assert!(h.clock.is_terminated());
    assert_eq!(*sum.0.lock(), [Action::Open, Action::Close]);
    Ok(())
}

#[test]
fn manual_key_ownership_and_timer_deletions_are_key_scoped() -> Result<()> {
    let op = SumOperator::with_manual_key(
        OperatorID::new(),
        16,
        KeyGroupRange::new(0, 7)?,
        Sum::default(),
    )?;
    let mut h = StreamOperatorTestHarness::new(op);
    h.open(None)?;
    assert_eq!(
        h.process_element(StreamRecord::new((1, 1)))
            .unwrap_err()
            .code,
        ErrorCode::State
    );
    assert!(h.operator.set_current_key(2).is_err()); // key group 15
    for key in [1, 3] {
        h.operator.set_current_key(key)?;
        h.process_element(StreamRecord::new((0, key)))?;
    }
    h.operator.set_current_key(1)?;
    h.operator.timer_service().delete_event_time_timer(10);
    h.operator.timer_service().delete_processing_time_timer(20);
    h.output.clear();
    h.set_processing_time(30)?;
    h.process_watermark(Watermark(15))?;
    assert_eq!(
        h.output,
        [
            StreamElement::Record(StreamRecord::new(Emission::Timer(
                TimeDomain::ProcessingTime,
                3,
                3
            ))),
            record(Emission::Timer(TimeDomain::EventTime, 3, 4), 10),
            watermark(15),
        ]
    );
    assert_eq!(h.operator.state_for_key(&1), Some(&1));
    assert_eq!(h.operator.state_for_key(&3), None);
    h.close()
}

#[tokio::test]
async fn snapshot_freezes_both_timer_domains_and_restores_only_owned_key_groups() -> Result<()> {
    let id = OperatorID::new();
    let mut h = StreamOperatorTestHarness::new(Sum::default().operator(id)?);
    h.open(None)?;
    h.process_element(StreamRecord::new((1, 4)))?;
    h.process_element(StreamRecord::new((2, 7)))?;
    let snapshot = h.snapshot(barrier(4))?;
    h.process_element(StreamRecord::new((1, 100)))?;
    h.set_processing_time(20)?;
    h.process_watermark(Watermark(10))?;
    let frozen = snapshot.await?;
    h.close()?;

    let restore = |max, end| -> Result<_> {
        Ok(StreamOperatorTestHarness::new(SumOperator::new(
            id,
            max,
            KeyGroupRange::new(0, end)?,
            |row| row.0,
            Sum::default(),
        )?))
    };
    assert_eq!(
        restore(8, 7)?.open(Some(frozen.clone())).unwrap_err().code,
        ErrorCode::State
    );
    let mut restored = restore(16, 7)?;
    restored.open(Some(frozen))?;
    assert_eq!(restored.operator.state_for_key(&1), Some(&4));
    assert_eq!(restored.operator.state_for_key(&2), None);
    assert_eq!(
        restored.operator.timers().processing_time_timers(),
        [(&1, 20)]
    );
    assert_eq!(restored.operator.timers().event_time_timers(), [(&1, 10)]);
    restored.set_processing_time(20)?;
    restored.process_watermark(Watermark(10))?;
    assert_eq!(
        restored.output,
        [
            StreamElement::Record(StreamRecord::new(Emission::Timer(
                TimeDomain::ProcessingTime,
                1,
                4
            ))),
            record(Emission::Timer(TimeDomain::EventTime, 1, 5), 10),
            watermark(10),
        ]
    );
    restored.close()
}

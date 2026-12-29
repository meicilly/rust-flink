use super::{
    barrier,
    keyed::{Action, Emission, Sum},
    record, watermark, SECOND as B,
};
use crate::{
    OneInputStreamTask, StreamElement, StreamTask, TaskInput, TimeDomain, DEFAULT_INPUT as A,
    DEFAULT_PRIORITY,
};
use flink_core::{OperatorID, StreamRecord, Watermark, WatermarkStatus};
use flink_state::{
    CheckpointListener, CheckpointStateOutputStream, CheckpointStreamFactory,
    CheckpointedStateScope, StreamStateHandle,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::sync::Arc;

#[test]
fn invoke_aligns_inputs_and_restores_the_snapshot_before_queued_records() -> Result<()> {
    use Emission::*;
    use TaskInput::*;
    let id = OperatorID::new();
    let sum = Sum::default();
    let mut task = OneInputStreamTask::with_channels(sum.operator(id)?, [A, B]);
    for input in [
        Element(A, record((1, 2), 1)),
        Barrier(A, barrier(1)),
        Element(A, record((1, 100), 3)),
        Element(B, record((1, 3), 2)),
        Barrier(B, barrier(1)),
        CheckpointComplete(1),
        CheckpointComplete(1),
        TriggerCheckpoint(barrier(2)),
        CheckpointAborted(2),
        CheckpointAborted(2),
        Element(A, watermark(10)),
        Element(B, watermark(9)),
        Element(B, StreamElement::WatermarkStatus(WatermarkStatus::Idle)),
        EndOfPartition(B),
        EndOfPartition(A),
    ] {
        task.enqueue_input(input);
    }
    task.invoke()?;
    assert!(!task.is_running());
    assert!(task.clock.is_terminated());
    assert_eq!(
        *sum.0.lock(),
        [
            Action::Open,
            Action::Complete(1),
            Action::Abort(2),
            Action::Close
        ]
    );
    assert_eq!(
        task.take_output(),
        [
            record(Update(1, 2), 1),
            record(Update(1, 5), 2),
            record(Update(1, 105), 3),
            watermark(9),
            record(Timer(TimeDomain::EventTime, 1, 105), 10),
            watermark(10),
            StreamElement::Watermark(Watermark::MAX_WATERMARK),
        ]
    );
    assert!(task.wait_for_checkpoint(2)?.is_none());
    let (checkpoint, image) = task.latest_completed_checkpoint().unwrap();
    assert_eq!(checkpoint, 1);
    assert_eq!(image.subtask_states_by_operator_id.len(), 1);
    assert_eq!(
        image.subtask_states_by_operator_id[&id]
            .managed_operator_state
            .len(),
        1
    );

    let mut restored = OneInputStreamTask::new(Sum::default().operator(id)?);
    restored.restore(Some(image.clone()))?;
    assert!(restored.is_running());
    assert!(restored.restore(None).is_err());
    assert_eq!(restored.operator.state_for_key(&1), Some(&5));
    restored.enqueue_input(ProcessingTime(20));
    restored.invoke()?;
    assert_eq!(
        restored.take_output(),
        [
            StreamElement::Record(StreamRecord::new(Timer(TimeDomain::ProcessingTime, 1, 5))),
            record(Timer(TimeDomain::EventTime, 1, 6), 10),
            StreamElement::Watermark(Watermark::MAX_WATERMARK),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn asynchronous_snapshot_acceptance_abort_and_commit_are_distinct() -> Result<()> {
    let sum = Sum::default();
    let mut task = OneInputStreamTask::new(sum.operator(OperatorID::new())?);
    assert!(!task.trigger_checkpoint_async(barrier(1)).await?);
    task.restore(None)?;
    task.process_input(TaskInput::Element(A, record((1, 8), 2)))?;
    assert!(task.trigger_checkpoint_async(barrier(1)).await?);
    assert!(!task.trigger_checkpoint_async(barrier(1)).await?);
    assert!(task.wait_for_checkpoint(1)?.is_some());
    assert!(task.latest_completed_checkpoint().is_none());
    task.notify_checkpoint_complete(1)?;
    task.notify_checkpoint_aborted(1)?;
    task.trigger_checkpoint_on_barrier(barrier(2))?;
    task.abort_checkpoint_on_barrier(2, &RhError::new(ErrorCode::Checkpoint, "declined"))?;
    task.notify_checkpoint_complete(2)?;
    assert!(task.wait_for_checkpoint(2)?.is_none());
    assert_eq!(task.latest_completed_checkpoint().unwrap().0, 1);
    assert!(!task.trigger_checkpoint_async(barrier(2)).await?);
    assert!(task.trigger_checkpoint_async(barrier(3)).await?);
    task.notify_checkpoint_complete(3)?;
    task.notify_checkpoint_complete(1)?;
    assert_eq!(task.latest_completed_checkpoint().unwrap().0, 3);
    assert!(task.wait_for_checkpoint(1)?.is_none());
    task.cancel()?;
    task.cancel()?;
    assert!(!task.trigger_checkpoint_async(barrier(4)).await?);
    assert_eq!(
        *sum.0.lock(),
        [
            Action::Open,
            Action::Complete(1),
            Action::Abort(2),
            Action::Complete(3),
            Action::Close,
        ]
    );
    Ok(())
}

struct FailingStorage;
impl CheckpointStreamFactory for FailingStorage {
    fn create_checkpoint_state_output_stream(
        &self,
        _: CheckpointedStateScope,
    ) -> Result<Box<dyn CheckpointStateOutputStream>> {
        Err(RhError::new(ErrorCode::Checkpoint, "storage offline"))
    }
    fn duplicate(
        &self,
        _: &[StreamStateHandle],
        _: CheckpointedStateScope,
    ) -> Result<Vec<StreamStateHandle>> {
        unreachable!()
    }
}

#[test]
fn bounded_finish_joins_pending_snapshot_and_propagates_storage_failure() -> Result<()> {
    let sum = Sum::default();
    let mut task = OneInputStreamTask::new(sum.operator(OperatorID::new())?);
    task.set_checkpoint_storage(Arc::new(FailingStorage));
    task.enqueue_input(TaskInput::TriggerCheckpoint(barrier(1)));
    let error = task.invoke().unwrap_err();
    assert_eq!(error.code, ErrorCode::Checkpoint);
    assert_eq!(error.message, "storage offline");
    assert!(task.latest_completed_checkpoint().is_none());
    assert!(task.clock.is_terminated());
    assert_eq!(*sum.0.lock(), [Action::Open, Action::Close]);
    Ok(())
}

#[test]
fn cancellation_mail_interrupts_input_and_closes_the_task_once() -> Result<()> {
    let sum = Sum::default();
    let mut task = OneInputStreamTask::new(sum.operator(OperatorID::new())?);
    let cancel = task.cancellation_handle();
    let mailbox = task.mailbox_processor().executor(DEFAULT_PRIORITY);
    mailbox.execute(Box::new(move || {
        cancel.cancel();
        Ok(())
    }))?;
    task.enqueue_input(TaskInput::Element(A, record((1, 1), 2)));
    assert_eq!(task.invoke().unwrap_err().code, ErrorCode::Cancelled);
    assert!(task.output.is_empty());
    assert!(!task.is_running());
    assert!(mailbox.execute(Box::new(|| Ok(()))).is_err());
    task.cancel()?;
    assert_eq!(*sum.0.lock(), [Action::Open, Action::Close]);
    Ok(())
}

#[test]
fn bounded_idle_input_reactivates_before_final_timers_and_watermark() -> Result<()> {
    let mut task = OneInputStreamTask::new(Sum::default().operator(OperatorID::new())?);
    task.enqueue_input(TaskInput::Element(A, record((1, 4), 2)));
    task.enqueue_input(TaskInput::Element(
        A,
        StreamElement::WatermarkStatus(WatermarkStatus::Idle),
    ));
    task.invoke()?;
    assert_eq!(
        task.take_output(),
        [
            record(Emission::Update(1, 4), 2),
            StreamElement::WatermarkStatus(WatermarkStatus::Idle),
            StreamElement::WatermarkStatus(WatermarkStatus::Active),
            record(Emission::Timer(TimeDomain::EventTime, 1, 4), 10),
            StreamElement::Watermark(Watermark::MAX_WATERMARK),
        ]
    );
    Ok(())
}

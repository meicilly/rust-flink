//! Real V2 operators using the same trigger RPCs, ACKs and store as task tests.
use super::*;
use flink_core::StreamRecord;
use flink_streaming_runtime::{
    operators::{
        sink::{CommitRequest, CommitStatus, Committer, SinkWriter},
        source::{
            Boundedness, InputStatus, ReaderOutput, Source, SourceReader, SourceSplit,
            SplitAssignment, SplitEnumerator,
        },
        CommitterOperator, SinkWriterOperator, SourceOperator,
    },
    StreamElement,
};
use serde::{Deserialize, Serialize};
use std::sync::Mutex;

const WRITER: OperatorID = OperatorID::from_bytes([4; 16]);
const COMMITTER: OperatorID = OperatorID::from_bytes([5; 16]);

#[derive(Clone, Serialize, Deserialize)]
struct Split {
    next: u8,
    end: u8,
}

impl SourceSplit for Split {
    fn split_id(&self) -> &str {
        if self.end == 2 {
            "first"
        } else {
            "second"
        }
    }
}

struct Ranges;
struct Enumerator(u8);

impl SplitEnumerator for Enumerator {
    type Split = Split;
    type Checkpoint = u8;

    fn handle_split_request(&mut self, _: u32) -> Result<SplitAssignment<Split>> {
        if self.0 == 4 {
            return Ok(SplitAssignment::NoMoreSplits);
        }
        let next = self.0 + 1;
        self.0 += 2;
        Ok(SplitAssignment::Split(Split { next, end: self.0 }))
    }
    fn add_splits_back(&mut self, _: Vec<Split>, _: u32) -> Result<()> {
        self.0 -= 2;
        Ok(())
    }
    fn snapshot_state(&self, _: u64) -> Result<u8> {
        Ok(self.0)
    }
}

#[derive(Default)]
struct Reader {
    current: Option<Split>,
    done: bool,
}

impl SourceReader<u8> for Reader {
    type Split = Split;
    fn poll_next(&mut self, output: &mut dyn ReaderOutput<u8>) -> Result<InputStatus> {
        let Some(split) = &mut self.current else {
            return Ok(if self.done {
                InputStatus::EndOfInput
            } else {
                InputStatus::NothingAvailable
            });
        };
        output.collect(split.next, Some(split.next.into()))?;
        split.next += 1;
        if split.next > split.end {
            self.current = None;
        }
        Ok(InputStatus::MoreAvailable)
    }
    fn add_splits(&mut self, mut splits: Vec<Split>) -> Result<()> {
        assert!(self.current.is_none());
        assert_eq!(splits.len(), 1);
        self.current = splits.pop();
        Ok(())
    }
    fn notify_no_more_splits(&mut self) -> Result<()> {
        self.done = true;
        Ok(())
    }
    fn snapshot_state(&self, _: u64) -> Result<Vec<Split>> {
        Ok(self.current.iter().cloned().collect())
    }
    fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

impl Source<u8> for Ranges {
    type Split = Split;
    type EnumCheckpoint = u8;
    type Enumerator = Enumerator;
    type Reader = Reader;

    fn boundedness(&self) -> Boundedness {
        Boundedness::Bounded
    }
    fn create_enumerator(&self) -> Result<Enumerator> {
        Ok(Enumerator(0))
    }
    fn restore_enumerator(&self, checkpoint: u8) -> Result<Enumerator> {
        Ok(Enumerator(checkpoint))
    }
    fn create_reader(&self) -> Result<Reader> {
        Ok(Reader::default())
    }
}

#[derive(Default)]
struct Writer(Vec<u8>);

impl SinkWriter<u8> for Writer {
    type Committable = u8;

    fn write(&mut self, value: &u8, timestamp: Option<i64>) -> Result<()> {
        assert_eq!(timestamp, Some((*value).into()));
        self.0.push(*value);
        Ok(())
    }
    fn flush(&mut self, _: bool) -> Result<()> {
        Ok(())
    }
    fn prepare_commit(&mut self) -> Result<Vec<u8>> {
        Ok(std::mem::take(&mut self.0))
    }
    fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

#[derive(Default)]
struct Transactions {
    fail_once: Option<ErrorCode>,
    attempts: Vec<Vec<u8>>,
    visible: Vec<u8>,
    aborted: Vec<(u64, Vec<u8>)>,
}

#[derive(Default, Clone)]
struct Store(Arc<Mutex<Transactions>>);

impl Committer<u8> for Store {
    fn commit(&mut self, requests: &mut [CommitRequest<u8>]) -> Result<()> {
        let mut db = self.0.lock().unwrap();
        db.attempts
            .push(requests.iter().map(|r| r.committable).collect());
        if let Some(code) = db.fail_once.take() {
            return Err(RhError::new(code, "injected commit failure"));
        }
        for request in requests {
            request.status = if db.visible.contains(&request.committable) {
                CommitStatus::AlreadyCommitted
            } else {
                db.visible.push(request.committable);
                CommitStatus::Committed
            };
        }
        Ok(())
    }
}

struct Operators {
    source: Arc<Mutex<SourceOperator<u8, Ranges>>>,
    writer: Arc<Mutex<SinkWriterOperator<u8, Writer>>>,
    committer: Arc<Mutex<CommitterOperator<u8, Store>>>,
}

impl Operators {
    fn register(f: &Fixture, db: &Store) -> Result<Self> {
        let source = Arc::new(Mutex::new(SourceOperator::new(OPERATOR, Ranges, 0)));
        let writer = Arc::new(Mutex::new(SinkWriterOperator::new(
            WRITER,
            Writer::default(),
        )));
        let log = db.clone();
        let committer = Arc::new(Mutex::new(
            CommitterOperator::new(COMMITTER, db.clone()).with_rollback(move |id, batch| {
                log.0.lock().unwrap().aborted.push((id, batch.to_vec()));
                Ok(())
            }),
        ));
        f.coordinator.register_source_operator(source.clone())?;
        f.coordinator
            .register_sink_operators(writer.clone(), committer.clone())?;
        Ok(Self {
            source,
            writer,
            committer,
        })
    }

    fn transfer(&self, expected: u8) -> Result<()> {
        let mut out = vec![];
        let status = self.source.lock().unwrap().poll_next(&mut out)?;
        assert_eq!(status, InputStatus::MoreAvailable);
        let StreamElement::Record(record) = out.pop().unwrap() else {
            panic!("missing source record")
        };
        assert_eq!(
            record,
            StreamRecord::with_timestamp(expected, expected.into())
        );
        self.writer.lock().unwrap().write(&record)
    }
}

#[tokio::test]
async fn only_the_last_ack_authorizes_the_frozen_writer_batch() -> Result<()> {
    let mut f = Fixture::new(Default::default())?;
    let db = Store::default();
    let ops = Operators::register(&f, &db)?;
    ops.transfer(1)?;
    let trigger = f.trigger();
    let id = f.next_barrier().await.id;
    assert_eq!(
        ops.writer
            .lock()
            .unwrap()
            .prepared_batch(id)
            .unwrap()
            .committables,
        [1]
    );
    assert_eq!(ops.committer.lock().unwrap().pending()[&id], [1]);
    ops.transfer(2)?;
    for task in [RIGHT, SOURCE] {
        assert!(f.coordinator.receive_acknowledge_message(ack(id, task))?);
    }
    ops.committer.lock().unwrap().retry_pending_commits()?;
    assert!(db.0.lock().unwrap().attempts.is_empty());
    assert!(f.retained_ids().is_empty());
    assert!(f.coordinator.receive_acknowledge_message(ack(id, LEFT))?);
    let saved = within(trigger).await.unwrap()?;
    assert!(crate::OperatorCoordinatorCheckpointContext::state(&saved, OPERATOR)?.is_some());
    assert_eq!(
        ops.source.lock().unwrap().last_completed_checkpoint(),
        Some(id)
    );
    assert!(ops.writer.lock().unwrap().prepared_batch(id).is_none());
    assert_eq!(
        ops.committer.lock().unwrap().last_committed_checkpoint(),
        Some(id)
    );
    assert_eq!(db.0.lock().unwrap().visible, [1]);
    let next = f.trigger();
    let id = f.next_barrier().await.id;
    f.acknowledge_all(id)?;
    within(next).await.unwrap()?;
    assert_eq!(db.0.lock().unwrap().visible, [1, 2]);
    Ok(())
}

#[tokio::test]
async fn declining_a_prepared_checkpoint_rolls_back_before_any_late_ack() -> Result<()> {
    let mut f = Fixture::new(Default::default())?;
    let db = Store::default();
    let ops = Operators::register(&f, &db)?;
    ops.transfer(1)?;
    let trigger = f.trigger();
    let id = f.next_barrier().await.id;
    f.coordinator
        .receive_decline_message(id, LEFT, RhError::new(ErrorCode::State, "declined"))?;
    assert!(within(trigger).await.unwrap().is_err());
    assert!(!f.coordinator.receive_acknowledge_message(ack(id, RIGHT))?);
    assert_eq!(
        ops.source.lock().unwrap().last_aborted_checkpoint(),
        Some(id)
    );
    assert!(ops.writer.lock().unwrap().prepared_batch(id).is_none());
    assert!(ops.committer.lock().unwrap().pending().is_empty());
    assert!(f.retained_ids().is_empty());
    let db = db.0.lock().unwrap();
    assert_eq!(db.aborted, [(id, vec![1])]);
    assert!(db.attempts.is_empty());
    Ok(())
}

#[tokio::test]
async fn later_completion_retries_a_transient_failure_before_the_new_batch() -> Result<()> {
    let mut f = Fixture::new(Default::default())?;
    let db = Store::default();
    let ops = Operators::register(&f, &db)?;
    db.0.lock().unwrap().fail_once = Some(ErrorCode::Network);
    ops.transfer(1)?;
    let first = f.complete(None).await?;
    assert_eq!(ops.committer.lock().unwrap().pending()[&first], [1]);
    assert!(db.0.lock().unwrap().visible.is_empty());
    ops.transfer(2)?;
    let next = f.complete(None).await?;
    assert_eq!(
        ops.committer.lock().unwrap().last_committed_checkpoint(),
        Some(next)
    );
    let db = db.0.lock().unwrap();
    assert_eq!(db.attempts, [vec![1], vec![1], vec![2]]);
    assert_eq!(db.visible, [1, 2]);
    Ok(())
}

#[tokio::test]
async fn restart_replays_durable_transactions_and_resumes_both_halves_of_the_source() -> Result<()>
{
    let db = Store::default();
    let saved = {
        let mut f = Fixture::new(Default::default())?;
        let ops = Operators::register(&f, &db)?;
        ops.transfer(1)?;
        db.0.lock().unwrap().fail_once = Some(ErrorCode::Io);
        f.complete(None).await?;
        assert!(db.0.lock().unwrap().visible.is_empty());
        // Simulate loss of non-checkpointed progress in the old process.
        ops.transfer(2)?;
        f.coordinator.latest_completed_checkpoint().unwrap()
    };
    let mut f = Fixture::new(Default::default())?;
    let ops = Operators::register(&f, &db)?;
    f.coordinator.restore_checkpoint(&saved)?;
    assert_eq!(db.0.lock().unwrap().visible, [1]);
    assert_eq!(
        ops.source.lock().unwrap().last_completed_checkpoint(),
        Some(saved.checkpoint_id)
    );
    assert!(ops.committer.lock().unwrap().pending().is_empty());
    // A repeated reset on the same committer must not resubmit a known commit.
    f.coordinator.restore_checkpoint(&saved)?;
    assert_eq!(db.0.lock().unwrap().attempts, [vec![1], vec![1]]);
    for value in 2..=4 {
        ops.transfer(value)?;
    }
    assert_eq!(
        ops.source.lock().unwrap().poll_next(&mut vec![])?,
        InputStatus::EndOfInput
    );
    assert_eq!(f.complete(None).await?, saved.checkpoint_id + 1);
    assert_eq!(db.0.lock().unwrap().visible, [1, 2, 3, 4]);
    Ok(())
}

#[tokio::test]
async fn a_subsumed_batch_is_absent_from_the_newer_checkpoint_after_restart() -> Result<()> {
    let mut f = Fixture::new(CheckpointCoordinatorConfig {
        max_concurrent_checkpoints: 2,
        ..Default::default()
    })?;
    let db = Store::default();
    let ops = Operators::register(&f, &db)?;
    ops.transfer(1)?;
    let old = f.trigger();
    let first = f.next_barrier().await.id;
    ops.transfer(2)?;
    let new = f.trigger();
    let second = f.next_barrier().await.id;
    f.acknowledge_all(second)?;
    let saved = within(new).await.unwrap()?;
    assert!(within(old).await.unwrap().is_err());
    assert_eq!(db.0.lock().unwrap().aborted, [(first, vec![1])]);
    assert_eq!(db.0.lock().unwrap().visible, [2]);
    let recovered = Fixture::new(Default::default())?;
    let _ops = Operators::register(&recovered, &db)?;
    recovered.coordinator.restore_checkpoint(&saved)?;
    let db = db.0.lock().unwrap();
    assert_eq!(db.attempts, [vec![2], vec![2]]);
    assert_eq!(db.visible, [2]);
    Ok(())
}

#[tokio::test]
async fn fatal_v2_commit_fails_the_trigger_without_revoking_a_durable_checkpoint() -> Result<()> {
    let mut f = Fixture::new(Default::default())?;
    let db = Store::default();
    let ops = Operators::register(&f, &db)?;
    db.0.lock().unwrap().fail_once = Some(ErrorCode::Fencing);
    ops.transfer(1)?;
    let trigger = f.trigger();
    let id = f.next_barrier().await.id;
    f.acknowledge_all(id)?;
    let error = within(trigger).await.unwrap().unwrap_err();
    assert!(error.message.contains("injected commit failure"));
    assert_eq!(f.retained_ids(), [id]);
    assert_eq!(
        ops.source.lock().unwrap().last_completed_checkpoint(),
        Some(id)
    );
    assert!(ops
        .committer
        .lock()
        .unwrap()
        .retry_pending_commits()
        .is_err());
    assert_eq!(db.0.lock().unwrap().aborted, [(id, vec![1])]);
    assert!(db.0.lock().unwrap().visible.is_empty());
    Ok(())
}

struct BrokenState;
impl flink_streaming_runtime::operators::WriterState<Writer> for BrokenState {
    fn snapshot(&mut self, _: &mut Writer, _: u64) -> Result<Vec<u8>> {
        Err(RhError::new(ErrorCode::State, "writer snapshot failed"))
    }

    fn restore(&mut self, _: &mut Writer, _: u64, _: &[u8]) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn writer_state_failure_after_sealing_rolls_back_before_task_triggers() -> Result<()> {
    let f = Fixture::new(Default::default())?;
    let db = Store::default();
    let ops = Operators::register(&f, &db)?;
    *ops.writer.lock().unwrap() =
        SinkWriterOperator::new(WRITER, Writer::default()).with_writer_state(BrokenState);
    ops.transfer(1)?;
    let error = within(f.coordinator.trigger_checkpoint(false))
        .await
        .unwrap_err();
    assert!(error.message.contains("writer snapshot failed"));
    assert!(f.triggers.is_empty());
    assert!(f.retained_ids().is_empty());
    assert!(ops.committer.lock().unwrap().pending().is_empty());
    assert!(ops.writer.lock().unwrap().snapshot_state(2).is_err());
    assert_eq!(
        ops.source.lock().unwrap().last_aborted_checkpoint(),
        Some(1)
    );
    assert_eq!(db.0.lock().unwrap().aborted, [(1, vec![1])]);
    assert!(db.0.lock().unwrap().attempts.is_empty());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn timeout_aborts_the_prepared_batch_and_cannot_be_retried() -> Result<()> {
    let mut f = Fixture::new(CheckpointCoordinatorConfig {
        checkpoint_timeout: Duration::from_secs(10),
        ..Default::default()
    })?;
    let db = Store::default();
    let ops = Operators::register(&f, &db)?;
    ops.transfer(1)?;
    let trigger = f.trigger();
    let id = f.next_barrier().await.id;
    tokio::time::advance(Duration::from_secs(11)).await;
    let error = within(trigger).await.unwrap().unwrap_err();
    assert!(error.message.contains("timed out"));
    f.coordinator.retry_pending_committables(COMMITTER)?;
    assert_eq!(db.0.lock().unwrap().aborted, [(id, vec![1])]);
    assert!(db.0.lock().unwrap().attempts.is_empty());
    assert_eq!(
        ops.source.lock().unwrap().last_aborted_checkpoint(),
        Some(id)
    );
    Ok(())
}

#[tokio::test]
async fn explicit_coordinator_retry_only_drains_published_v2_work() -> Result<()> {
    let mut f = Fixture::new(Default::default())?;
    let db = Store::default();
    let ops = Operators::register(&f, &db)?;
    db.0.lock().unwrap().fail_once = Some(ErrorCode::Backpressure);
    ops.transfer(1)?;
    let id = f.complete(None).await?;
    ops.transfer(2)?;
    let second = f.trigger();
    let next = f.next_barrier().await.id;
    f.coordinator.retry_pending_committables(COMMITTER)?;
    assert_eq!(db.0.lock().unwrap().visible, [1]);
    assert_eq!(
        ops.committer.lock().unwrap().last_committed_checkpoint(),
        Some(id)
    );
    f.acknowledge_all(next)?;
    within(second).await.unwrap()?;
    assert_eq!(db.0.lock().unwrap().visible, [1, 2]);
    Ok(())
}

#[derive(Default)]
struct FailingCoordinator {
    started: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

#[async_trait]
impl crate::OperatorCoordinator for FailingCoordinator {
    async fn checkpoint_coordinator(&self, _: u64) -> Result<Vec<u8>> {
        self.started.notify_one();
        self.resume.notified().await;
        Err(RhError::new(
            ErrorCode::State,
            "coordinator snapshot failed",
        ))
    }

    fn notify_checkpoint_complete(&self, _: u64) {
        panic!("failed checkpoint completed");
    }

    fn reset_to_checkpoint(&self, _: u64, _: Option<&[u8]>) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn failed_coordinator_releases_source_and_rolls_back_an_already_sealed_writer() -> Result<()>
{
    let f = Fixture::new(Default::default())?;
    let db = Store::default();
    let ops = Operators::register(&f, &db)?;
    let failing = Arc::new(FailingCoordinator::default());
    f.coordinator
        .register_operator_coordinator(OperatorID::new(), failing.clone())?;
    ops.transfer(1)?;
    // A writer that already saw its barrier still needs cleanup if another
    // coordinator prevents this checkpoint from reaching the task gateways.
    ops.writer
        .lock()
        .unwrap()
        .snapshot_state(INITIAL_CHECKPOINT_ID)?;
    let trigger = f.trigger();
    within(failing.started.notified()).await;
    let mut out = vec![];
    assert_eq!(
        ops.source.lock().unwrap().poll_next(&mut out)?,
        InputStatus::NothingAvailable
    );
    assert!(out.is_empty());
    failing.resume.notify_one();
    let error = within(trigger).await.unwrap().unwrap_err();
    assert!(error.message.contains("coordinator snapshot failed"));
    assert!(f.triggers.is_empty());
    assert_eq!(
        db.0.lock().unwrap().aborted,
        [(INITIAL_CHECKPOINT_ID, vec![1])]
    );
    assert!(db.0.lock().unwrap().attempts.is_empty());
    ops.transfer(2)?;
    Ok(())
}

#[tokio::test]
async fn a_newer_durable_cut_keeps_earlier_published_retries_in_order() -> Result<()> {
    let db = Store::default();
    let saved = {
        let mut f = Fixture::new(Default::default())?;
        let ops = Operators::register(&f, &db)?;
        for value in 1..=2 {
            ops.transfer(value)?;
            db.0.lock().unwrap().fail_once = Some(ErrorCode::Network);
            f.complete(None).await?;
        }
        assert_eq!(db.0.lock().unwrap().attempts, [vec![1], vec![1]]);
        assert_eq!(ops.committer.lock().unwrap().pending().len(), 2);
        f.coordinator.latest_completed_checkpoint().unwrap()
    };
    let f = Fixture::new(Default::default())?;
    let ops = Operators::register(&f, &db)?;
    f.coordinator.restore_checkpoint(&saved)?;
    assert_eq!(db.0.lock().unwrap().visible, [1, 2]);
    assert_eq!(
        ops.committer.lock().unwrap().last_committed_checkpoint(),
        Some(saved.checkpoint_id)
    );
    ops.transfer(3)?;
    Ok(())
}

use super::{barrier, record, watermark};
use crate::{
    operators::{
        CommitterOperator, SinkWriterOperator, SourceCheckpointEvent, SourceOperator, WriterState,
    },
    StreamElement, StreamOperatorTestHarness, WatermarkEvent,
};
use flink_connectors::{
    Boundedness, CommitRequest, CommitStatus, Committer, InputStatus, ReaderOutput, Sink,
    SinkWriter, Source, SourceReader, SourceSplit, SplitAssignment, SplitEnumerator,
};
use flink_core::{OperatorID, StreamRecord, Watermark, WatermarkStatus};
use flink_state::CheckpointListener;
use parking_lot::Mutex;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use std::{collections::VecDeque, sync::Arc};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Split {
    id: String,
    next: i64,
    end: i64,
}

impl SourceSplit for Split {
    fn split_id(&self) -> &str {
        &self.id
    }
}

struct Enumerator(VecDeque<Split>);

impl SplitEnumerator for Enumerator {
    type Split = Split;
    type Checkpoint = VecDeque<Split>;

    fn handle_split_request(&mut self, subtask: u32) -> Result<SplitAssignment<Split>> {
        assert_eq!(subtask, 2);
        Ok(self
            .0
            .pop_front()
            .map_or(SplitAssignment::NoMoreSplits, SplitAssignment::Split))
    }

    fn add_splits_back(&mut self, splits: Vec<Split>, _: u32) -> Result<()> {
        for split in splits.into_iter().rev() {
            self.0.push_front(split);
        }
        Ok(())
    }

    fn snapshot_state(&self, _: u64) -> Result<Self::Checkpoint> {
        Ok(self.0.clone())
    }
}

#[derive(Default)]
struct Reader {
    splits: VecDeque<Split>,
    done: bool,
}

impl SourceReader<i64> for Reader {
    type Split = Split;

    fn poll_next(&mut self, output: &mut dyn ReaderOutput<i64>) -> Result<InputStatus> {
        let Some(split) = self.splits.front_mut() else {
            return Ok(if self.done {
                InputStatus::EndOfInput
            } else {
                InputStatus::NothingAvailable
            });
        };
        output.collect(split.next, Some(split.next * 10))?;
        split.next += 1;
        if split.next == split.end {
            self.splits.pop_front();
        }
        Ok(InputStatus::MoreAvailable)
    }
    fn add_splits(&mut self, splits: Vec<Split>) -> Result<()> {
        assert!(!self.done);
        self.splits.extend(splits);
        Ok(())
    }
    fn notify_no_more_splits(&mut self) -> Result<()> {
        assert!(!self.done);
        self.done = true;
        Ok(())
    }
    fn snapshot_state(&self, _: u64) -> Result<Vec<Split>> {
        Ok(self.splits.iter().cloned().collect())
    }
    fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

struct Ranges;
impl Source<i64> for Ranges {
    type Split = Split;
    type EnumCheckpoint = VecDeque<Split>;
    type Enumerator = Enumerator;
    type Reader = Reader;

    fn boundedness(&self) -> Boundedness {
        Boundedness::Bounded
    }
    fn create_reader(&self) -> Result<Reader> {
        Ok(Reader::default())
    }
    fn create_enumerator(&self) -> Result<Enumerator> {
        Ok(Enumerator(
            [1, 3]
                .map(|next| Split {
                    id: next.to_string(),
                    next,
                    end: next + 2,
                })
                .into(),
        ))
    }
    fn restore_enumerator(&self, checkpoint: Self::EnumCheckpoint) -> Result<Enumerator> {
        Ok(Enumerator(checkpoint))
    }
}

#[tokio::test]
async fn source_restores_offsets_and_unassigned_splits_at_the_frozen_barrier() -> Result<()> {
    let id = OperatorID::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let log = events.clone();
    let source = SourceOperator::new(id, Ranges, 2)
        .with_checkpoint_listener(move |event, _, _| log.lock().push(event));
    let mut h = StreamOperatorTestHarness::new(source);
    h.open(None)?;
    assert!(h.operator.request_split()?);
    h.operator.poll_next(&mut h.output)?;
    h.operator.emit_watermark(Watermark(10), &mut h.output)?;
    assert_eq!(h.output, [record(1, 10), watermark(10)]);
    let image = h.operator.snapshot_state(5)?;
    assert_eq!(image.enumerator.front().unwrap().split_id(), "3");
    assert_eq!(image.assigned_splits[0].next, 2);
    assert!(h.operator.reset_to_checkpoint(6, Some(image)).is_err());
    let frozen = h.snapshot(barrier(5))?;
    h.operator.poll_next(&mut h.output)?;
    h.operator.notify_checkpoint_complete(5)?;
    h.operator.notify_checkpoint_aborted(6)?;
    assert_eq!(
        *events.lock(),
        [
            SourceCheckpointEvent::Complete(5),
            SourceCheckpointEvent::Aborted(6)
        ]
    );
    let mut recovered = StreamOperatorTestHarness::new(SourceOperator::new(id, Ranges, 2));
    recovered.open(Some(frozen.await?))?;
    let source = &mut recovered.operator;
    let out = &mut recovered.output;
    source.emit_watermark(Watermark(9), out)?;
    assert!(out.is_empty());
    for _ in 0..3 {
        assert_eq!(source.poll_next(out)?, InputStatus::MoreAvailable);
    }
    assert_eq!(source.poll_next(out)?, InputStatus::EndOfInput);
    assert_eq!(source.poll_next(out)?, InputStatus::EndOfInput);
    assert_eq!(
        *out,
        [
            record(2, 20),
            record(3, 30),
            record(4, 40),
            watermark(i64::MAX)
        ]
    );
    Ok(())
}

#[test]
fn source_restores_no_more_splits_after_assigning_remaining_work() -> Result<()> {
    let mut source = SourceOperator::new(OperatorID::new(), Ranges, 2);
    let mut out = vec![];
    assert!(source.request_split()?);
    assert!(source.request_split()?);
    assert!(!source.request_split()?);
    source.emit_event(WatermarkEvent::Status(WatermarkStatus::Idle), &mut out)?;
    let state = source.snapshot_state(2)?;
    source.restore_state(state)?;
    source.emit_event(WatermarkEvent::Status(WatermarkStatus::Idle), &mut out)?;
    source.emit_event(WatermarkEvent::Status(WatermarkStatus::Active), &mut out)?;
    assert_eq!(
        out,
        [
            StreamElement::WatermarkStatus(WatermarkStatus::Idle),
            StreamElement::WatermarkStatus(WatermarkStatus::Active),
        ]
    );
    for _ in 0..4 {
        assert_eq!(source.poll_next(&mut out)?, InputStatus::MoreAvailable);
    }
    assert_eq!(source.poll_next(&mut out)?, InputStatus::EndOfInput);
    Ok(())
}

#[derive(Default)]
struct Writer {
    buffer: Vec<String>,
    sequence: u8,
    flushed: bool,
}

impl SinkWriter<String> for Writer {
    type Committable = String;

    fn write(&mut self, value: &String, timestamp: Option<i64>) -> Result<()> {
        assert_eq!(timestamp, Some(42));
        self.buffer.push(value.clone());
        self.flushed = false;
        Ok(())
    }
    fn flush(&mut self, _: bool) -> Result<()> {
        assert!(!self.flushed);
        self.flushed = true;
        Ok(())
    }
    fn prepare_commit(&mut self) -> Result<Vec<String>> {
        assert!(std::mem::take(&mut self.flushed));
        self.sequence += 1;
        Ok(std::mem::take(&mut self.buffer))
    }
    fn close(&mut self) -> Result<()> {
        self.buffer.clear();
        Ok(())
    }
}

struct Sequence;

impl WriterState<Writer> for Sequence {
    fn snapshot(&mut self, writer: &mut Writer, _: u64) -> Result<Vec<u8>> {
        Ok(vec![writer.sequence])
    }
    fn restore(&mut self, writer: &mut Writer, _: u64, bytes: &[u8]) -> Result<()> {
        writer.sequence = bytes[0];
        Ok(())
    }
}

#[derive(Default, Clone)]
struct Transactions(Arc<Mutex<Vec<Vec<String>>>>);

impl Committer<String> for Transactions {
    fn commit(&mut self, requests: &mut [CommitRequest<String>]) -> Result<()> {
        let mut attempts = self.0.lock();
        attempts.push(requests.iter().map(|r| r.committable.clone()).collect());
        for request in requests {
            request.status = match request.committable.as_str() {
                "retry" if attempts.len() == 1 => continue,
                "io" if attempts.len() == 1 => {
                    return Err(RhError::new(ErrorCode::Io, "temporary outage"))
                }
                "fatal" => return Err(RhError::new(ErrorCode::Fencing, "fenced")),
                "replay" => CommitStatus::AlreadyCommitted,
                _ => CommitStatus::Committed,
            };
        }
        Ok(())
    }
}

impl Sink<String> for Transactions {
    type Committable = String;
    type Writer = Writer;
    type Committer = Self;

    fn create_writer(&self) -> Result<Writer> {
        Ok(Writer::default())
    }
    fn create_committer(&self) -> Result<Option<Self>> {
        Ok(Some(self.clone()))
    }
}

fn input(value: &str) -> StreamRecord<String> {
    StreamRecord::with_timestamp(value.to_owned(), 42)
}

#[tokio::test]
async fn writer_prepares_once_and_only_the_committer_replays_a_durable_snapshot() -> Result<()> {
    let sink = Transactions::default();
    let writer =
        SinkWriterOperator::from_sink(OperatorID::new(), sink.clone())?.with_writer_state(Sequence);
    let mut writer = StreamOperatorTestHarness::new(writer);
    writer.open(None)?;
    writer.process_element(input("first"))?;
    let state = writer.snapshot(barrier(7))?.await?;
    let snapshot = writer.operator.snapshot_state(7)?;
    assert_eq!(snapshot.writer_state, [1]);
    assert_eq!(snapshot.batch.committables, ["first"]);
    let id = OperatorID::new();
    let mut committer = StreamOperatorTestHarness::new(CommitterOperator::new(id, sink.clone()));
    committer.open(None)?;
    committer.process_element(StreamRecord::new(snapshot.batch.clone()))?;
    committer.process_element(StreamRecord::new(snapshot.batch))?;
    let pending = committer.snapshot(barrier(7))?.await?;
    committer.operator.retry_pending_commits()?;
    assert!(sink.0.lock().is_empty());
    writer.process_element(input("discard me"))?;
    writer.open(Some(state))?;
    assert!(writer.operator.prepared_batch(7).is_none());
    assert!(writer.operator.snapshot_state(7).is_err());
    writer.process_element(input("second"))?;
    let next = writer.operator.snapshot_state(8)?;
    assert_eq!(next.batch.committables, ["second"]);
    assert_eq!(next.writer_state, [2]);

    let mut restored = StreamOperatorTestHarness::new(CommitterOperator::new(id, sink.clone()));
    restored.open(Some(pending))?;
    restored.operator.notify_checkpoint_complete(7)?;
    restored.process_element(StreamRecord::new(next.batch))?;
    assert_eq!(*sink.0.lock(), [vec!["first"]]);
    restored.operator.notify_checkpoint_complete(8)?;
    assert_eq!(*sink.0.lock(), [vec!["first"], vec!["second"]]);
    assert_eq!(restored.operator.last_committed_checkpoint(), Some(8));
    Ok(())
}

#[test]
fn abort_rolls_back_once_and_fences_late_delivery() -> Result<()> {
    let log = Arc::new(Mutex::new(Vec::new()));
    let trace = log.clone();
    let sink = Transactions::default();
    let mut operator =
        CommitterOperator::new(OperatorID::new(), sink.clone()).with_rollback(move |id, batch| {
            trace.lock().push((id, batch.to_vec()));
            Ok(())
        });
    let mut writer = SinkWriterOperator::new(OperatorID::new(), Writer::default());
    writer.write(&input("discard"))?;
    let batch = writer.snapshot_state(3)?.batch;
    operator.collect_committables(3, batch.committables.clone())?;
    writer.notify_checkpoint_aborted(3)?;
    operator.notify_checkpoint_aborted(3)?;
    operator.notify_checkpoint_aborted(3)?;
    assert!(writer.prepared_batch(3).is_none());
    operator.collect_committables(3, batch.committables)?;
    operator.notify_checkpoint_complete(3)?;
    operator.notify_checkpoint_complete(4)?;
    assert_eq!(*log.lock(), [(3, vec!["discard".to_string()])]);
    assert!(sink.0.lock().is_empty());
    Ok(())
}

#[test]
fn partial_success_only_retries_pending_requests_in_order_even_after_restart() -> Result<()> {
    for transient in ["retry", "io"] {
        let sink = Transactions::default();
        let id = OperatorID::new();
        let mut operator = CommitterOperator::new(id, sink.clone());
        operator.collect_committables(10, ["later".into()])?;
        operator.collect_committables(9, ["ok".into(), "replay".into(), transient.into()])?;
        operator.notify_checkpoint_complete(10)?;
        assert_eq!(operator.last_committed_checkpoint(), None);
        assert_eq!(operator.pending()[&9], [transient]);
        operator.notify_checkpoint_aborted(9)?;
        let state = operator.snapshot_state(11)?;
        let mut recovered = CommitterOperator::new(id, sink.clone());
        recovered.restore_state(state)?;
        recovered.retry_pending_commits()?;
        recovered.notify_checkpoint_complete(10)?;
        assert_eq!(
            *sink.0.lock(),
            [
                vec!["ok", "replay", transient],
                vec![transient],
                vec!["later"]
            ]
        );
        assert!(recovered.pending().is_empty());
        assert_eq!(recovered.last_committed_checkpoint(), Some(10));
    }
    Ok(())
}

#[test]
fn fatal_failure_rolls_back_only_open_transactions_and_stops_later_commits() -> Result<()> {
    let sink = Transactions::default();
    let log = Arc::new(Mutex::new(Vec::new()));
    let trace = log.clone();
    let mut operator =
        CommitterOperator::new(OperatorID::new(), sink.clone()).with_rollback(move |id, batch| {
            assert_eq!(id, 2);
            trace.lock().extend_from_slice(batch);
            Ok(())
        });
    operator.collect_committables(2, ["ok".into(), "fatal".into()])?;
    operator.collect_committables(3, ["later".into()])?;
    assert!(operator.notify_checkpoint_complete(3).is_err());
    assert!(operator.fatal_error().unwrap().contains("fenced"));
    assert!(operator.retry_pending_commits().is_err());
    assert!(operator.snapshot_state(4).is_err());
    assert_eq!(*log.lock(), ["fatal"]);
    assert_eq!(*sink.0.lock(), [vec!["ok", "fatal"]]);
    Ok(())
}

#[test]
fn global_transaction_ids_survive_recovery_and_duplicate_delivery_across_checkpoints() -> Result<()>
{
    let db = Transactions::default();
    let id = OperatorID::new();
    let new_committer =
        || CommitterOperator::new(id, db.clone()).with_transaction_id(String::clone);
    let mut committer = new_committer();
    committer.collect_committables(1, ["tx1".into(), "replay".into()])?;
    committer.collect_committables(2, ["tx1".into(), "tx2".into()])?;
    committer.notify_checkpoint_complete(1)?;
    let snapshot = committer.snapshot_state(2)?;
    let mut restored = new_committer();
    restored.restore_state(snapshot)?;
    restored.notify_checkpoint_complete(2)?;
    restored.collect_committables(3, ["tx1".into(), "replay".into(), "tx2".into()])?;
    restored.notify_checkpoint_complete(3)?;
    assert_eq!(*db.0.lock(), [vec!["tx1", "replay"], vec!["tx2"]]);
    assert_eq!(restored.last_committed_checkpoint(), Some(3));
    Ok(())
}

#[test]
fn reset_discards_speculative_work_and_does_not_authorize_the_restored_batch() -> Result<()> {
    let db = Transactions::default();
    let log = Arc::new(Mutex::new(Vec::new()));
    let trace = log.clone();
    let mut committer =
        CommitterOperator::new(OperatorID::new(), db.clone()).with_rollback(move |id, batch| {
            trace.lock().push((id, batch.to_vec()));
            Ok(())
        });
    committer.collect_committables(7, ["durable".into()])?;
    let saved = committer.snapshot_state(7)?;
    committer.collect_committables(8, ["speculative".into()])?;
    committer.restore_state(saved)?;
    assert_eq!(*log.lock(), [(8, vec!["speculative".to_owned()])]);
    committer.retry_pending_commits()?;
    assert!(db.0.lock().is_empty());
    committer.notify_checkpoint_complete(7)?;
    committer.notify_checkpoint_complete(8)?;
    assert_eq!(*db.0.lock(), [vec!["durable"]]);
    Ok(())
}

#[test]
fn rollback_failure_fences_commits_and_does_not_retry_the_aborted_batch() -> Result<()> {
    let db = Transactions::default();
    let mut committer = CommitterOperator::new(OperatorID::new(), db.clone())
        .with_rollback(|_, _| Err(RhError::new(ErrorCode::Io, "cleanup failed")));
    committer.collect_committables(4, ["discard".into()])?;
    assert!(committer.notify_checkpoint_aborted(4).is_err());
    assert!(committer.fatal_error().unwrap().contains("cleanup failed"));
    assert!(committer.notify_checkpoint_complete(5).is_err());
    assert!(committer.pending().is_empty());
    assert!(db.0.lock().is_empty());
    Ok(())
}

use super::*;
use crate::checkpoint::{
    CommitRequest, Committable, Committer, OperatorCoordinator,
    OperatorCoordinatorCheckpointContext,
};
use flink_state::{dispose_savepoint, load_savepoint, FsCompletedCheckpointStore};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::sync::Mutex;

const OTHER: OperatorID = OperatorID::from_bytes([1; 16]);

#[derive(Debug, PartialEq, Eq)]
enum Event {
    Snapshot(u8, u64),
    CancelTrigger(u8, u64),
    Completed(u8, u64),
    Aborted(u8, u64),
    Reset(u8, u64, Option<Vec<u8>>),
    Commit(u8, u64, String, u32, Vec<u8>),
    Rollback(u8, u64),
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<Event>>>);

impl Log {
    fn record(&self, event: Event) {
        self.0.lock().unwrap().push(event);
    }

    fn take(&self) -> Vec<Event> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

struct Enumerator {
    label: u8,
    log: Log,
    failure: bool,
}

#[async_trait]
impl OperatorCoordinator for Enumerator {
    async fn checkpoint_coordinator(&self, id: u64) -> Result<Vec<u8>> {
        self.log.record(Event::Snapshot(self.label, id));
        if self.failure {
            return Err(RhError::new(ErrorCode::State, "enumerator snapshot failed"));
        }
        Ok(vec![self.label, 0, 255])
    }

    fn abort_current_triggering(&self, id: u64) {
        self.log.record(Event::CancelTrigger(self.label, id));
    }

    fn notify_checkpoint_complete(&self, id: u64) {
        self.log.record(Event::Completed(self.label, id));
    }

    fn notify_checkpoint_aborted(&self, id: u64) {
        self.log.record(Event::Aborted(self.label, id));
    }

    fn reset_to_checkpoint(&self, id: u64, state: Option<&[u8]>) -> Result<()> {
        self.log
            .record(Event::Reset(self.label, id, state.map(<[u8]>::to_vec)));
        Ok(())
    }
}

struct Transactions {
    log: Log,
    label: u8,
}

impl Committer for Transactions {
    fn commit(&mut self, requests: &mut [&mut dyn CommitRequest]) -> Result<()> {
        for request in requests {
            let retry = request.number_of_retries();
            self.log.record(Event::Commit(
                self.label,
                request.checkpoint_id(),
                request.transaction_id().to_owned(),
                retry,
                request.payload().to_owned(),
            ));
            match request.transaction_id() {
                "retry" if retry == 0 => request.update_and_retry_later(vec![42]),
                "blocked" if retry < 2 => request.retry_later(),
                "replay" => request.already_committed(),
                "fatal" => request.fail_fatally("transaction fenced"),
                "io" => return Err(RhError::new(ErrorCode::Io, "connection lost")),
                _ => {}
            }
        }
        Ok(())
    }

    fn abort_pending(&mut self, checkpoint_id: u64) -> Result<()> {
        self.log.record(Event::Rollback(self.label, checkpoint_id));
        Ok(())
    }
}

impl Log {
    fn source(
        &self,
        coordinator: &DefaultCheckpointCoordinator,
        operator: OperatorID,
        label: u8,
    ) -> Result<()> {
        coordinator.register_operator_coordinator(
            operator,
            Arc::new(Enumerator {
                label,
                log: self.clone(),
                failure: false,
            }),
        )
    }

    fn sink(
        &self,
        coordinator: &DefaultCheckpointCoordinator,
        operator: OperatorID,
        label: u8,
    ) -> Result<()> {
        coordinator.register_committer(
            operator,
            Box::new(Transactions {
                log: self.clone(),
                label,
            }),
        )
    }
}

fn committed(label: u8, checkpoint_id: u64, transaction: &str) -> Event {
    Event::Commit(label, checkpoint_id, transaction.into(), 0, vec![])
}

#[tokio::test]
async fn source_snapshot_precedes_barriers_and_shares_task_state_on_restore() -> Result<()> {
    let mut f = Fixture::new(Default::default())?;
    let c = f.coordinator.clone();
    let log = Log::default();
    log.source(&c, OPERATOR, 1)?;
    assert!(log.source(&c, OPERATOR, 2).is_err());
    let trigger = f.trigger();
    let id = f.next_barrier().await.id;
    assert_eq!(log.take(), [Event::Snapshot(1, id)]);
    assert!(c.unregister_operator_coordinator(OPERATOR).is_err());
    assert!(c.receive_acknowledge_message(state_ack(id, LEFT, "subtask"))?);
    assert!(c.receive_acknowledge_message(ack(id, SOURCE))?);
    assert!(log.take().is_empty());
    assert!(c.receive_acknowledge_message(ack(id, RIGHT))?);
    let completed = within(trigger).await.unwrap()?;
    assert_eq!(log.take(), [Event::Completed(1, id)]);
    assert_eq!(
        OperatorCoordinatorCheckpointContext::state(&completed, OPERATOR)?,
        Some(&[1, 0, 255][..])
    );
    let state = &completed.operator_states[&OPERATOR][&SubtaskIndex(0)];
    assert!(
        matches!(&state.managed_operator_state[0].delegate, StreamStateHandle::Inline(bytes) if bytes == "subtask")
    );
    log.source(&c, OTHER, 2)?;
    c.restore_checkpoint(&completed)?;
    assert_eq!(
        log.take(),
        [
            Event::Reset(1, id, Some(vec![1, 0, 255])),
            Event::Reset(2, id, None),
        ]
    );
    assert!(c.unregister_operator_coordinator(OPERATOR)?);
    assert!(!c.unregister_operator_coordinator(OPERATOR)?);
    let trigger = f.trigger();
    let id = f.next_barrier().await.id;
    f.acknowledge_all(id)?;
    within(trigger).await.unwrap()?;
    assert_eq!(
        log.take(),
        [Event::Snapshot(2, id), Event::Completed(2, id)]
    );
    Ok(())
}

#[tokio::test]
async fn snapshot_failure_cancels_all_coordinators_before_any_task_barrier() -> Result<()> {
    let f = Fixture::new(Default::default())?;
    let c = &f.coordinator;
    let log = Log::default();
    log.source(c, OPERATOR, 1)?;
    c.register_operator_coordinator(
        OTHER,
        Arc::new(Enumerator {
            log: log.clone(),
            label: 2,
            failure: true,
        }),
    )?;
    for (id, savepoint) in [(1, false), (2, true)] {
        let result = if savepoint {
            c.trigger_savepoint(None).await
        } else {
            c.trigger_checkpoint(false).await
        };
        assert_eq!(result.unwrap_err().code(), ErrorCode::State);
        assert_eq!(
            log.take(),
            [
                Event::Snapshot(1, id),
                Event::Snapshot(2, id),
                Event::CancelTrigger(1, id),
                Event::CancelTrigger(2, id),
                Event::Aborted(1, id),
                Event::Aborted(2, id),
            ]
        );
        assert_eq!(c.pending_checkpoint_count(), 0);
        assert!(f.triggers.is_empty());
    }
    assert_eq!(c.failed_checkpoint_count(), 2);
    assert!(f.retained_ids().is_empty());
    assert!(c.latest_savepoint().is_none());
    Ok(())
}

#[tokio::test]
async fn multiple_sources_and_sinks_wait_for_both_ack_and_trigger_success() -> Result<()> {
    let mut f = Fixture::new(Default::default())?;
    let c = f.coordinator.clone();
    let log = Log::default();
    log.source(&c, OPERATOR, 1)?;
    log.source(&c, OTHER, 2)?;
    log.sink(&c, OPERATOR, 1)?;
    log.sink(&c, OTHER, 2)?;
    assert!(log.sink(&c, OPERATOR, 3).is_err());
    assert!(c.stage_committables(OPERATOR, 1, ["early"]).is_err());
    let trigger = f.trigger();
    let rpc = within(f.triggers.recv()).await.unwrap();
    let id = rpc.barrier.id;
    c.stage_committables(OPERATOR, id, ["a", "b"])?;
    c.stage_committables(OPERATOR, id, ["b"])?;
    c.stage_committables(OTHER, id, ["c"])?;
    f.acknowledge_all(id)?;
    assert_eq!(log.take(), [Event::Snapshot(1, id), Event::Snapshot(2, id)]);
    assert!(f.retained_ids().is_empty());
    c.retry_pending_committables(OPERATOR)?;
    assert!(log.take().is_empty());
    rpc.reply.send(Ok(())).unwrap();
    within(trigger).await.unwrap()?;
    assert_eq!(
        log.take(),
        [
            Event::Completed(1, id),
            Event::Completed(2, id),
            committed(2, id, "c"),
            committed(1, id, "a"),
            committed(1, id, "b"),
        ]
    );
    assert_eq!(f.retained_ids(), [id]);
    assert!(!c.receive_acknowledge_message(ack(id, LEFT))?);
    assert!(c.stage_committables(OPERATOR, id, ["late"]).is_err());
    c.retry_pending_committables(OPERATOR)?;
    assert!(log.take().is_empty());
    let status = c.committer_status(OPERATOR).unwrap();
    assert_eq!(status.last_committed_checkpoint, Some(id));
    assert_eq!(status.committed, 2);
    assert!(status.pending.is_empty());
    assert!(c.unregister_committer(OPERATOR)?);
    assert!(c.committer_status(OPERATOR).is_none());
    Ok(())
}

#[tokio::test]
async fn partial_commit_retries_only_unfinished_transactions_in_checkpoint_order() -> Result<()> {
    let mut f = Fixture::new(Default::default())?;
    let c = f.coordinator.clone();
    let log = Log::default();
    log.sink(&c, OPERATOR, 1)?;
    let trigger = f.trigger();
    let id = f.next_barrier().await.id;
    c.stage_committables(OPERATOR, id, ["ok", "retry", "replay", "blocked"])?;
    f.acknowledge_all(id)?;
    within(trigger).await.unwrap()?;
    let status = c.committer_status(OPERATOR).unwrap();
    assert_eq!(status.last_committed_checkpoint, None);
    assert_eq!(status.last_completed_checkpoint, Some(id));
    assert_eq!(
        (status.committed, status.already_committed, status.retries),
        (1, 1, 2)
    );
    assert_eq!(status.pending.len(), 2);
    assert!(status.pending.iter().all(|p| p.number_of_retries == 1));
    assert!(c.unregister_committer(OPERATOR).is_err());
    assert_eq!(
        log.take(),
        [
            committed(1, id, "ok"),
            committed(1, id, "retry"),
            committed(1, id, "replay"),
            committed(1, id, "blocked"),
        ]
    );

    let trigger = f.trigger();
    let next = f.next_barrier().await.id;
    c.stage_committables(OPERATOR, next, ["later"])?;
    f.acknowledge_all(next)?;
    within(trigger).await.unwrap()?;
    assert_eq!(
        log.take(),
        [
            Event::Commit(1, id, "retry".into(), 1, vec![42]),
            Event::Commit(1, id, "blocked".into(), 1, vec![]),
        ]
    );
    c.retry_pending_committables(OPERATOR)?;
    c.retry_pending_committables(OPERATOR)?;
    assert_eq!(
        log.take(),
        [
            Event::Commit(1, id, "blocked".into(), 2, vec![]),
            committed(1, next, "later"),
        ]
    );
    let status = c.committer_status(OPERATOR).unwrap();
    assert_eq!(status.last_committed_checkpoint, Some(next));
    assert_eq!(
        (status.committed, status.already_committed, status.retries),
        (4, 1, 3)
    );
    assert!(status.pending.is_empty());
    Ok(())
}

#[tokio::test]
async fn fatal_and_batch_errors_rollback_once_without_revoking_durability() -> Result<()> {
    for (transaction, cause) in [("fatal", "transaction fenced"), ("io", "connection lost")] {
        let mut f = Fixture::new(Default::default())?;
        let c = f.coordinator.clone();
        let log = Log::default();
        log.source(&c, OPERATOR, 1)?;
        log.sink(&c, OTHER, 2)?;
        log.sink(&c, OPERATOR, 1)?;
        let trigger = f.trigger();
        let id = f.next_barrier().await.id;
        c.stage_committables(OTHER, id, ["replay", transaction])?;
        c.stage_committables(OPERATOR, id, ["independent"])?;
        f.acknowledge_all(id)?;
        let error = within(trigger).await.unwrap().unwrap_err();
        assert!(error.message.contains(cause));
        assert_eq!(f.retained_ids(), [id]);
        assert_eq!(c.failed_checkpoint_count(), 0);
        assert!(c.retry_pending_committables(OTHER).is_err());
        assert_eq!(
            log.take(),
            [
                Event::Snapshot(1, id),
                Event::Completed(1, id),
                committed(2, id, "replay"),
                committed(2, id, transaction),
                Event::Rollback(2, id),
                committed(1, id, "independent"),
            ]
        );
        let status = c.committer_status(OTHER).unwrap();
        assert!(status.fatal_error.unwrap().contains(cause));
        assert!(status.last_rollback.unwrap().reason.contains(cause));
        assert_eq!(status.last_committed_checkpoint, None);
        assert_eq!(status.already_committed, 1);
        assert!(status.pending.is_empty());
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn timeout_decline_cancel_and_shutdown_only_roll_back_their_own_transactions() -> Result<()> {
    let mut f = Fixture::new(CheckpointCoordinatorConfig {
        checkpoint_timeout: Duration::from_secs(1),
        ..Default::default()
    })?;
    let c = f.coordinator.clone();
    let log = Log::default();
    log.source(&c, OPERATOR, 1)?;
    log.sink(&c, OPERATOR, 1)?;
    for reason in ["timed out", "declined", "cancelled", "shut down"] {
        let trigger = f.trigger();
        let id = f.next_barrier().await.id;
        c.stage_committables(OPERATOR, id, ["prepared"])?;
        tokio::task::yield_now().await;
        match reason {
            "timed out" => tokio::time::advance(Duration::from_secs(2)).await,
            "declined" => {
                c.receive_decline_message(id, SOURCE, RhError::new(ErrorCode::State, reason))?
            }
            "cancelled" => c.abort_pending_checkpoints(RhError::new(ErrorCode::Cancelled, reason)),
            _ => c.shutdown(JobStatus::Canceled).await?,
        }
        assert!(within(trigger)
            .await
            .unwrap()
            .unwrap_err()
            .message
            .contains(reason));
        assert!(!c.receive_acknowledge_message(ack(id, SOURCE))?);
        assert!(c.stage_committables(OPERATOR, id, ["late"]).is_err());
        assert_eq!(
            log.take(),
            [
                Event::Snapshot(1, id),
                Event::Aborted(1, id),
                Event::Rollback(1, id),
            ]
        );
        let status = c.committer_status(OPERATOR).unwrap();
        assert!(status.pending.is_empty());
        assert_eq!(status.last_committed_checkpoint, None);
        let rollback = status.last_rollback.unwrap();
        assert_eq!(rollback.checkpoint_id, id);
        assert!(rollback.reason.contains(reason));
        assert!(rollback.rollback_error.is_none());
    }
    assert_eq!(c.failed_checkpoint_count(), 4);
    assert!(f.retained_ids().is_empty());
    Ok(())
}

#[tokio::test]
async fn dropping_a_client_trigger_rolls_back_before_a_late_ack_can_commit() -> Result<()> {
    let mut f = Fixture::new(Default::default())?;
    let c = f.coordinator.clone();
    let log = Log::default();
    log.sink(&c, OPERATOR, 1)?;
    let trigger = f.trigger();
    let id = f.next_barrier().await.id;
    c.stage_committables(OPERATOR, id, ["prepared"])?;
    trigger.abort();
    assert!(within(trigger).await.unwrap_err().is_cancelled());
    assert!(!c.receive_acknowledge_message(ack(id, SOURCE))?);
    c.shutdown(JobStatus::Canceled).await?;
    assert_eq!(log.take(), [Event::Rollback(1, id)]);
    Ok(())
}

#[tokio::test]
async fn subsumption_excludes_the_older_checkpoint_from_commit_and_recovery() -> Result<()> {
    let mut f = Fixture::new(CheckpointCoordinatorConfig {
        max_concurrent_checkpoints: 2,
        ..Default::default()
    })?;
    let c = f.coordinator.clone();
    let log = Log::default();
    log.source(&c, OPERATOR, 1)?;
    log.sink(&c, OPERATOR, 1)?;
    let old = f.trigger();
    let first = f.next_barrier().await.id;
    c.stage_committables(OPERATOR, first, ["unconfirmed"])?;
    let new = f.trigger();
    let second = f.next_barrier().await.id;
    c.stage_committables(OPERATOR, second, ["confirmed"])?;
    f.acknowledge_all(second)?;
    let saved = within(new).await.unwrap()?;
    assert!(within(old)
        .await
        .unwrap()
        .unwrap_err()
        .message
        .contains("subsumed"));
    assert!(!c.receive_acknowledge_message(ack(first, SOURCE))?);
    assert_eq!(
        log.take(),
        [
            Event::Snapshot(1, first),
            Event::Snapshot(1, second),
            Event::Aborted(1, first),
            Event::Rollback(1, first),
            Event::Completed(1, second),
            committed(1, second, "confirmed"),
        ]
    );
    let restored = Fixture::new(Default::default())?;
    log.sink(&restored.coordinator, OPERATOR, 1)?;
    restored.coordinator.restore_checkpoint(&saved)?;
    assert_eq!(log.take(), [committed(1, second, "confirmed")]);
    assert_eq!(restored.counter.get(), second + 1);
    Ok(())
}

struct RejectPublication;

impl CompletedCheckpointStore for RejectPublication {
    fn add_checkpoint_and_subsume_oldest_one(
        &self,
        _: Arc<CompletedCheckpoint>,
    ) -> Result<Option<Arc<CompletedCheckpoint>>> {
        Err(RhError::new(ErrorCode::Io, "index publication failed"))
    }

    fn all_checkpoints(&self) -> Vec<Arc<CompletedCheckpoint>> {
        vec![]
    }

    fn max_number_of_retained_checkpoints(&self) -> usize {
        1
    }

    fn shutdown(&self, _: JobStatus) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn publication_failure_after_all_acks_aborts_instead_of_committing() -> Result<()> {
    let mut f = Fixture::with_store(Default::default(), Arc::new(RejectPublication))?;
    let c = f.coordinator.clone();
    let log = Log::default();
    log.source(&c, OPERATOR, 1)?;
    log.sink(&c, OPERATOR, 1)?;
    for savepoint in [false, true] {
        let owner = c.clone();
        let trigger = if savepoint {
            tokio::spawn(async move { owner.trigger_savepoint(None).await })
        } else {
            f.trigger()
        };
        let rpc = within(f.triggers.recv()).await.unwrap();
        let id = rpc.barrier.id;
        c.stage_committables(OPERATOR, id, ["prepared"])?;
        f.acknowledge_all(id)?;
        rpc.reply.send(Ok(())).unwrap();
        let error = within(trigger).await.unwrap().unwrap_err();
        assert!(error.message.contains(if savepoint {
            "does not support savepoints"
        } else {
            "index publication failed"
        }));
        assert_eq!(
            log.take(),
            [
                Event::Snapshot(1, id),
                Event::Aborted(1, id),
                Event::Rollback(1, id),
            ]
        );
    }
    assert_eq!(c.failed_checkpoint_count(), 2);
    assert!(c.latest_savepoint().is_none());
    assert!(c.latest_completed_checkpoint().is_none());
    Ok(())
}

struct Transaction(&'static str, Vec<u8>);

impl Committable for Transaction {
    fn transaction_id(&self) -> &str {
        self.0
    }

    fn payload(&self) -> &[u8] {
        &self.1
    }
}

#[tokio::test]
async fn filesystem_recovery_replays_commit_handles_and_restores_coordinator_bytes() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("flink-v2-{}", JobID::new()));
    let open =
        || FsCompletedCheckpointStore::new(Arc::new(LocalFileSystem), FsPath::new(&dir), JOB, 1);
    let log = Log::default();
    let id = {
        let mut f = Fixture::with_store(Default::default(), Arc::new(open()?))?;
        let c = f.coordinator.clone();
        log.source(&c, OPERATOR, 1)?;
        log.sink(&c, OPERATOR, 1)?;
        let trigger = f.trigger();
        let id = f.next_barrier().await.id;
        c.stage_committables(OPERATOR, id, [Transaction("replay", vec![0, 255])])?;
        assert!(c
            .stage_committables(
                OPERATOR,
                id,
                [
                    Transaction("unexpected", vec![]),
                    Transaction("replay", vec![1]),
                ]
            )
            .is_err());
        f.acknowledge_all(id)?;
        within(trigger).await.unwrap()?;
        assert_eq!(
            log.take(),
            [
                Event::Snapshot(1, id),
                Event::Completed(1, id),
                Event::Commit(1, id, "replay".into(), 0, vec![0, 255]),
            ]
        );
        id
    };

    let f = Fixture::with_store(Default::default(), Arc::new(open()?))?;
    let c = &f.coordinator;
    log.source(c, OPERATOR, 1)?;
    log.sink(c, OPERATOR, 1)?;
    let loaded = c.latest_completed_checkpoint().unwrap();
    c.restore_checkpoint(&loaded)?;
    c.retry_pending_committables(OPERATOR)?;
    assert_eq!(
        log.take(),
        [
            Event::Reset(1, id, Some(vec![1, 0, 255])),
            Event::Commit(1, id, "replay".into(), 0, vec![0, 255]),
        ]
    );
    let status = c.committer_status(OPERATOR).unwrap();
    assert_eq!((status.committed, status.already_committed), (0, 1));
    assert_eq!(status.last_committed_checkpoint, Some(id));
    assert_eq!(f.counter.get(), id + 1);
    std::fs::remove_dir_all(dir)?;
    Ok(())
}

#[tokio::test]
async fn intermediate_savepoint_defers_side_effects_until_checkpoint_or_restore() -> Result<()> {
    let mut f = Fixture::new(Default::default())?;
    let c = f.coordinator.clone();
    let log = Log::default();
    log.source(&c, OPERATOR, 1)?;
    log.sink(&c, OPERATOR, 1)?;
    let owner = c.clone();
    let trigger = tokio::spawn(async move { owner.trigger_savepoint(None).await });
    let first = f.next_barrier().await.id;
    c.stage_committables(OPERATOR, first, ["prepared"])?;
    f.acknowledge_all(first)?;
    let saved = within(trigger).await.unwrap()?;
    let location = FsPath::new(&saved.external_pointer);
    c.retry_pending_committables(OPERATOR)?;
    assert_eq!(log.take(), [Event::Snapshot(1, first)]);
    assert!(f.retained_ids().is_empty());
    assert_eq!(
        c.committer_status(OPERATOR)
            .unwrap()
            .last_completed_checkpoint,
        None
    );

    let trigger = f.trigger();
    let second = f.next_barrier().await.id;
    c.stage_committables(OPERATOR, second, ["next"])?;
    f.acknowledge_all(second)?;
    within(trigger).await.unwrap()?;
    assert_eq!(
        log.take(),
        [
            Event::Snapshot(1, second),
            Event::Completed(1, second),
            committed(1, first, "prepared"),
            committed(1, second, "next"),
        ]
    );

    let recovered = Fixture::new(Default::default())?;
    log.source(&recovered.coordinator, OPERATOR, 1)?;
    log.sink(&recovered.coordinator, OPERATOR, 1)?;
    recovered
        .coordinator
        .restore_savepoint(&LocalFileSystem, &location)?;
    assert_eq!(
        log.take(),
        [
            Event::Reset(1, first, Some(vec![1, 0, 255])),
            committed(1, first, "prepared"),
        ]
    );
    dispose_savepoint(&LocalFileSystem, &location)
}

#[tokio::test]
async fn stop_with_savepoint_resolves_sink_retries_before_stopping_tasks() -> Result<()> {
    for drain in [false, true] {
        let mut f = Fixture::new(Default::default())?;
        let c = f.coordinator.clone();
        let log = Log::default();
        log.source(&c, OPERATOR, 1)?;
        log.sink(&c, OPERATOR, 1)?;
        let owner = c.clone();
        let trigger = tokio::spawn(async move { owner.stop_with_savepoint(None, drain).await });
        let id = f.next_barrier().await.id;
        c.stage_committables(OPERATOR, id, ["retry", "ok"])?;
        f.acknowledge_all(id)?;
        let saved = within(trigger).await.unwrap()?;
        let location = FsPath::new(&saved.external_pointer);
        assert_eq!(
            load_savepoint(&LocalFileSystem, &location)?.checkpoint_id,
            id
        );
        assert_eq!(
            log.take(),
            [
                Event::Snapshot(1, id),
                Event::Completed(1, id),
                committed(1, id, "retry"),
                committed(1, id, "ok"),
                Event::Commit(1, id, "retry".into(), 1, vec![42]),
            ]
        );
        let status = c.committer_status(OPERATOR).unwrap();
        assert_eq!(status.last_committed_checkpoint, Some(id));
        assert!(status.pending.is_empty());
        assert_eq!(f.notifications.len(), 5);
        assert!(c.trigger_checkpoint(false).await.is_err());
        dispose_savepoint(&LocalFileSystem, &location)?;
    }
    Ok(())
}

//! Checkpoint-ordered Sink V2 commit. Pending requests are the connector's
//! per-transaction retry signal. A crash after external I/O but before the next
//! snapshot requires an idempotent connector (CommitStatus::AlreadyCommitted).
use super::{checkpoint_error, persist, restore_one, CommittableBatch};
use crate::{OneInputStreamOperator, Output, StreamOperator};
use flink_connectors::sink::{CommitRequest, CommitStatus, Committer};
use flink_core::{OperatorID, StateFuture, StreamRecord};
use flink_network::CheckpointBarrier;
use flink_state::{CheckpointListener, CheckpointStreamFactory, OperatorSubtaskState};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

const STATE_NAME: &str = "committer-operator-v1";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CommitterSnapshot<C> {
    pub checkpoint_id: u64,
    pub pending: BTreeMap<u64, Vec<C>>,
    pub last_completed_checkpoint: Option<u64>,
    pub last_committed_checkpoint: Option<u64>,
    pub committed_transactions: BTreeSet<String>,
}

type Rollback<C> = Box<dyn FnMut(u64, &[C]) -> Result<()> + Send>;

pub struct CommitterOperator<C, K> {
    id: OperatorID,
    committer: K,
    pending: BTreeMap<u64, Vec<C>>,
    aborted: BTreeSet<u64>,
    completed: Option<u64>,
    committed: Option<u64>,
    fatal_error: Option<String>,
    rollback: Option<Rollback<C>>,
    retryable: fn(&RhError) -> bool,
    transaction_id: Option<fn(&C) -> String>,
    committed_transactions: BTreeSet<String>,
}

impl<C, K: Committer<C>> CommitterOperator<C, K> {
    pub fn new(id: OperatorID, committer: K) -> Self {
        Self {
            id,
            committer,
            pending: BTreeMap::new(),
            aborted: BTreeSet::new(),
            completed: None,
            committed: None,
            fatal_error: None,
            rollback: None,
            transaction_id: None,
            committed_transactions: BTreeSet::new(),
            retryable: |error| {
                matches!(
                    error.code(),
                    ErrorCode::Network | ErrorCode::Rpc | ErrorCode::Io | ErrorCode::Backpressure
                )
            },
        }
    }

    /// Sink V2 exposes no native abort method. Supply an idempotent cleanup
    /// hook for external resources that outlive their writer.
    pub fn with_rollback(
        mut self,
        rollback: impl FnMut(u64, &[C]) -> Result<()> + Send + 'static,
    ) -> Self {
        self.rollback = Some(Box::new(rollback));
        self
    }

    pub fn with_retry_policy(mut self, retryable: fn(&RhError) -> bool) -> Self {
        self.retryable = retryable;
        self
    }

    /// Opt into deduplication across checkpoints for connectors with globally
    /// unique transaction IDs. Keep only IDs, never historical payloads. The
    /// default uses checkpoint-scoped identities and connector replay detection.
    pub fn with_transaction_id(mut self, key: fn(&C) -> String) -> Self {
        self.transaction_id = Some(key);
        self
    }

    pub fn last_completed_checkpoint(&self) -> Option<u64> {
        self.completed
    }

    pub fn last_committed_checkpoint(&self) -> Option<u64> {
        self.committed
    }

    pub fn fatal_error(&self) -> Option<&str> {
        self.fatal_error.as_deref()
    }

    pub fn pending(&self) -> &BTreeMap<u64, Vec<C>> {
        &self.pending
    }

    fn check_healthy(&self) -> Result<()> {
        match &self.fatal_error {
            Some(error) => Err(checkpoint_error(error)),
            None => Ok(()),
        }
    }

    /// Multiple writers may contribute to the same checkpoint. The complete
    /// committable identifies a transaction within that checkpoint.
    pub fn collect_committables(
        &mut self,
        id: u64,
        committables: impl IntoIterator<Item = C>,
    ) -> Result<()>
    where
        C: PartialEq,
    {
        self.check_healthy()?;
        if self.completed >= Some(id) || self.aborted.contains(&id) {
            return Ok(());
        }
        let batch = self.pending.entry(id).or_default();
        if let Some(key) = self.transaction_id {
            let mut seen: BTreeSet<_> = batch.iter().map(key).collect();
            for c in committables {
                let tx = key(&c);
                if !self.committed_transactions.contains(&tx) && seen.insert(tx) {
                    batch.push(c);
                }
            }
        } else {
            for c in committables {
                if !batch.contains(&c) {
                    batch.push(c);
                }
            }
        }
        Ok(())
    }

    pub fn snapshot_state(&self, checkpoint_id: u64) -> Result<CommitterSnapshot<C>>
    where
        C: Clone,
    {
        self.check_healthy()?;
        if self.completed > Some(checkpoint_id) || self.aborted.contains(&checkpoint_id) {
            return Err(checkpoint_error("stale or aborted committer checkpoint"));
        }
        Ok(CommitterSnapshot {
            checkpoint_id,
            pending: self
                .pending
                .range(..=checkpoint_id)
                .map(|(&id, batch)| (id, batch.clone()))
                .collect(),
            last_completed_checkpoint: self.completed,
            last_committed_checkpoint: self.committed,
            committed_transactions: self.committed_transactions.clone(),
        })
    }

    /// Restore the original authorization watermark. Only the caller that
    /// knows the image is durable may complete the snapshot's own checkpoint.
    pub fn restore_state(&mut self, mut snapshot: CommitterSnapshot<C>) -> Result<()> {
        if snapshot.last_committed_checkpoint > snapshot.last_completed_checkpoint
            || snapshot.last_completed_checkpoint > Some(snapshot.checkpoint_id)
            || snapshot.pending.keys().any(|&id| {
                id > snapshot.checkpoint_id || Some(id) <= snapshot.last_committed_checkpoint
            })
        {
            return Err(checkpoint_error("inconsistent committer checkpoint"));
        }
        if self.transaction_id.is_none() && !snapshot.committed_transactions.is_empty() {
            return Err(checkpoint_error(
                "missing transaction ID function on restore",
            ));
        }
        // In-place recovery can still own speculative work from after the cut.
        // A published transaction must never be rolled back on reset.
        let abandoned: Vec<_> = self
            .pending
            .keys()
            .copied()
            .filter(|&id| id > snapshot.checkpoint_id && Some(id) > self.completed)
            .collect();
        for id in abandoned {
            self.notify_checkpoint_aborted(id)?;
        }
        self.committed_transactions
            .extend(snapshot.committed_transactions);
        self.committed = self.committed.max(snapshot.last_committed_checkpoint);
        snapshot.pending.retain(|&id, _| Some(id) > self.committed);
        self.pending = snapshot.pending;
        self.completed = self.committed.max(snapshot.last_completed_checkpoint);
        self.aborted.clear();
        self.fatal_error = None;
        Ok(())
    }

    fn take_pending(&mut self, id: u64) -> Vec<C> {
        let mut batch = self.pending.remove(&id).unwrap_or_default();
        // An earlier batch may have committed since collection.
        if let Some(key) = self.transaction_id {
            batch.retain(|c| !self.committed_transactions.contains(&key(c)));
        }
        batch
    }

    fn rollback(&mut self, id: u64, batch: &[C]) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        if let Some(rollback) = &mut self.rollback {
            if let Err(error) = rollback(id, batch) {
                let reason = format!("rollback of checkpoint {id} failed: {error}");
                self.fatal_error = Some(reason.clone());
                return Err(checkpoint_error(reason));
            }
        }
        Ok(())
    }

    pub fn retry_pending_commits(&mut self) -> Result<()> {
        self.check_healthy()?;
        while let Some((&id, _)) = self.pending.first_key_value() {
            if Some(id) > self.completed {
                break;
            }
            let batch = self.take_pending(id);
            let mut requests: Vec<_> = batch.into_iter().map(CommitRequest::new).collect();
            if !requests.is_empty() {
                let result = self.committer.commit(&mut requests);
                let mut remaining = Vec::new();
                for request in requests {
                    match request.status {
                        CommitStatus::Pending => remaining.push(request.committable),
                        CommitStatus::Committed | CommitStatus::AlreadyCommitted => {
                            if let Some(key) = self.transaction_id {
                                self.committed_transactions
                                    .insert(key(&request.committable));
                            }
                        }
                    }
                }
                if let Err(error) = result {
                    if !(self.retryable)(&error) {
                        let mut reason = format!("commit of checkpoint {id} failed: {error}");
                        if let Err(rollback) = self.rollback(id, &remaining) {
                            reason.push_str(&format!(", {rollback}"));
                        }
                        self.fatal_error = Some(reason.clone());
                        return Err(checkpoint_error(reason));
                    }
                }
                if !remaining.is_empty() {
                    self.pending.insert(id, remaining);
                    // Never let a later checkpoint overtake a partially committed batch.
                    break;
                }
            }
            self.committed = Some(id);
        }
        Ok(())
    }
}

impl<C, K: Committer<C>> CheckpointListener for CommitterOperator<C, K> {
    fn notify_checkpoint_complete(&mut self, id: u64) -> Result<()> {
        self.check_healthy()?;
        if self.aborted.contains(&id) {
            return Ok(());
        }
        self.completed = self.completed.max(Some(id));
        self.aborted.retain(|&key| key > id);
        self.retry_pending_commits()
    }

    fn notify_checkpoint_aborted(&mut self, id: u64) -> Result<()> {
        if Some(id) <= self.completed || !self.aborted.insert(id) {
            return Ok(());
        }
        let batch = self.take_pending(id);
        self.rollback(id, &batch)
    }
}

impl<C, K> StreamOperator for CommitterOperator<C, K>
where
    C: Clone + Serialize + DeserializeOwned,
    K: Committer<C>,
{
    type Output = ();

    fn operator_id(&self) -> OperatorID {
        self.id
    }
    fn initialize_state(&mut self, state: Option<OperatorSubtaskState>) -> Result<()> {
        if let Some(snapshot) = restore_one::<CommitterSnapshot<C>>(state, STATE_NAME)? {
            let id = snapshot.checkpoint_id;
            self.restore_state(snapshot)?;
            self.notify_checkpoint_complete(id)?;
        }
        Ok(())
    }
    fn open(&mut self) -> Result<()> {
        self.check_healthy()
    }
    fn prepare_snapshot_pre_barrier(&mut self, _: u64) -> Result<()> {
        self.check_healthy()
    }
    fn snapshot_state(
        &mut self,
        barrier: CheckpointBarrier,
        storage: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<OperatorSubtaskState> {
        persist(STATE_NAME, Self::snapshot_state(self, barrier.id), storage)
    }
    fn finish(&mut self, _: &mut dyn Output<()>) -> Result<()> {
        self.retry_pending_commits()
    }
    fn close(&mut self) -> Result<()> {
        self.committer.close()
    }
}

impl<C, K> OneInputStreamOperator<CommittableBatch<C>> for CommitterOperator<C, K>
where
    C: Clone + PartialEq + Serialize + DeserializeOwned,
    K: Committer<C>,
{
    fn process_element(
        &mut self,
        record: StreamRecord<CommittableBatch<C>>,
        _: &mut dyn Output<()>,
    ) -> Result<()> {
        self.collect_committables(record.value.checkpoint_id, record.value.committables)
    }
}

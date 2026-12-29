//! Flink CommitterOperator: keep the collector in checkpoint order, and
//! advance it only when the checkpoint coordinator publishes a completion.
use super::{
    checkpoint_error,
    committer::{
        CommitRequest, CommitRollback, Committer, CommitterStatus, Outcome, PendingCommittable,
        Request,
    },
};
use rh_common_error::Result;
use std::{
    collections::{BTreeMap, HashMap},
    sync::Mutex,
};

// SinkOptions.COMMITTER_RETRIES in Flink 2.0. A final barrier cannot rely on
// a later checkpoint to drive retries.
pub(super) const FINAL_RETRIES: u32 = 10;

#[derive(Default)]
struct Batch {
    published: bool,
    requests: Vec<Request>,
}

#[derive(Default)]
struct Collector {
    batches: BTreeMap<u64, Batch>,
    status: CommitterStatus,
}

pub(super) struct CommitterOperator {
    // Never hold the collector or job lock during connector I/O. A concurrent
    // snapshot can safely include an in-progress attempt, as on job recovery.
    committer: Mutex<Box<dyn Committer>>,
    collector: Mutex<Collector>,
}

impl CommitterOperator {
    pub fn new(committer: Box<dyn Committer>) -> Self {
        Self {
            committer: Mutex::new(committer),
            collector: Mutex::default(),
        }
    }

    pub fn status(&self) -> CommitterStatus {
        let collector = self.collector.lock().unwrap();
        let mut status = collector.status.clone();
        status.pending = collector
            .batches
            .values()
            .flat_map(|batch| &batch.requests)
            .map(|r| PendingCommittable {
                checkpoint_id: r.checkpoint_id,
                transaction_id: r.transaction_id.clone(),
                number_of_retries: r.retries,
            })
            .collect();
        status
    }

    pub fn stage(&self, id: u64, requests: Vec<Request>) -> Result<()> {
        let mut collector = self.collector.lock().unwrap();
        if let Some(error) = &collector.status.fatal_error {
            return Err(checkpoint_error(error));
        }
        let mut seen = HashMap::new();
        if let Some(batch) = collector.batches.get(&id) {
            for r in &batch.requests {
                seen.insert(&r.transaction_id, &r.payload);
            }
        }
        // Validate the entire message before accepting any part of it.
        let mut new = Vec::new();
        for r in &requests {
            if r.transaction_id.is_empty() {
                return Err(checkpoint_error("empty transaction ID"));
            }
            match seen.insert(&r.transaction_id, &r.payload) {
                Some(old) if old != &r.payload => {
                    return Err(checkpoint_error("conflicting transaction payloads"))
                }
                Some(_) => {}
                None => new.push(r.clone()),
            }
        }
        if !new.is_empty() {
            collector
                .batches
                .entry(id)
                .or_default()
                .requests
                .extend(new);
        }
        Ok(())
    }

    /// Persist this batch and all earlier *published* outstanding work. An
    /// overlapping checkpoint that subsequently aborts must never be replayed.
    pub fn snapshot(&self, id: u64) -> Result<Option<Vec<u8>>> {
        let collector = self.collector.lock().unwrap();
        let requests: Vec<_> = collector
            .batches
            .range(..=id)
            .filter(|(&key, batch)| key == id || batch.published)
            .flat_map(|(_, batch)| &batch.requests)
            .collect();
        if requests.is_empty() {
            return Ok(None);
        }
        serde_json::to_vec(&requests)
            .map(Some)
            .map_err(|e| checkpoint_error(e.to_string()))
    }

    pub fn published(&self, id: u64) {
        if let Some(batch) = self.collector.lock().unwrap().batches.get_mut(&id) {
            batch.published = true;
        }
    }

    pub fn restore(&self, id: u64, bytes: Option<&[u8]>) -> Result<()> {
        let requests: Vec<Request> = serde_json::from_slice(bytes.unwrap_or(b"[]"))
            .map_err(|e| checkpoint_error(format!("invalid committer snapshot: {e}")))?;
        let mut batches = BTreeMap::<u64, Batch>::new();
        let mut collector = self.collector.lock().unwrap();
        for request in requests {
            if request.checkpoint_id > id || request.transaction_id.is_empty() {
                return Err(checkpoint_error("invalid recovered transaction"));
            }
            if Some(request.checkpoint_id) <= collector.status.last_committed_checkpoint {
                continue;
            }
            let batch = batches.entry(request.checkpoint_id).or_default();
            batch.published = true;
            batch.requests.push(request);
        }
        collector.batches = batches;
        Ok(())
    }

    pub fn notify_checkpoint_complete(&self, id: u64, final_barrier: bool) -> Result<()> {
        {
            let mut collector = self.collector.lock().unwrap();
            let watermark = &mut collector.status.last_completed_checkpoint;
            *watermark = (*watermark).max(Some(id));
        }
        self.drain(final_barrier)
    }

    pub fn drain(&self, final_barrier: bool) -> Result<()> {
        let mut committer = self.committer.lock().unwrap();
        let mut collector = self.collector.lock().unwrap();
        let mut retries_left = FINAL_RETRIES;
        loop {
            if let Some(error) = &collector.status.fatal_error {
                return Err(checkpoint_error(error));
            }
            let Some((&id, batch)) = collector.batches.first_key_value() else {
                return Ok(());
            };
            if !batch.published || Some(id) > collector.status.last_completed_checkpoint {
                return Ok(());
            }
            let mut requests = batch.requests.clone();
            drop(collector);
            let mut selected: Vec<_> = requests
                .iter_mut()
                .map(|r| r as &mut dyn CommitRequest)
                .collect();
            let result = committer.commit(&mut selected);
            collector = self.collector.lock().unwrap();
            let mut fatal = result.as_ref().err().map(ToString::to_string);
            let status = &mut collector.status;
            requests.retain_mut(|r| {
                match std::mem::take(&mut r.outcome) {
                    Outcome::Committed if result.is_ok() => status.committed += 1,
                    Outcome::Committed => {}
                    Outcome::AlreadyCommitted => status.already_committed += 1,
                    Outcome::Retry => {
                        r.retries = r.retries.saturating_add(1);
                        status.retries += 1;
                        return true;
                    }
                    Outcome::Fatal(reason) => fatal = Some(reason),
                }
                false
            });
            if let Some(error) = fatal {
                let reason = format!("commit of checkpoint {id} failed: {error}");
                status.fatal_error = Some(reason.clone());
                collector.batches.remove(&id);
                drop(collector);
                self.rollback(&mut **committer, id, &reason);
                return Err(checkpoint_error(reason));
            }
            if requests.is_empty() {
                status.last_committed_checkpoint = Some(id);
                collector.batches.remove(&id);
                retries_left = FINAL_RETRIES;
            } else {
                collector.batches.get_mut(&id).unwrap().requests = requests;
                if !final_barrier {
                    // A later completion or explicit retry will resume at this batch.
                    return Ok(());
                }
                if retries_left == 0 {
                    return Err(checkpoint_error(format!(
                        "commit retries exhausted for checkpoint {id}"
                    )));
                }
                retries_left -= 1;
            }
        }
    }

    pub fn notify_checkpoint_aborted(&self, id: u64, reason: &str) {
        let mut committer = self.committer.lock().unwrap();
        if self.collector.lock().unwrap().batches.remove(&id).is_some() {
            self.rollback(&mut **committer, id, reason);
        }
    }

    fn rollback(&self, committer: &mut dyn Committer, id: u64, reason: &str) {
        let rollback_error = committer.abort_pending(id).err().map(|e| e.to_string());
        let mut collector = self.collector.lock().unwrap();
        if let Some(error) = &rollback_error {
            collector.status.fatal_error =
                Some(format!("rollback of checkpoint {id} failed: {error}"));
        }
        collector.status.last_rollback = Some(CommitRollback {
            checkpoint_id: id,
            reason: reason.to_owned(),
            rollback_error,
        });
    }
}

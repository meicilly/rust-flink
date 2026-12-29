//! Sink V2 two-phase commit. A writer seals transactions before its task ACK.
//! Only a durable checkpoint notification authorizes phase two.
use rh_common_error::Result;
use serde::{Deserialize, Serialize};

/// A connector's prepared transaction. The stable ID is the idempotency key
/// within a sink and checkpoint. The optional bytes are owned by the connector
/// (for example a versioned Kafka transaction or file recovery handle).
pub trait Committable {
    fn transaction_id(&self) -> &str;
    fn payload(&self) -> &[u8] {
        &[]
    }
}

impl Committable for &str {
    fn transaction_id(&self) -> &str {
        self
    }
}

impl Committable for String {
    fn transaction_id(&self) -> &str {
        self
    }
}

/// A request left unmarked on a successful return is committed. Retries apply
/// to individual requests and start at zero on the first attempt.
pub trait CommitRequest: Committable {
    fn checkpoint_id(&self) -> u64;
    fn number_of_retries(&self) -> u32;
    fn retry_later(&mut self);
    fn update_and_retry_later(&mut self, payload: Vec<u8>);
    fn already_committed(&mut self);
    fn fail_fatally(&mut self, reason: &str);
}

/// A batch contains requests for one checkpoint. Implementations must tolerate
/// replay after a crash between external commit and the next durable snapshot.
/// Report transients via retry_later. Returning Err fails the batch permanently.
pub trait Committer: Send {
    fn commit(&mut self, requests: &mut [&mut dyn CommitRequest]) -> Result<()>;

    /// Roll back only still-open transactions. Already visible transactions
    /// must be preserved, even on a partial failure. This must be idempotent.
    fn abort_pending(&mut self, checkpoint_id: u64) -> Result<()>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitRollback {
    pub checkpoint_id: u64,
    pub reason: String,
    pub rollback_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingCommittable {
    pub checkpoint_id: u64,
    pub transaction_id: String,
    pub number_of_retries: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CommitterStatus {
    pub last_completed_checkpoint: Option<u64>,
    pub last_committed_checkpoint: Option<u64>,
    pub committed: u64,
    pub already_committed: u64,
    pub retries: u64,
    pub pending: Vec<PendingCommittable>,
    pub last_rollback: Option<CommitRollback>,
    pub fatal_error: Option<String>,
}

#[derive(Default, Clone)]
pub(super) enum Outcome {
    #[default]
    Committed,
    AlreadyCommitted,
    Retry,
    Fatal(String),
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Request {
    pub checkpoint_id: u64,
    pub transaction_id: String,
    pub payload: Vec<u8>,
    pub retries: u32,
    #[serde(skip)]
    pub outcome: Outcome,
}

impl Request {
    pub fn new(checkpoint_id: u64, committable: &impl Committable) -> Self {
        Self {
            checkpoint_id,
            transaction_id: committable.transaction_id().to_owned(),
            payload: committable.payload().to_owned(),
            retries: 0,
            outcome: Outcome::default(),
        }
    }
}

impl Committable for Request {
    fn transaction_id(&self) -> &str {
        &self.transaction_id
    }

    fn payload(&self) -> &[u8] {
        &self.payload
    }
}

impl CommitRequest for Request {
    fn checkpoint_id(&self) -> u64 {
        self.checkpoint_id
    }

    fn number_of_retries(&self) -> u32 {
        self.retries
    }

    fn retry_later(&mut self) {
        self.outcome = Outcome::Retry;
    }

    fn update_and_retry_later(&mut self, payload: Vec<u8>) {
        self.payload = payload;
        self.retry_later();
    }

    fn already_committed(&mut self) {
        self.outcome = Outcome::AlreadyCommitted;
    }

    fn fail_fatally(&mut self, reason: &str) {
        self.outcome = Outcome::Fatal(format!("{}: {reason}", self.transaction_id));
    }
}

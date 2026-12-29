//! Sink writers stage data and hand ownership to a committer at a checkpoint.

use rh_common_error::Result;

pub trait SinkWriter<T> {
    type Committable;

    fn write(&mut self, element: &T, timestamp: Option<i64>) -> Result<()>;
    fn flush(&mut self, end_of_input: bool) -> Result<()>;
    /// Seal the current batch. A writer without a commit phase returns no work.
    fn prepare_commit(&mut self) -> Result<Vec<Self::Committable>> {
        Ok(Vec::new())
    }
    fn close(&mut self) -> Result<()>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitStatus {
    Pending,
    Committed,
    AlreadyCommitted,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitRequest<C> {
    pub committable: C,
    pub status: CommitStatus,
}

impl<C> CommitRequest<C> {
    pub fn new(committable: C) -> Self {
        Self {
            committable,
            status: CommitStatus::Pending,
        }
    }
}

pub trait Committer<C> {
    /// A batch may be replayed in full after a partial failure.
    fn commit(&mut self, committables: &mut [CommitRequest<C>]) -> Result<()>;
    fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

pub trait Sink<T> {
    type Committable;
    type Writer: SinkWriter<T, Committable = Self::Committable>;
    type Committer: Committer<Self::Committable>;

    fn create_writer(&self) -> Result<Self::Writer>;
    fn create_committer(&self) -> Result<Option<Self::Committer>>;
}

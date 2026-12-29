use super::*;
use crate::{CommitRequest, CommitStatus, Committer, Sink, SinkWriter};
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaCommittable {
    pub transaction_id: u64,
}
pub struct KafkaSink {
    broker: KafkaBroker,
}
impl KafkaSink {
    pub fn new(broker: KafkaBroker) -> Self {
        Self { broker }
    }
}
impl Sink<KafkaRecord> for KafkaSink {
    type Committable = KafkaCommittable;
    type Writer = KafkaSinkWriter;
    type Committer = KafkaCommitter;
    fn create_writer(&self) -> Result<Self::Writer> {
        Ok(KafkaSinkWriter {
            broker: self.broker.clone(),
            pending: vec![],
            closed: false,
        })
    }
    fn create_committer(&self) -> Result<Option<KafkaCommitter>> {
        Ok(Some(KafkaCommitter(self.broker.clone())))
    }
}
pub struct KafkaSinkWriter {
    broker: KafkaBroker,
    pending: Vec<KafkaRecord>,
    closed: bool,
}
impl KafkaSinkWriter {
    pub fn begin_transaction(&mut self) -> Result<()> {
        if self.closed || !self.pending.is_empty() {
            return Err(invalid("writer closed or transaction in progress"));
        }
        Ok(())
    }
    pub fn abort(&mut self) {
        self.pending.clear()
    }
}
impl SinkWriter<KafkaRecord> for KafkaSinkWriter {
    type Committable = KafkaCommittable;
    fn write(&mut self, r: &KafkaRecord, ts: Option<i64>) -> Result<()> {
        if self.closed || r.topic_partition.partition < 0 || r.topic_partition.topic.is_empty() {
            return Err(invalid("closed writer or invalid partition"));
        }
        let mut r = r.clone();
        r.timestamp = ts.or(r.timestamp);
        self.pending.push(r);
        Ok(())
    }
    fn flush(&mut self, _: bool) -> Result<()> {
        Ok(())
    }
    fn prepare_commit(&mut self) -> Result<Vec<KafkaCommittable>> {
        if self.pending.is_empty() {
            return Ok(vec![]);
        }
        let id = self
            .broker
            .request(Request::Prepare(self.pending.clone()))?
            .number;
        self.pending.clear();
        Ok(vec![KafkaCommittable { transaction_id: id }])
    }
    fn close(&mut self) -> Result<()> {
        self.abort();
        self.closed = true;
        Ok(())
    }
}
pub struct KafkaCommitter(KafkaBroker);
impl KafkaCommitter {
    pub fn abort(&self, c: &KafkaCommittable) -> Result<()> {
        self.0.request(Request::Abort(c.transaction_id))?;
        Ok(())
    }
}
impl Committer<KafkaCommittable> for KafkaCommitter {
    fn commit(&mut self, batch: &mut [CommitRequest<KafkaCommittable>]) -> Result<()> {
        for req in batch {
            let r = self
                .0
                .request(Request::Commit(req.committable.transaction_id))?;
            req.status = if r.number == 0 {
                CommitStatus::Committed
            } else {
                CommitStatus::AlreadyCommitted
            };
        }
        Ok(())
    }
}

use super::{broker::Request, key_hash, PulsarBinaryClient, PulsarBroker, PulsarMessage};
use crate::{common::invalid, CommitRequest, Committer, Sink, SinkWriter};
use rh_common_error::Result;
use serde::{Deserialize, Serialize};
use std::collections::{btree_map::Entry, BTreeMap, VecDeque};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PulsarMessageRoutingMode {
    #[default]
    RoundRobin,
    Single,
    KeyHash,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PulsarDeliveryGuarantee {
    /// Preparing a checkpoint leaves pending data buffered until flush or close.
    None,
    #[default]
    AtLeastOnce,
    ExactlyOnce,
}

#[derive(Clone)]
pub struct PulsarSink {
    broker: PulsarBroker,
    routing: PulsarMessageRoutingMode,
    guarantee: PulsarDeliveryGuarantee,
    batch_size: usize,
    max_batch_bytes: usize,
}

impl PulsarSink {
    pub fn new(broker: PulsarBroker) -> Self {
        Self {
            broker,
            routing: PulsarMessageRoutingMode::RoundRobin,
            guarantee: PulsarDeliveryGuarantee::AtLeastOnce,
            batch_size: 1000,
            max_batch_bytes: 1024 * 1024,
        }
    }

    pub fn with_routing_mode(mut self, mode: PulsarMessageRoutingMode) -> Self {
        self.routing = mode;
        self
    }

    pub fn with_delivery_guarantee(mut self, guarantee: PulsarDeliveryGuarantee) -> Self {
        self.guarantee = guarantee;
        self
    }

    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }

    pub fn with_max_batch_bytes(mut self, max_batch_bytes: usize) -> Self {
        self.max_batch_bytes = max_batch_bytes;
        self
    }

    fn validate_guarantee(&self) -> Result<()> {
        if self.broker.binary_url().is_some()
            && self.guarantee == PulsarDeliveryGuarantee::ExactlyOnce
        {
            return Err(invalid("native Pulsar transactions are unsupported"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PulsarCommittable {
    pub transaction_id: u64,
}

impl Sink<PulsarMessage> for PulsarSink {
    type Writer = PulsarSinkWriter;
    type Committable = PulsarCommittable;
    type Committer = PulsarCommitter;

    fn create_writer(&self) -> Result<Self::Writer> {
        self.validate_guarantee()?;
        if self.batch_size == 0 || self.max_batch_bytes == 0 {
            return Err(invalid("Pulsar batch limits must be positive"));
        }
        Ok(PulsarSinkWriter {
            sink: self.clone(),
            routes: BTreeMap::new(),
            pending: VecDeque::new(),
            producers: BTreeMap::new(),
            bytes: 0,
            transaction: None,
            retry_batch: false,
            closed: false,
        })
    }

    fn create_committer(&self) -> Result<Option<Self::Committer>> {
        self.validate_guarantee()?;
        Ok((self.guarantee == PulsarDeliveryGuarantee::ExactlyOnce)
            .then(|| PulsarCommitter(self.broker.clone())))
    }
}

pub struct PulsarSinkWriter {
    sink: PulsarSink,
    // Per topic, keep the partition count and next round-robin partition.
    routes: BTreeMap<String, (u32, u32)>,
    pending: VecDeque<PulsarMessage>,
    producers: BTreeMap<String, PulsarBinaryClient>,
    bytes: usize,
    // Every flush before prepare_commit belongs to the same transaction.
    transaction: Option<(u64, u64)>,
    retry_batch: bool,
    closed: bool,
}

impl PulsarSinkWriter {
    fn route(&mut self, message: &PulsarMessage) -> Result<i32> {
        let (count, next) = match self.routes.entry(message.topic.clone()) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(e) => {
                let partitions = self.sink.broker.partitions(&message.topic)?;
                e.insert((partitions.len().max(1) as u32, 0))
            }
        };
        let partition = match self.sink.routing {
            PulsarMessageRoutingMode::Single => 0,
            PulsarMessageRoutingMode::KeyHash => {
                message.key.as_deref().map_or(0, key_hash) % *count
            }
            PulsarMessageRoutingMode::RoundRobin => {
                let partition = *next;
                *next = (*next + 1) % *count;
                partition
            }
        };
        Ok(partition as i32)
    }

    fn check_open(&self) -> Result<()> {
        if self.closed {
            Err(invalid("Pulsar writer is closed"))
        } else {
            Ok(())
        }
    }

    /// Discard only the unsealed transaction. Prepared transactions belong to the committer.
    pub fn abort(&mut self) -> Result<()> {
        if let Some((id, _)) = self.transaction {
            self.sink.broker.abort_tx(id)?;
            self.transaction = None;
        }
        self.pending.clear();
        self.retry_batch = false;
        self.bytes = 0;
        Ok(())
    }
}

impl SinkWriter<PulsarMessage> for PulsarSinkWriter {
    type Committable = PulsarCommittable;

    fn write(&mut self, message: &PulsarMessage, timestamp: Option<i64>) -> Result<()> {
        self.check_open()?;
        let len = message.payload.len() + message.key.as_ref().map_or(0, Vec::len);
        if message.topic.trim().is_empty() || len > self.sink.max_batch_bytes {
            return Err(invalid(
                "empty Pulsar topic or message exceeds max_batch_bytes",
            ));
        }
        if self.retry_batch || self.bytes > self.sink.max_batch_bytes - len {
            self.flush(false)?;
        }
        let mut message = message.clone();
        if self.sink.broker.binary_url().is_none() {
            message.message_id.partition = self.route(&message)?;
        }
        message.event_time = timestamp.or(message.event_time);
        self.pending.push_back(message);
        self.bytes += len;
        if self.pending.len() == self.sink.batch_size || self.bytes == self.sink.max_batch_bytes {
            self.flush(false)?;
        }
        Ok(())
    }

    fn flush(&mut self, _: bool) -> Result<()> {
        self.check_open()?;
        if self.pending.is_empty() {
            return Ok(());
        }
        let broker = &self.sink.broker;
        // If the reply is lost, retry this exact batch before accepting new data.
        self.retry_batch = true;
        if let Some(url) = broker.binary_url() {
            // Each native SEND has its own receipt. On failure retain only
            // the unconfirmed suffix and reconnect on the next flush.
            while let Some(message) = self.pending.front() {
                let client = match self.producers.entry(message.topic.clone()) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => {
                        let mut client = PulsarBinaryClient::connect(url)?;
                        client.create_producer(&message.topic, None)?;
                        entry.insert(client)
                    }
                };
                if let Err(error) = client.send(message) {
                    self.producers.remove(&message.topic);
                    return Err(error);
                }
                self.pending.pop_front();
            }
        } else if self.sink.guarantee == PulsarDeliveryGuarantee::ExactlyOnce {
            if self.transaction.is_none() {
                self.transaction = Some((broker.begin_tx()?, 0));
            }
            let (id, batch) = self.transaction.as_mut().unwrap();
            broker.stage_tx(*id, *batch, self.pending.clone().into())?;
            *batch += 1;
        } else {
            broker.request(Request::Publish(None, self.pending.clone().into()))?;
        }
        self.pending.clear();
        self.retry_batch = false;
        self.bytes = 0;
        Ok(())
    }

    fn prepare_commit(&mut self) -> Result<Vec<PulsarCommittable>> {
        self.check_open()?;
        if self.sink.guarantee != PulsarDeliveryGuarantee::None {
            self.flush(false)?;
        }
        Ok(self
            .transaction
            .take()
            .map(|(transaction_id, _)| PulsarCommittable { transaction_id })
            .into_iter()
            .collect())
    }

    fn close(&mut self) -> Result<()> {
        if !self.closed {
            if self.sink.guarantee == PulsarDeliveryGuarantee::ExactlyOnce {
                self.abort()?;
            } else {
                self.flush(true)?;
            }
            for producer in self.producers.values_mut() {
                producer.close_producer()?;
            }
            self.producers.clear();
            self.closed = true;
        }
        Ok(())
    }
}

impl Drop for PulsarSinkWriter {
    fn drop(&mut self) {
        if self.transaction.is_some() {
            let _ = self.abort();
        }
    }
}

pub struct PulsarCommitter(PulsarBroker);

impl PulsarCommitter {
    pub fn abort(&self, committable: &PulsarCommittable) -> Result<()> {
        self.0.abort_tx(committable.transaction_id)
    }
}

impl Committer<PulsarCommittable> for PulsarCommitter {
    fn commit(&mut self, batch: &mut [CommitRequest<PulsarCommittable>]) -> Result<()> {
        for request in batch {
            request.status = self.0.commit_tx(request.committable.transaction_id)?;
        }
        Ok(())
    }
}

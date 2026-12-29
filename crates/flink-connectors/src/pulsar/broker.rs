use super::{
    key_hash, mock_server, wire_protocol, PulsarBinaryClient, PulsarMessage, PulsarMessageId,
    PulsarPartitionSplit, StartCursor, StopCursor, SubscriptionType,
};
use crate::{common::invalid, CommitStatus};
use rh_common_error::Result;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Arc, Mutex, OnceLock},
};

type SubscriptionKey = (String, i32, String);

struct Subscription {
    kind: SubscriptionType,
    consumers: Vec<u64>,
    in_flight: Option<u64>,
    next: u64,
    checkpoint: Option<u64>,
}

impl Subscription {
    fn leave(&mut self, id: u64) {
        self.consumers.retain(|&member| member != id);
        if self.in_flight == Some(id) {
            self.in_flight = None;
        }
    }

    fn owner(&self, message: &PulsarMessage) -> u64 {
        let index = match self.kind {
            SubscriptionType::Exclusive | SubscriptionType::Failover => 0,
            SubscriptionType::Shared => self.next as usize,
            SubscriptionType::KeyShared => {
                message.key.as_deref().map_or(0, |k| key_hash(k) as usize)
            }
        };
        self.consumers[index % self.consumers.len()]
    }

    fn fetch(&mut self, id: u64, log: &[PulsarMessage], bounds: ReadBounds) -> Reply {
        let mut reply = Reply::default();
        loop {
            if bounds.end.is_some_and(|end| self.next >= end) {
                reply.finished = true;
                break;
            }
            let Some(message) = log.get(self.next as usize) else {
                break;
            };
            if bounds.stop.stop_before(message) {
                reply.finished = true;
                break;
            }
            if self.in_flight.is_none() && bounds.seek.is_some_and(|t| message.publish_time < t) {
                self.next += 1;
                continue;
            }
            // A join or departure during collect must not reassign this message.
            if self.in_flight.unwrap_or_else(|| self.owner(message)) == id {
                self.in_flight = Some(id);
                reply.messages.push(message.clone());
            }
            break;
        }
        reply.next = self.next;
        reply
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct ReadBounds {
    pub end: Option<u64>,
    pub seek: Option<i64>,
    pub stop: StopCursor,
}

#[derive(Default)]
struct State {
    topics: BTreeMap<String, Vec<Vec<PulsarMessage>>>,
    subscriptions: BTreeMap<SubscriptionKey, Subscription>,
    consumers: BTreeMap<u64, SubscriptionKey>,
    transactions: BTreeMap<u64, Transaction>,
    next_id: u64,
}

enum Transaction {
    Open(Vec<Vec<PulsarMessage>>),
    Committed,
    Aborted,
}

#[derive(Serialize, Deserialize)]
pub(super) enum Request {
    Create(String, i32),
    Partitions(String),
    Read(String, i32, u64),
    Publish(Option<(u64, u64)>, Vec<PulsarMessage>),
    Begin,
    Commit(u64),
    Abort(u64),
    Discover {
        topics: Vec<String>,
        subscription: String,
        start: Option<StartCursor>,
        stop: StopCursor,
    },
    Subscribe(SubscriptionKey, SubscriptionType, u64, Option<u64>),
    Fetch(u64, ReadBounds),
    Advance(u64, u64),
    Checkpoint(Vec<u64>),
    Acknowledged(SubscriptionKey),
    Leave(Vec<u64>),
}

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Reply {
    pub id: u64,
    pub next: u64,
    pub finished: bool,
    pub positions: Vec<u64>,
    pub splits: Vec<PulsarPartitionSplit>,
    pub messages: Vec<PulsarMessage>,
    message_id: Option<PulsarMessageId>,
    replay: bool,
}

impl State {
    fn log(&self, topic: &str, partition: i32) -> Result<&[PulsarMessage]> {
        self.topics
            .get(topic)
            .and_then(|logs| logs.get(partition as usize))
            .map(Vec::as_slice)
            .ok_or_else(|| invalid("unknown Pulsar partition"))
    }

    fn append(
        &mut self,
        messages: impl IntoIterator<Item = PulsarMessage>,
    ) -> Option<PulsarMessageId> {
        let mut last = None;
        for mut message in messages {
            let partition = message.message_id.partition;
            let log = &mut self.topics.get_mut(&message.topic).unwrap()[partition as usize];
            message.message_id = PulsarMessageId::new(0, log.len() as u64, partition);
            last = Some(message.message_id);
            log.push(message);
        }
        last
    }

    fn subscribe(
        &mut self,
        key: SubscriptionKey,
        kind: SubscriptionType,
        offset: u64,
        previous: Option<u64>,
    ) -> Result<u64> {
        if offset > self.log(&key.0, key.1)?.len() as u64 {
            return Err(invalid("Pulsar cursor exceeds partition length"));
        }
        let sub = self
            .subscriptions
            .entry(key.clone())
            .or_insert_with(|| Subscription {
                kind,
                consumers: vec![],
                in_flight: None,
                next: offset,
                checkpoint: None,
            });
        if sub.kind != kind {
            return Err(invalid("conflicting Pulsar subscription type"));
        }
        // Replacing a checkpointed consumer fences the old reader, even if
        // it crashed without sending Leave.
        if let Some(old) = previous {
            if sub.consumers.contains(&old) {
                sub.leave(old);
                self.consumers.remove(&old);
            }
        }
        if sub.consumers.is_empty() {
            sub.next = offset;
        } else if kind == SubscriptionType::Exclusive {
            return Err(invalid("exclusive Pulsar subscription already in use"));
        }
        self.next_id += 1;
        sub.consumers.push(self.next_id);
        self.consumers.insert(self.next_id, key);
        Ok(self.next_id)
    }

    fn consumer(&self, id: u64) -> Result<&SubscriptionKey> {
        self.consumers
            .get(&id)
            .ok_or_else(|| invalid("inactive Pulsar consumer"))
    }

    fn execute(&mut self, request: Request) -> Result<Reply> {
        let mut reply = Reply::default();
        match request {
            Request::Create(topic, count) => {
                if topic.trim().is_empty() || count <= 0 {
                    return Err(invalid(
                        "expected a Pulsar topic and positive partition count",
                    ));
                }
                let logs = self.topics.entry(topic).or_default();
                if (count as usize) < logs.len() {
                    return Err(invalid("cannot shrink a Pulsar topic"));
                }
                logs.resize_with(count as usize, Vec::new);
            }
            Request::Partitions(topic) => {
                if let Some(logs) = self.topics.get(&topic) {
                    reply.positions = logs.iter().map(|log| log.len() as u64).collect();
                }
            }
            Request::Read(topic, partition, offset) => {
                reply.messages = self
                    .log(&topic, partition)?
                    .get(offset as usize..)
                    .unwrap_or_default()
                    .to_vec();
            }
            Request::Publish(tx, messages) => {
                for m in &messages {
                    let count = self.topics.get(&m.topic).map_or(1, Vec::len);
                    if m.topic.trim().is_empty() || m.message_id.partition as usize >= count {
                        return Err(invalid("invalid Pulsar topic or partition"));
                    }
                }
                for m in &messages {
                    self.topics
                        .entry(m.topic.clone())
                        .or_insert_with(|| vec![vec![]]);
                }
                if let Some((id, batch)) = tx {
                    let Some(Transaction::Open(batches)) = self.transactions.get_mut(&id) else {
                        return Err(invalid("Pulsar transaction is not open"));
                    };
                    // A lost TCP reply can cause a writer to retry the same batch.
                    if batch == batches.len() as u64 {
                        batches.push(messages);
                    } else if batches.get(batch as usize) != Some(&messages) {
                        return Err(invalid(
                            "conflicting or out-of-order Pulsar transaction batch",
                        ));
                    }
                } else {
                    reply.message_id = self.append(messages);
                }
            }
            Request::Begin => {
                self.next_id += 1;
                reply.id = self.next_id;
                self.transactions
                    .insert(reply.id, Transaction::Open(vec![]));
            }
            Request::Commit(id) => match self.transactions.get_mut(&id) {
                Some(Transaction::Committed) => reply.replay = true,
                Some(tx @ Transaction::Open(_)) => {
                    if let Transaction::Open(batches) =
                        std::mem::replace(tx, Transaction::Committed)
                    {
                        self.append(batches.into_iter().flatten());
                    }
                }
                _ => return Err(invalid("unknown or aborted Pulsar transaction")),
            },
            Request::Abort(id) => match self.transactions.get_mut(&id) {
                None | Some(Transaction::Committed) => {
                    return Err(invalid("unknown or committed Pulsar transaction"))
                }
                Some(tx) => *tx = Transaction::Aborted,
            },
            Request::Discover {
                topics,
                subscription,
                start,
                stop,
            } => {
                for topic in topics {
                    let logs = self
                        .topics
                        .entry(topic.clone())
                        .or_insert_with(|| vec![vec![]]);
                    for (i, log) in logs.iter().enumerate() {
                        let key = (topic.clone(), i as i32, subscription.clone());
                        let checkpoint = self.subscriptions.get(&key).and_then(|s| s.checkpoint);
                        reply.splits.push(PulsarPartitionSplit::plan(
                            &topic, i as i32, log, start, stop, checkpoint,
                        )?);
                    }
                }
            }
            Request::Subscribe(key, kind, offset, previous) => {
                reply.id = self.subscribe(key, kind, offset, previous)?;
            }
            Request::Fetch(id, bounds) => {
                let key = self.consumer(id)?.clone();
                let log = &self.topics[&key.0][key.1 as usize];
                let sub = self.subscriptions.get_mut(&key).unwrap();
                return Ok(sub.fetch(id, log, bounds));
            }
            Request::Advance(id, next) => {
                let key = self.consumer(id)?.clone();
                let sub = self.subscriptions.get_mut(&key).unwrap();
                if next > sub.next {
                    if next != sub.next + 1 || sub.in_flight != Some(id) {
                        return Err(invalid("unexpected Pulsar acknowledgement"));
                    }
                    sub.next = next;
                    sub.in_flight = None;
                }
            }
            Request::Checkpoint(ids) => {
                let keys = ids
                    .into_iter()
                    .map(|id| self.consumer(id).cloned())
                    .collect::<Result<Vec<_>>>()?;
                for key in keys {
                    let sub = self.subscriptions.get_mut(&key).unwrap();
                    sub.checkpoint = Some(sub.next);
                    reply.positions.push(sub.next);
                }
            }
            Request::Acknowledged(key) => {
                reply.message_id = self
                    .subscriptions
                    .get(&key)
                    .and_then(|s| s.checkpoint)
                    .and_then(|next| next.checked_sub(1))
                    .map(|i| PulsarMessageId::new(0, i, key.1));
            }
            Request::Leave(ids) => {
                for id in ids {
                    if let Some(key) = self.consumers.remove(&id) {
                        self.subscriptions.get_mut(&key).unwrap().leave(id);
                    }
                }
            }
        }
        Ok(reply)
    }
}

#[derive(Clone)]
enum Backend {
    Memory(Arc<Mutex<State>>),
    Tcp(SocketAddr),
    Binary(String),
}

/// Clones share the broker configuration. Native writers and readers own their sockets.
#[derive(Clone)]
pub struct PulsarBroker(Backend);

impl Default for PulsarBroker {
    fn default() -> Self {
        Self(Backend::Memory(Default::default()))
    }
}

impl PulsarBroker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Configure a direct, plaintext Pulsar endpoint. Pass the result to
    /// `PulsarSink::new` or `PulsarSource::new`. Each topic denotes a concrete
    /// topic or partition. Connections open when a producer or consumer is used.
    pub fn connect_binary(service_url: &str) -> Result<Self> {
        wire_protocol::authority(service_url)?;
        Ok(Self(Backend::Binary(service_url.into())))
    }

    pub(super) fn binary_url(&self) -> Option<&str> {
        match &self.0 {
            Backend::Binary(url) => Some(url),
            _ => None,
        }
    }

    /// Connect to a named memory broker or a loopback JSON test server.
    pub fn connect(service_url: &str) -> Result<Self> {
        static CLUSTERS: OnceLock<Mutex<BTreeMap<String, PulsarBroker>>> = OnceLock::new();
        if let Some(name) = service_url.strip_prefix("mem://") {
            if name.is_empty()
                || name.contains(['/', '?', '#'])
                || name.contains(char::is_whitespace)
            {
                return Err(invalid("invalid Pulsar mem:// service-url"));
            }
            return Ok(CLUSTERS
                .get_or_init(Default::default)
                .lock()
                .unwrap()
                .entry(name.into())
                .or_default()
                .clone());
        }
        let addr = service_url
            .strip_prefix("pulsar://")
            .and_then(|s| {
                s.replacen("localhost:", "127.0.0.1:", 1)
                    .parse::<SocketAddr>()
                    .ok()
            })
            .filter(|a| a.ip().is_loopback() && a.port() != 0)
            .ok_or_else(|| {
                invalid("expected a mem:// or loopback pulsar://host:port service-url")
            })?;
        Ok(Self(Backend::Tcp(addr)))
    }

    pub(super) fn request(&self, request: Request) -> Result<Reply> {
        match &self.0 {
            Backend::Memory(state) => state.lock().unwrap().execute(request),
            Backend::Tcp(addr) => mock_server::exchange(addr, &request),
            Backend::Binary(_) => Err(invalid("operation requires a mock Pulsar broker")),
        }
    }

    pub fn create_topic(&self, topic: &str, partitions: i32) -> Result<()> {
        self.request(Request::Create(topic.into(), partitions))?;
        Ok(())
    }

    /// Partition numbers and their exclusive high watermarks in partition order.
    pub fn partitions(&self, topic: &str) -> Result<Vec<(i32, u64)>> {
        Ok(self
            .request(Request::Partitions(topic.into()))?
            .positions
            .into_iter()
            .enumerate()
            .map(|(i, n)| (i as i32, n))
            .collect())
    }

    pub fn append(&self, message: PulsarMessage) -> Result<PulsarMessageId> {
        if let Some(url) = self.binary_url() {
            let mut client = PulsarBinaryClient::connect(url)?;
            client.create_producer(&message.topic, None)?;
            let id = client.send(&message)?;
            client.close_producer()?;
            return Ok(id);
        }
        self.request(Request::Publish(None, vec![message]))?
            .message_id
            .ok_or_else(|| invalid("missing Pulsar publish receipt"))
    }

    pub fn read_committed(
        &self,
        topic: &str,
        partition: i32,
        offset: u64,
    ) -> Result<Vec<PulsarMessage>> {
        Ok(self
            .request(Request::Read(topic.into(), partition, offset))?
            .messages)
    }

    pub fn acknowledged(
        &self,
        subscription: &str,
        topic: &str,
        partition: i32,
    ) -> Result<Option<PulsarMessageId>> {
        Ok(self
            .request(Request::Acknowledged((
                topic.into(),
                partition,
                subscription.into(),
            )))?
            .message_id)
    }

    pub fn begin_tx(&self) -> Result<u64> {
        Ok(self.request(Request::Begin)?.id)
    }

    /// Stage a zero-based batch in order. Identical retries are idempotent.
    pub fn stage_tx(&self, id: u64, batch: u64, messages: Vec<PulsarMessage>) -> Result<()> {
        self.request(Request::Publish(Some((id, batch)), messages))?;
        Ok(())
    }

    pub fn commit_tx(&self, id: u64) -> Result<CommitStatus> {
        Ok(if self.request(Request::Commit(id))?.replay {
            CommitStatus::AlreadyCommitted
        } else {
            CommitStatus::Committed
        })
    }

    pub fn abort_tx(&self, id: u64) -> Result<()> {
        self.request(Request::Abort(id))?;
        Ok(())
    }
}

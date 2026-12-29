//! Kafka sources and sinks. `kafka://` uses Kafka's binary protocol, while
//! `tcp://` retains the newline-delimited JSON interface of the test broker.
mod binary_backend;
mod kafka_dynamic_table_factory;
mod kafka_sink;
mod kafka_source;
#[cfg(test)]
mod real_kafka_tests;
pub mod wire_protocol;
use crate::common::invalid;
pub use kafka_dynamic_table_factory::*;
pub use kafka_sink::*;
pub use kafka_source::*;
use rh_common_error::Result;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct KafkaTopicPartition {
    pub topic: String,
    pub partition: i32,
}
impl KafkaTopicPartition {
    pub fn new(topic: impl Into<String>, partition: i32) -> Self {
        Self {
            topic: topic.into(),
            partition,
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaRecord {
    pub topic_partition: KafkaTopicPartition,
    pub offset: u64,
    pub key: Option<Vec<u8>>,
    pub value: Vec<u8>,
    pub timestamp: Option<i64>,
}
impl KafkaRecord {
    pub fn new(topic: impl Into<String>, partition: i32, value: impl Into<Vec<u8>>) -> Self {
        Self {
            topic_partition: KafkaTopicPartition::new(topic, partition),
            offset: 0,
            key: None,
            value: value.into(),
            timestamp: None,
        }
    }
}
#[derive(Default)]
struct State {
    logs: BTreeMap<KafkaTopicPartition, Vec<KafkaRecord>>,
    transactions: BTreeMap<u64, Transaction>,
    groups: BTreeMap<(String, KafkaTopicPartition), u64>,
    next: u64,
}
enum Transaction<T = Vec<KafkaRecord>> {
    Prepared(T),
    Committed,
    Aborted,
}
#[derive(Serialize, Deserialize)]
enum Request {
    Create(String, i32),
    Partitions(String),
    Read(KafkaTopicPartition, u64, usize),
    Append(Vec<KafkaRecord>),
    Prepare(Vec<KafkaRecord>),
    Commit(u64),
    Abort(u64),
    Group(String, KafkaTopicPartition),
    Save(String, Vec<(KafkaTopicPartition, u64)>),
}
#[derive(Serialize, Deserialize, Default)]
struct Reply {
    number: u64,
    records: Vec<KafkaRecord>,
    partitions: Vec<(KafkaTopicPartition, u64)>,
    // Only the binary protocol can have offsets without user records.
    #[serde(skip)]
    next_fetch_offset: u64,
}
impl State {
    fn append(&mut self, records: Vec<KafkaRecord>) {
        for mut r in records {
            let log = self.logs.entry(r.topic_partition.clone()).or_default();
            r.offset = log.len() as u64;
            log.push(r)
        }
    }
    fn execute(&mut self, req: Request) -> Result<Reply> {
        let mut reply = Reply::default();
        match req {
            Request::Create(topic, n) => {
                if n <= 0 {
                    return Err(invalid("invalid partition count"));
                }
                for i in 0..n {
                    self.logs
                        .entry(KafkaTopicPartition::new(&topic, i))
                        .or_default();
                }
            }
            Request::Partitions(topic) => {
                reply.partitions = self
                    .logs
                    .iter()
                    .filter(|(p, _)| p.topic == topic)
                    .map(|(p, v)| (p.clone(), v.len() as u64))
                    .collect()
            }
            Request::Read(p, offset, n) => {
                if let Some(log) = self.logs.get(&p) {
                    reply.records = log.iter().skip(offset as usize).take(n).cloned().collect()
                }
            }
            Request::Append(rows) => self.append(rows),
            Request::Prepare(rows) => {
                self.next += 1;
                reply.number = self.next;
                self.transactions
                    .insert(self.next, Transaction::Prepared(rows));
            }
            Request::Commit(id) => match self.transactions.get_mut(&id) {
                Some(Transaction::Committed) => reply.number = 1,
                Some(t @ Transaction::Prepared(_)) => {
                    if let Transaction::Prepared(rows) =
                        std::mem::replace(t, Transaction::Committed)
                    {
                        self.append(rows)
                    }
                }
                _ => return Err(invalid("unknown or aborted transaction")),
            },
            Request::Abort(id) => match self.transactions.get_mut(&id) {
                Some(Transaction::Committed) | None => {
                    return Err(invalid("unknown or committed transaction"))
                }
                Some(t) => *t = Transaction::Aborted,
            },
            Request::Group(g, p) => reply.number = self.groups.get(&(g, p)).copied().unwrap_or(0),
            Request::Save(g, offsets) => {
                for (p, n) in offsets {
                    self.groups.insert((g.clone(), p), n);
                }
            }
        }
        Ok(reply)
    }
}
enum Backend {
    Memory(Mutex<State>),
    Json(String),
    Wire(binary_backend::Client),
}
#[derive(Clone)]
pub struct KafkaBroker(Arc<Backend>);
impl Default for KafkaBroker {
    fn default() -> Self {
        Self(Arc::new(Backend::Memory(Mutex::default())))
    }
}
fn clusters() -> &'static Mutex<BTreeMap<String, KafkaBroker>> {
    static CLUSTERS: OnceLock<Mutex<BTreeMap<String, KafkaBroker>>> = OnceLock::new();
    CLUSTERS.get_or_init(Default::default)
}
fn io_error(e: impl std::fmt::Display) -> rh_common_error::RhError {
    rh_common_error::RhError::new(rh_common_error::ErrorCode::Internal, e.to_string())
}
fn exchange<T: Serialize, U: serde::de::DeserializeOwned>(
    stream: &mut TcpStream,
    send: Option<&T>,
) -> Result<U> {
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .map_err(io_error)?;
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .map_err(io_error)?;
    if let Some(msg) = send {
        write_frame(stream, msg)?
    }
    let mut buf = vec![];
    BufReader::new(stream.take(64 << 20))
        .read_until(b'\n', &mut buf)
        .map_err(io_error)?;
    serde_json::from_slice(&buf).map_err(io_error)
}
fn write_frame(stream: &mut TcpStream, msg: &impl Serialize) -> Result<()> {
    let mut data = serde_json::to_vec(msg).map_err(io_error)?;
    data.push(b'\n');
    stream.write_all(&data).map_err(io_error)
}
impl KafkaBroker {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn register(&self, servers: impl Into<String>) {
        clusters()
            .lock()
            .unwrap()
            .insert(servers.into(), self.clone());
    }
    pub fn connect(servers: &str) -> Self {
        let mut all = clusters().lock().unwrap();
        if let Some(b) = all.get(servers) {
            return b.clone();
        }
        if let Some(addr) = servers.strip_prefix("tcp://") {
            return Self(Arc::new(Backend::Json(addr.into())));
        }
        if let Some(addr) = servers.strip_prefix("kafka://") {
            let broker = Self(Arc::new(Backend::Wire(binary_backend::Client::new(addr))));
            all.insert(servers.into(), broker.clone());
            return broker;
        }
        all.entry(servers.into()).or_default().clone()
    }
    pub fn serve_connection(&self, mut stream: TcpStream) -> Result<()> {
        let req = exchange::<(), Request>(&mut stream, None)?;
        let result = self.request(req).map_err(|e| e.to_string());
        write_frame(&mut stream, &result)
    }
    fn request(&self, req: Request) -> Result<Reply> {
        match self.0.as_ref() {
            Backend::Memory(state) => state.lock().unwrap().execute(req),
            Backend::Json(addr) => {
                let mut stream = TcpStream::connect(addr).map_err(io_error)?;
                let r: std::result::Result<Reply, String> = exchange(&mut stream, Some(&req))?;
                r.map_err(io_error)
            }
            Backend::Wire(client) => client.execute(req),
        }
    }
    fn wire_client(&self) -> Result<&binary_backend::Client> {
        match self.0.as_ref() {
            Backend::Wire(client) => Ok(client),
            _ => Err(invalid("operation requires a kafka:// broker")),
        }
    }
    /// Inclusive minimum and maximum versions advertised for each Kafka API key.
    pub fn api_versions(&self) -> Result<BTreeMap<i16, (i16, i16)>> {
        self.wire_client()?.api_versions(0)
    }
    fn earliest_offset(&self, p: &KafkaTopicPartition) -> Result<u64> {
        match self.0.as_ref() {
            Backend::Wire(client) => client.earliest_offset(p),
            _ => Ok(0),
        }
    }
    /// Fetch user records including open and aborted transactions on a kafka:// broker.
    pub fn read_uncommitted(
        &self,
        p: &KafkaTopicPartition,
        offset: u64,
    ) -> Result<Vec<KafkaRecord>> {
        Ok(self
            .wire_client()?
            .read(
                p,
                offset,
                usize::MAX,
                wire_protocol::ISOLATION_READ_UNCOMMITTED,
            )?
            .records)
    }
    pub fn create_topic(&self, topic: &str, partitions: i32) -> Result<()> {
        self.request(Request::Create(topic.into(), partitions))?;
        Ok(())
    }
    pub fn append(&self, record: KafkaRecord) -> Result<()> {
        self.request(Request::Append(vec![record]))?;
        Ok(())
    }
    pub fn partitions(&self, topic: &str) -> Result<Vec<(KafkaTopicPartition, u64)>> {
        Ok(self.request(Request::Partitions(topic.into()))?.partitions)
    }
    pub fn read_committed(&self, p: &KafkaTopicPartition, offset: u64) -> Result<Vec<KafkaRecord>> {
        Ok(self
            .request(Request::Read(p.clone(), offset, usize::MAX))?
            .records)
    }
}

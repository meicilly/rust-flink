//! Loopback fixtures, one JSON object per line. Each connection owns its
//! session. Requests, including rejected ones, are logged in execution order.
//! KafkaSource also uses KafkaBroker's native Partitions and Read frames.
//! A mock request contains `op` and its arguments. The reply contains either `ok`
//! (the result, possibly null) or `error` (a protocol error code).
//! Kafka transaction requests carry the handle returned by `INIT_PRODUCER`
//! in `producer` and a numeric `tx_id` unique within the epoch.
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    io,
    net::SocketAddr,
    ops::Range,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::{JoinHandle, JoinSet},
    time::timeout,
};

const TIMEOUT: Duration = Duration::from_secs(5);
const MAX_FRAME: u64 = 8 * 1024 * 1024;

async fn read_frame(reader: &mut BufReader<TcpStream>) -> io::Result<Option<Value>> {
    let mut line = Vec::new();
    if reader.take(MAX_FRAME).read_until(b'\n', &mut line).await? == 0 {
        return Ok(None);
    }
    if line.last() != Some(&b'\n') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "incomplete JSON frame",
        ));
    }
    Ok(Some(serde_json::from_slice(&line)?))
}

async fn write_frame(socket: &mut TcpStream, value: &Value) -> io::Result<()> {
    let mut line = serde_json::to_vec(value)?;
    line.push(b'\n');
    socket.write_all(&line).await
}

pub struct Client(BufReader<TcpStream>);

impl Client {
    pub async fn connect(addr: SocketAddr) -> io::Result<Self> {
        Ok(Self(BufReader::new(
            timeout(TIMEOUT, TcpStream::connect(addr)).await??,
        )))
    }

    pub async fn request(&mut self, request: Value) -> io::Result<Value> {
        timeout(TIMEOUT, async {
            write_frame(self.0.get_mut(), &request).await?;
            let mut reply = read_frame(&mut self.0)
                .await?
                .ok_or(io::ErrorKind::UnexpectedEof)?;
            if let Some(error) = reply["error"].as_str() {
                return Err(io::Error::other(error.to_owned()));
            }
            reply.get_mut("ok").map(Value::take).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "missing response status")
            })
        })
        .await?
    }

    /// Wait for the peer to release the session, including uncommitted writes.
    pub async fn close(mut self) -> io::Result<()> {
        self.0.get_mut().shutdown().await?;
        if timeout(TIMEOUT, read_frame(&mut self.0)).await??.is_some() {
            return Err(io::Error::other("unexpected trailing response"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct RecordedRequest {
    pub connection: usize,
    pub request: Value,
    pub error: Option<&'static str>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ConnectionStats {
    pub opened: usize,
    pub active: usize,
    pub peak: usize,
    /// Number of requests after the first exchange on a socket.
    pub reused: usize,
}

type Reply<T = Value> = Result<T, &'static str>;

pub trait Protocol: Default + Send + 'static {
    type Session: Default + Send;
    fn execute(&mut self, session: &mut Self::Session, request: &Value) -> Reply;
}

#[derive(Default)]
struct State<P> {
    backend: P,
    requests: Vec<RecordedRequest>,
    stats: ConnectionStats,
}

pub struct MockServer<P> {
    pub addr: SocketAddr,
    state: Arc<Mutex<State<P>>>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<io::Result<()>>,
}

impl<P: Protocol> MockServer<P> {
    pub async fn start() -> io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let state = Arc::new(Mutex::new(State::<P>::default()));
        let shared = state.clone();
        let (stop, mut stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::<io::Result<()>>::new();
            loop {
                tokio::select! {
                    _ = &mut stopped => break,
                    Some(done) = connections.join_next(), if !connections.is_empty() => {
                        if let Err(error) = done? {
                            // A crashed writer or malformed frame only ends its own session.
                            match error.kind() {
                                io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
                                | io::ErrorKind::UnexpectedEof | io::ErrorKind::InvalidData => {}
                                _ => return Err(error),
                            }
                        }
                    }
                    accepted = listener.accept() => {
                        let (socket, _) = accepted?;
                        let shared = shared.clone();
                        let id = {
                            let stats = &mut shared.lock().unwrap().stats;
                            stats.opened += 1;
                            stats.active += 1;
                            stats.peak = stats.peak.max(stats.active);
                            stats.opened
                        };
                        connections.spawn(async move {
                            let mut reader = BufReader::new(socket);
                            let result = serve(&mut reader, id, &shared).await;
                            shared.lock().unwrap().stats.active -= 1;
                            result
                        });
                    }
                }
            }
            drop(listener);
            connections.shutdown().await;
            Ok(())
        });
        Ok(Self {
            addr,
            state,
            stop,
            task,
        })
    }

    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.state.lock().unwrap().requests.clone()
    }

    pub fn stats(&self) -> ConnectionStats {
        self.state.lock().unwrap().stats
    }

    pub async fn shutdown(self) -> io::Result<()> {
        let _ = self.stop.send(());
        self.task.await?
    }
}

async fn serve<P: Protocol>(
    reader: &mut BufReader<TcpStream>,
    connection: usize,
    shared: &Mutex<State<P>>,
) -> io::Result<()> {
    let mut session = P::Session::default();
    let mut reused = false;
    while let Some(request) = read_frame(reader).await? {
        let connector_read = request.get("op").is_none()
            && (request.get("Read").is_some() || request.get("Partitions").is_some());
        let result = {
            let mut state = shared.lock().unwrap();
            let result = state.backend.execute(&mut session, &request);
            state.requests.push(RecordedRequest {
                connection,
                request,
                error: result.as_ref().err().copied(),
            });
            state.stats.reused += usize::from(reused);
            reused = true;
            result
        };
        let reply = match result {
            // KafkaBroker's TCP transport serializes a Rust Result directly.
            result if connector_read => serde_json::to_value(result)?,
            Ok(value) => json!({"ok": value}),
            Err(code) => json!({"error": code}),
        };
        write_frame(reader.get_mut(), &reply).await?;
    }
    Ok(())
}

fn text<'a>(request: &'a Value, field: &'static str) -> Reply<&'a str> {
    request[field]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or(field)
}

fn number(request: &Value, field: &'static str) -> Reply<u64> {
    request[field].as_u64().ok_or(field)
}

fn batch<'a>(request: &'a Value, field: &'static str) -> Reply<&'a [Value]> {
    request[field].as_array().map(Vec::as_slice).ok_or(field)
}

pub type KafkaMockServer = MockServer<Kafka>;
type TopicPartition = (String, u64);
type Logs = BTreeMap<TopicPartition, Vec<Record>>;

fn partition(request: &Value) -> Reply<TopicPartition> {
    Ok((
        text(request, "topic")?.into(),
        number(request, "partition")?,
    ))
}

// Reserve offsets at produce time. Abort leaves a gap, never a reusable offset.
enum Record {
    Staged(Value),
    Committed(Value),
    Aborted,
}

enum Decision {
    Commit,
    Abort,
}

struct Transaction {
    id: u64,
    prepared: bool,
    batches: Vec<(TopicPartition, Range<usize>)>,
}

struct Producer {
    id: u64,
    epoch: u64,
    pending: Option<Transaction>,
    // Epoch and transaction sequence distinguish a replay from a later batch.
    decisions: BTreeMap<(u64, u64), Decision>,
}

impl Producer {
    fn finish(&mut self, logs: &mut Logs, decision: Decision) {
        let Some(tx) = self.pending.take() else {
            return;
        };
        for (key, offsets) in tx.batches {
            for record in &mut logs.get_mut(&key).unwrap()[offsets] {
                let Record::Staged(value) = record else {
                    unreachable!()
                };
                *record = match decision {
                    Decision::Commit => Record::Committed(value.take()),
                    Decision::Abort => Record::Aborted,
                };
            }
        }
        self.decisions.insert((self.epoch, tx.id), decision);
    }
}

#[derive(Default)]
pub struct Kafka {
    logs: Logs,
    offsets: BTreeMap<(String, TopicPartition), u64>,
    producers: BTreeMap<String, Producer>,
    fail_next_commit: bool,
}

impl KafkaMockServer {
    pub fn fail_next_commit(&self) {
        self.state.lock().unwrap().backend.fail_next_commit = true;
    }
}

impl Kafka {
    fn init(&mut self, name: &str) -> Value {
        let id = self.producers.len() as u64 + 1;
        let producer = self
            .producers
            .entry(name.into())
            .or_insert_with(|| Producer {
                id,
                epoch: 0,
                pending: None,
                decisions: BTreeMap::new(),
            });
        producer.finish(&mut self.logs, Decision::Abort);
        producer.epoch += 1;
        json!({"transactional_id": name, "producer_id": producer.id, "epoch": producer.epoch})
    }

    fn fetch(&self, request: &Value) -> Reply {
        let committed = match text(request, "isolation")? {
            "read_committed" => true,
            "read_uncommitted" => false,
            _ => return Err("INVALID_ISOLATION"),
        };
        let start = number(request, "offset")?;
        let mut records = Vec::new();
        if let Some(log) = self.logs.get(&partition(request)?) {
            for (offset, record) in log.iter().enumerate() {
                let value = match record {
                    // The first unresolved offset bounds the stable prefix, even
                    // when a different producer has already committed later data.
                    Record::Staged(_) if committed => break,
                    Record::Staged(value) | Record::Committed(value) => value,
                    Record::Aborted => continue,
                };
                if offset as u64 >= start {
                    records.push(json!({"offset": offset, "value": value}));
                }
            }
        }
        Ok(Value::Array(records))
    }

    fn transaction(&mut self, op: &str, request: &Value) -> Reply {
        let handle = &request["producer"];
        let producer = self
            .producers
            .get_mut(text(handle, "transactional_id")?)
            .ok_or("UNKNOWN_PRODUCER")?;
        if producer.id != number(handle, "producer_id")?
            || producer.epoch != number(handle, "epoch")?
        {
            return Err("PRODUCER_FENCED");
        }
        let id = number(request, "tx_id")?;
        if let Some(decision) = producer.decisions.get(&(producer.epoch, id)) {
            return match (op, decision) {
                ("COMMIT_TX", Decision::Commit) => Ok(json!("ALREADY_COMMITTED")),
                ("ABORT_TX", Decision::Abort) => Ok(json!("ALREADY_ABORTED")),
                _ => Err("TRANSACTION_CLOSED"),
            };
        }
        if op == "BEGIN_TX" && producer.pending.is_none() {
            producer.pending = Some(Transaction {
                id,
                prepared: false,
                batches: Vec::new(),
            });
            return Ok(Value::Null);
        }
        let tx = producer
            .pending
            .as_mut()
            .filter(|tx| tx.id == id)
            .ok_or("NO_TRANSACTION")?;
        match op {
            "PRODUCE_TX" if !tx.prepared => {
                let key = partition(request)?;
                let values = batch(request, "values")?;
                let log = self.logs.entry(key.clone()).or_default();
                let start = log.len();
                log.extend(values.iter().cloned().map(Record::Staged));
                tx.batches.push((key, start..log.len()));
                Ok(json!(start))
            }
            "PREPARE_COMMIT" => {
                tx.prepared = true;
                Ok(Value::Null)
            }
            "COMMIT_TX" if tx.prepared => {
                if std::mem::take(&mut self.fail_next_commit) {
                    return Err("TRANSIENT_COMMIT");
                }
                producer.finish(&mut self.logs, Decision::Commit);
                Ok(json!("COMMITTED"))
            }
            "ABORT_TX" => {
                producer.finish(&mut self.logs, Decision::Abort);
                Ok(json!("ABORTED"))
            }
            _ => Err("INVALID_TX_STATE"),
        }
    }
}

impl Protocol for Kafka {
    type Session = ();

    fn execute(&mut self, _: &mut (), request: &Value) -> Reply {
        // Expose the same log to the connector's bounded KafkaSource.
        if let Some(topic) = request["Partitions"].as_str() {
            let partitions: Vec<_> = self
                .logs
                .iter()
                .filter(|((name, _), _)| name == topic)
                .map(|((_, p), log)| {
                    (
                        flink_connectors::KafkaTopicPartition::new(topic, *p as i32),
                        log.len(),
                    )
                })
                .collect();
            return Ok(json!({"number": 0, "records": [], "partitions": partitions}));
        }
        if let Some(args) = request.get("Read") {
            let (partition, offset, limit): (flink_connectors::KafkaTopicPartition, u64, usize) =
                serde_json::from_value(args.clone()).map_err(|_| "invalid Read")?;
            let query = json!({"topic": partition.topic, "partition": partition.partition,
                "offset": offset, "isolation": "read_committed"});
            let rows = self.fetch(&query)?;
            let mut records = Vec::new();
            for row in rows.as_array().unwrap().iter().take(limit) {
                let mut record = flink_connectors::KafkaRecord::new(
                    &partition.topic,
                    partition.partition,
                    text(row, "value")?,
                );
                record.offset = number(row, "offset")?;
                records.push(record);
            }
            return Ok(json!({"number": 0, "records": records, "partitions": []}));
        }
        match text(request, "op")? {
            "INIT_PRODUCER" => Ok(self.init(text(request, "transactional_id")?)),
            "FETCH" => self.fetch(request),
            op @ ("COMMIT_OFFSET" | "FETCH_OFFSET") => {
                let key = (text(request, "group")?.into(), partition(request)?);
                if op == "COMMIT_OFFSET" {
                    self.offsets.insert(key.clone(), number(request, "offset")?);
                }
                Ok(json!(self.offsets.get(&key)))
            }
            op @ ("BEGIN_TX" | "PRODUCE_TX" | "PREPARE_COMMIT" | "COMMIT_TX" | "ABORT_TX") => {
                self.transaction(op, request)
            }
            _ => Err("UNKNOWN_OPERATION"),
        }
    }
}

pub type HBaseMockServer = MockServer<HBase>;
// Both GET and SCAN encode a cell as [timestamp, value].
type Family = BTreeMap<String, (u64, Value)>;
type Row = BTreeMap<String, Family>;
type Rows = BTreeMap<String, Row>;

#[derive(Default)]
pub struct HBase {
    tables: BTreeMap<String, Rows>,
}

fn column(request: &Value) -> Reply<Option<(&str, &str)>> {
    if request.get("cf").is_none() && request.get("qualifier").is_none() {
        return Ok(None);
    }
    Ok(Some((text(request, "cf")?, text(request, "qualifier")?)))
}

impl HBase {
    fn put(rows: &mut Rows, cells: &[Value]) -> Reply {
        // Validate the whole batch before changing any row.
        let writes = cells
            .iter()
            .map(|cell| {
                Ok((
                    text(cell, "row")?,
                    text(cell, "cf")?,
                    text(cell, "qualifier")?,
                    number(cell, "timestamp")?,
                    cell.get("value").ok_or("value")?,
                ))
            })
            .collect::<Reply<Vec<_>>>()?;
        for (row, cf, qualifier, timestamp, value) in writes {
            let family = rows
                .entry(row.into())
                .or_default()
                .entry(cf.into())
                .or_default();
            if family.get(qualifier).is_none_or(|(ts, _)| timestamp >= *ts) {
                family.insert(qualifier.into(), (timestamp, value.clone()));
            }
        }
        Ok(Value::Null)
    }

    fn delete(rows: &mut Rows, request: &Value) -> Reply {
        let key = text(request, "row")?;
        let Some((cf, qualifier)) = column(request)? else {
            return Ok(json!(rows.remove(key).is_some()));
        };
        let Some(row) = rows.get_mut(key) else {
            return Ok(json!(false));
        };
        let Some(family) = row.get_mut(cf) else {
            return Ok(json!(false));
        };
        let deleted = family.remove(qualifier).is_some();
        if family.is_empty() {
            row.remove(cf);
        }
        if row.is_empty() {
            rows.remove(key);
        }
        Ok(json!(deleted))
    }
}

impl Protocol for HBase {
    type Session = ();

    fn execute(&mut self, _: &mut (), request: &Value) -> Reply {
        let name = text(request, "table")?;
        let op = text(request, "op")?;
        if op == "CREATE_TABLE" {
            if self.tables.contains_key(name) {
                return Err("TABLE_EXISTS");
            }
            self.tables.insert(name.into(), Rows::new());
            return Ok(Value::Null);
        }
        let rows = self.tables.get_mut(name).ok_or("UNKNOWN_TABLE")?;
        match op {
            "PUT" => Self::put(rows, std::slice::from_ref(request)),
            "BATCH_PUT" => Self::put(rows, batch(request, "cells")?),
            "GET" => {
                let row = rows.get(text(request, "row")?);
                match column(request)? {
                    Some((cf, qualifier)) => {
                        Ok(json!(row.and_then(|row| row.get(cf)?.get(qualifier))))
                    }
                    None => Ok(json!(row)),
                }
            }
            "SCAN" => {
                let start = request["start_row"].as_str().ok_or("start_row")?;
                let end = request["end_row"].as_str().ok_or("end_row")?;
                if start > end {
                    return Err("INVALID_RANGE");
                }
                let limit = number(request, "limit")? as usize;
                let result = rows
                    .range(start.to_owned()..end.to_owned())
                    .take(limit)
                    .map(|(key, row)| json!({"row": key, "cells": row}))
                    .collect();
                Ok(Value::Array(result))
            }
            "DELETE" => Self::delete(rows, request),
            _ => Err("UNKNOWN_OPERATION"),
        }
    }
}

pub type JdbcMockServer = MockServer<Jdbc>;

// Keep integer keys in numeric order and distinct from their string spelling.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Key {
    Integer(i128),
    Text(String),
}

fn key(value: &Value) -> Option<Key> {
    match value {
        Value::String(s) => Some(Key::Text(s.clone())),
        Value::Number(n) => Some(Key::Integer(
            n.as_i64()
                .map(i128::from)
                .or_else(|| n.as_u64().map(i128::from))?,
        )),
        _ => None,
    }
}

#[derive(Clone)]
struct Table {
    primary_key: String,
    rows: BTreeMap<Key, Value>,
}

#[derive(Clone, Default)]
pub struct Jdbc {
    tables: BTreeMap<String, Table>,
}

impl Jdbc {
    fn write(&mut self, request: &Value) -> Reply {
        let name = text(request, "table")?;
        let insert = match text(request, "op")? {
            "CREATE_TABLE" => {
                if self.tables.contains_key(name) {
                    return Err("TABLE_EXISTS");
                }
                self.tables.insert(
                    name.into(),
                    Table {
                        primary_key: text(request, "primary_key")?.into(),
                        rows: BTreeMap::new(),
                    },
                );
                return Ok(Value::Null);
            }
            "INSERT_BATCH" => true,
            "UPSERT_BATCH" => false,
            _ => return Err("UNKNOWN_OPERATION"),
        };
        let table = self.tables.get_mut(name).ok_or("UNKNOWN_TABLE")?;
        let rows = batch(request, "rows")?;
        let mut writes = BTreeMap::new();
        for row in rows {
            let pk = key(&row[&table.primary_key]).ok_or("INVALID_PRIMARY_KEY")?;
            if insert && (table.rows.contains_key(&pk) || writes.contains_key(&pk)) {
                return Err("DUPLICATE_KEY");
            }
            writes.insert(pk, row.clone());
        }
        table.rows.extend(writes);
        Ok(json!(rows.len()))
    }

    fn select(&self, request: &Value) -> Reply {
        let table = self
            .tables
            .get(text(request, "table")?)
            .ok_or("UNKNOWN_TABLE")?;
        let filter = request
            .get("where")
            .map(|f| f.as_object().ok_or("where"))
            .transpose()?;
        let mut rows: Vec<_> = table
            .rows
            .values()
            .filter(|row| {
                filter.is_none_or(|fields| fields.iter().all(|(k, v)| row.get(k) == Some(v)))
            })
            .collect();
        if let Some(field) = request.get("order_by") {
            let field = field.as_str().ok_or("order_by")?;
            rows.sort_by_cached_key(|row| key(&row[field]));
        }
        if request["desc"] == true {
            rows.reverse();
        }
        Ok(json!(rows))
    }
}

impl Protocol for Jdbc {
    // An isolated view for read-your-writes and a write set to replay at commit.
    // Closing the socket drops both, just like ROLLBACK.
    type Session = Option<(Jdbc, Vec<Value>)>;

    fn execute(&mut self, session: &mut Self::Session, request: &Value) -> Reply {
        match text(request, "op")? {
            "BEGIN" => {
                if session.is_some() {
                    return Err("TRANSACTION_ACTIVE");
                }
                *session = Some((self.clone(), Vec::new()));
                Ok(Value::Null)
            }
            "ROLLBACK" => {
                session.take().ok_or("NO_TRANSACTION")?;
                Ok(Value::Null)
            }
            "COMMIT" => {
                let (_, writes) = session.take().ok_or("NO_TRANSACTION")?;
                // Preserve concurrent writes and recheck INSERT conflicts before
                // publishing any changes from this session.
                let mut committed = self.clone();
                for write in writes {
                    committed.write(&write)?;
                }
                *self = committed;
                Ok(Value::Null)
            }
            "SELECT" => match session {
                Some((view, _)) => view.select(request),
                None => self.select(request),
            },
            _ => match session {
                Some((view, writes)) => {
                    let result = view.write(request)?;
                    writes.push(request.clone());
                    Ok(result)
                }
                None => self.write(request),
            },
        }
    }
}

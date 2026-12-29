//! Translate the connector's operations into broker, leader and coordinator RPCs.
use super::{
    invalid, wire_protocol::*, KafkaRecord, KafkaTopicPartition, Reply, Request, Transaction,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Mutex,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub(super) struct Client {
    bootstrap: String,
    transactions: Mutex<BTreeMap<u64, Transaction<ActiveTransaction>>>,
}

struct ActiveTransaction {
    id: String,
    producer: ProducerIdentity,
}

type Batches = BTreeMap<KafkaTopicPartition, Vec<RawRecordInput>>;

fn group_records(rows: Vec<KafkaRecord>) -> Result<Batches> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| invalid("system time before Unix epoch"))?
        .as_millis() as i64;
    let mut batches = Batches::new();
    for row in rows {
        batches
            .entry(row.topic_partition)
            .or_default()
            .push(RawRecordInput::new(
                row.key,
                Some(row.value),
                row.timestamp.unwrap_or(now),
            ));
    }
    Ok(batches)
}

fn check(operation: &str, code: i16) -> Result<()> {
    match code {
        ERR_NONE => Ok(()),
        ERR_UNKNOWN_TOPIC_OR_PARTITION | ERR_LEADER_NOT_AVAILABLE | ERR_NOT_LEADER_OR_FOLLOWER => {
            Err(RhError::new(
                ErrorCode::Backpressure,
                format!("Kafka {operation} error {code}"),
            ))
        }
        _ => Err(kafka_code_err(operation, code, None)),
    }
}

// Only retry explicit leadership/metadata errors. Timeouts on non-idempotent
// Produce are ambiguous and must not automatically replay the records.
fn retry<T>(mut operation: impl FnMut() -> Result<T>) -> Result<T> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match operation() {
            Err(e) if e.code() == ErrorCode::Backpressure && Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(100));
            }
            result => return result,
        }
    }
}

fn connect_node(host: &str, port: i32) -> Result<KafkaWireClient> {
    if port <= 0 || port > 65535 || host.is_empty() {
        return Err(wire_err("invalid Kafka broker address"));
    }
    if host.contains(':') {
        KafkaWireClient::connect(format!("[{host}]:{port}"))
    } else {
        KafkaWireClient::connect(format!("{host}:{port}"))
    }
}

impl MetadataResponse {
    fn broker(&self, id: i32) -> Result<KafkaWireClient> {
        let node = self
            .brokers
            .iter()
            .find(|node| node.node_id == id)
            .ok_or_else(|| {
                RhError::new(
                    ErrorCode::Backpressure,
                    format!("Kafka broker {id} not ready"),
                )
            })?;
        connect_node(&node.host, node.port)
    }

    fn topic(&self, topic: &str) -> Result<&TopicMetadata> {
        let metadata = self
            .topics
            .iter()
            .find(|t| t.name == topic)
            .ok_or_else(|| wire_err(format!("missing metadata for topic {topic}")))?;
        check("Metadata", metadata.error_code)?;
        Ok(metadata)
    }

    fn leader(&self, tp: &KafkaTopicPartition) -> Result<KafkaWireClient> {
        let partition = self
            .topic(&tp.topic)?
            .partitions
            .iter()
            .find(|p| p.partition_index == tp.partition)
            .ok_or_else(|| invalid(format!("unknown Kafka partition {tp:?}")))?;
        check("Metadata partition", partition.error_code)?;
        self.broker(partition.leader_id)
    }

    fn offset(&self, tp: &KafkaTopicPartition, time: i64) -> Result<u64> {
        let mut offsets = self
            .leader(tp)?
            .list_offsets(&tp.topic, &[(tp.partition, time)])?;
        let info = offsets
            .pop()
            .filter(|o| o.partition_index == tp.partition)
            .ok_or_else(|| wire_err("missing ListOffsets partition"))?;
        check("ListOffsets", info.error_code)?;
        info.offset
            .try_into()
            .map_err(|_| wire_err("invalid Kafka log offset"))
    }
}

impl Client {
    pub(super) fn new(bootstrap: &str) -> Self {
        Self {
            bootstrap: bootstrap.into(),
            transactions: Mutex::default(),
        }
    }

    fn connect(&self) -> Result<KafkaWireClient> {
        KafkaWireClient::connect(&self.bootstrap)
    }

    pub(super) fn api_versions(&self, version: i16) -> Result<BTreeMap<i16, (i16, i16)>> {
        Ok(self
            .connect()?
            .api_versions_with_version(version)?
            .into_iter()
            .map(|v| (v.api_key, (v.min_version, v.max_version)))
            .collect())
    }

    fn metadata(&self, topic: &str) -> Result<MetadataResponse> {
        self.connect()?.metadata(Some(&[topic.into()]))
    }

    fn create_topic(&self, topic: &str, count: i32) -> Result<()> {
        if count <= 0 {
            return Err(invalid("invalid partition count"));
        }
        let metadata = self.connect()?.metadata(Some(&[]))?;
        metadata
            .broker(metadata.controller_id)?
            .create_topics(topic, count, 1, 10_000)
    }

    fn partitions(&self, topic: &str) -> Result<Vec<(KafkaTopicPartition, u64)>> {
        let metadata = self.metadata(topic)?;
        let mut partitions = Vec::new();
        for p in &metadata.topic(topic)?.partitions {
            let tp = KafkaTopicPartition::new(topic, p.partition_index);
            let end = metadata.offset(&tp, OFFSET_TIMESTAMP_LATEST)?;
            partitions.push((tp, end));
        }
        partitions.sort_by_key(|(tp, _)| tp.partition);
        Ok(partitions)
    }

    pub(super) fn earliest_offset(&self, tp: &KafkaTopicPartition) -> Result<u64> {
        retry(|| {
            self.metadata(&tp.topic)?
                .offset(tp, OFFSET_TIMESTAMP_EARLIEST)
        })
    }

    pub(super) fn read(
        &self,
        tp: &KafkaTopicPartition,
        offset: u64,
        limit: usize,
        isolation_level: i8,
    ) -> Result<Reply> {
        let mut reply = Reply {
            next_fetch_offset: offset,
            ..Reply::default()
        };
        let mut start = i64::try_from(offset).map_err(|_| invalid("Kafka offset exceeds i64"))?;
        let mut end = i64::MAX;
        while start < end && reply.records.len() < limit {
            let page = retry(|| {
                let mut leader = self.metadata(&tp.topic)?.leader(tp)?;
                let page = leader.fetch(&FetchPartitionRequest {
                    topic: tp.topic.clone(),
                    partition: tp.partition,
                    fetch_offset: start,
                    max_wait_ms: 10,
                    partition_max_bytes: 4 << 20,
                    isolation_level,
                })?;
                check("Fetch", page.error_code)?;
                Ok(page)
            })?;
            // Freeze the first page's boundary to avoid chasing new appends.
            // Open transactions may keep the stable offset below the watermark.
            end = end.min(if isolation_level == ISOLATION_READ_COMMITTED {
                page.last_stable_offset
            } else {
                page.high_watermark
            });
            if end < 0 {
                return Err(wire_err("negative Kafka visibility boundary"));
            }
            for record in page.records {
                if record.offset >= end {
                    break;
                }
                reply.records.push(KafkaRecord {
                    topic_partition: tp.clone(),
                    offset: record.offset as u64,
                    key: record.key,
                    value: record.value.unwrap_or_default(),
                    timestamp: (record.timestamp != -1).then_some(record.timestamp),
                });
                if reply.records.len() == limit {
                    reply.next_fetch_offset = record.offset as u64 + 1;
                    return Ok(reply);
                }
            }
            let next = page.next_fetch_offset.min(end);
            if next <= start {
                break;
            }
            start = next;
            reply.next_fetch_offset = next as u64;
        }
        Ok(reply)
    }

    fn produce(&self, batches: &Batches, txn: Option<&ActiveTransaction>) -> Result<()> {
        // Each transaction uses a fresh producer, with one batch per partition.
        let options = match txn {
            Some(t) => RecordBatchEncodeOptions::transactional(
                t.producer.producer_id,
                t.producer.producer_epoch,
                0,
            ),
            None => RecordBatchEncodeOptions::non_transactional(),
        };
        for (tp, records) in batches {
            let batch = encode_record_batch_v2(records, &options)?;
            let request = [(tp.topic.clone(), vec![(tp.partition, batch)])];
            retry(|| {
                let mut leader = self.metadata(&tp.topic)?.leader(tp)?;
                let results = leader.produce(txn.map(|t| t.id.as_str()), &request, 10_000)?;
                let result = results
                    .iter()
                    .find(|r| r.topic == tp.topic && r.partition_index == tp.partition)
                    .ok_or_else(|| wire_err("missing Produce partition"))?;
                check("Produce", result.error_code)
            })?;
        }
        Ok(())
    }

    fn coordinator(&self, id: &str) -> Result<KafkaWireClient> {
        let node = self
            .connect()?
            .find_coordinator(id, COORDINATOR_KEY_TRANSACTION)?;
        connect_node(&node.host, node.port)
    }

    fn prepare(&self, batches: Batches) -> Result<u64> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let handle = NEXT.fetch_add(1, Ordering::Relaxed);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| invalid("system time before Unix epoch"))?
            .as_nanos();
        let id = format!("rust-flink-{}-{now}-{handle}", std::process::id());
        let mut coordinator = self.coordinator(&id)?;
        let producer = coordinator.init_producer_id(Some(&id), 60_000)?;
        let txn = ActiveTransaction { id, producer };
        let mut topics: BTreeMap<String, Vec<i32>> = BTreeMap::new();
        for tp in batches.keys() {
            topics
                .entry(tp.topic.clone())
                .or_default()
                .push(tp.partition);
        }
        let result = coordinator
            .add_partitions_to_txn(
                &txn.id,
                txn.producer.producer_id,
                txn.producer.producer_epoch,
                &topics.into_iter().collect::<Vec<_>>(),
            )
            .and_then(|()| self.produce(&batches, Some(&txn)));
        if let Err(error) = result {
            // Best effort rollback if a later partition rejected the write.
            let _ = coordinator.end_txn(
                &txn.id,
                txn.producer.producer_id,
                txn.producer.producer_epoch,
                false,
            );
            return Err(error);
        }
        self.transactions
            .lock()
            .unwrap()
            .insert(handle, Transaction::Prepared(txn));
        Ok(handle)
    }

    fn finish_transaction(&self, handle: u64, committed: bool) -> Result<u64> {
        let mut transactions = self.transactions.lock().unwrap();
        let state = transactions
            .get_mut(&handle)
            .ok_or_else(|| invalid("unknown Kafka transaction"))?;
        match state {
            Transaction::Committed if committed => return Ok(1),
            Transaction::Aborted if !committed => return Ok(0),
            Transaction::Prepared(txn) => self.coordinator(&txn.id)?.end_txn(
                &txn.id,
                txn.producer.producer_id,
                txn.producer.producer_epoch,
                committed,
            )?,
            _ => return Err(invalid("conflicting Kafka transaction outcome")),
        }
        *state = if committed {
            Transaction::Committed
        } else {
            Transaction::Aborted
        };
        Ok(0)
    }

    pub(super) fn execute(&self, request: Request) -> Result<Reply> {
        let mut reply = Reply::default();
        match request {
            Request::Create(topic, n) => retry(|| self.create_topic(&topic, n))?,
            Request::Partitions(topic) => reply.partitions = retry(|| self.partitions(&topic))?,
            Request::Read(tp, offset, limit) => {
                return self.read(&tp, offset, limit, ISOLATION_READ_COMMITTED)
            }
            Request::Append(rows) => self.produce(&group_records(rows)?, None)?,
            Request::Prepare(rows) => reply.number = self.prepare(group_records(rows)?)?,
            Request::Commit(id) => reply.number = self.finish_transaction(id, true)?,
            Request::Abort(id) => reply.number = self.finish_transaction(id, false)?,
            Request::Group(..) | Request::Save(..) => {
                return Err(invalid(
                    "consumer group offsets are unsupported for kafka://",
                ));
            }
        }
        Ok(reply)
    }
}

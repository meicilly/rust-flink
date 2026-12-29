use super::{store::validate_filter, wire, MongoConfig, MongoDeliveryGuarantee, MongoStore};
use crate::common::invalid;
use crate::{CommitRequest, CommitStatus, Committer, Sink, SinkWriter};
use rh_common_error::{Result, RhError};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::{mpsc, Arc, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// Operations in a batch execute in input order, including repeated writes to one key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "camelCase")]
pub enum MongoWriteOperation {
    InsertOne {
        document: Value,
    },
    ReplaceOne {
        filter: Value,
        replacement: Value,
        upsert: bool,
    },
    UpdateOne {
        filter: Value,
        update: Value,
        upsert: bool,
    },
    DeleteOne {
        filter: Value,
    },
}

impl MongoWriteOperation {
    pub fn insert_one(document: Value) -> Self {
        Self::InsertOne { document }
    }

    pub fn replace_one(filter: Value, replacement: Value, upsert: bool) -> Self {
        Self::ReplaceOne {
            filter,
            replacement,
            upsert,
        }
    }

    pub fn upsert_by_id(id: Value, replacement: Value) -> Self {
        Self::replace_one(json!({"_id": id}), replacement, true)
    }

    pub fn update_one(filter: Value, update: Value, upsert: bool) -> Self {
        Self::UpdateOne {
            filter,
            update,
            upsert,
        }
    }

    pub fn delete_one(filter: Value) -> Self {
        Self::DeleteOne { filter }
    }

    pub fn validate(&self) -> Result<()> {
        match self {
            Self::InsertOne { document } => {
                if !document.is_object() {
                    return Err(invalid("InsertOne document must be a JSON object"));
                }
            }
            Self::DeleteOne { filter } => validate_filter(filter)?,
            Self::ReplaceOne {
                filter,
                replacement,
                ..
            } => {
                validate_filter(filter)?;
                if replacement
                    .as_object()
                    .is_none_or(|fields| fields.keys().any(|name| name.starts_with('$')))
                {
                    return Err(invalid("ReplaceOne requires a replacement document"));
                }
            }
            Self::UpdateOne { filter, update, .. } => {
                validate_filter(filter)?;
                let fields = update
                    .as_object()
                    .filter(|f| !f.is_empty())
                    .ok_or_else(|| invalid("UpdateOne requires a nonempty update document"))?;
                if fields.keys().any(|name| name.starts_with('$')) {
                    for (op, spec) in fields {
                        if !matches!(op.as_str(), "$set" | "$setOnInsert" | "$inc" | "$unset")
                            || !spec.is_object()
                        {
                            return Err(invalid(format!("invalid MongoDB update operator {op}")));
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MongoBulkWriteResult {
    pub inserted_count: u64,
    pub matched_count: u64,
    pub modified_count: u64,
    pub deleted_count: u64,
    pub upserted_count: u64,
}

/// With exactly-once delivery, all flushes between checkpoints stage operations
/// in one transaction. Other modes write directly to the collection.
#[derive(Clone)]
pub struct MongoSink {
    config: MongoConfig,
    store: Option<MongoStore>,
}

impl MongoSink {
    pub fn new(config: MongoConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            store: None,
        })
    }

    pub fn with_store(config: MongoConfig, store: MongoStore) -> Result<Self> {
        config.validate_common()?;
        Ok(Self {
            config,
            store: Some(store),
        })
    }

    pub fn config(&self) -> &MongoConfig {
        &self.config
    }

    fn transactional(&self) -> bool {
        self.config.delivery_guarantee == MongoDeliveryGuarantee::ExactlyOnce
    }

    fn abort(&self, id: u64) -> Result<()> {
        self.config.retry(|attempt| match &self.store {
            Some(store) => store.abort_transaction(id),
            None => wire::abort_transaction(&self.config, attempt, id),
        })
    }
}

/// A sealed transaction, or a receipt for acknowledged at-least-once writes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MongoCommittable {
    pub database: String,
    pub collection: String,
    pub transaction_id: Option<u64>,
    pub operations: u64,
}

pub struct MongoCommitter {
    sink: MongoSink,
}

impl MongoCommitter {
    fn validate(&self, batch: &MongoCommittable) -> Result<()> {
        let c = &self.sink.config;
        if batch.database != c.database
            || batch.collection != c.collection
            || batch.transaction_id.is_some() != self.sink.transactional()
        {
            return Err(invalid("MongoDB checkpoint belongs to a different sink"));
        }
        Ok(())
    }

    pub fn abort(&self, batch: &MongoCommittable) -> Result<()> {
        self.validate(batch)?;
        let id = batch
            .transaction_id
            .ok_or_else(|| invalid("cannot abort acknowledged MongoDB writes"))?;
        self.sink.abort(id)
    }
}

impl Committer<MongoCommittable> for MongoCommitter {
    fn commit(&mut self, requests: &mut [CommitRequest<MongoCommittable>]) -> Result<()> {
        for request in requests {
            self.validate(&request.committable)?;
            let c = &self.sink.config;
            let replay = match request.committable.transaction_id {
                Some(id) => c.retry(|attempt| match &self.sink.store {
                    Some(store) => store.commit_transaction(id),
                    None => wire::commit_transaction(c, attempt, id),
                })?,
                // Receipts must never resubmit a mutation, even on replay.
                None => request.status != CommitStatus::Pending,
            };
            request.status = if replay {
                CommitStatus::AlreadyCommitted
            } else {
                CommitStatus::Committed
            };
        }
        Ok(())
    }
}

struct Buffer {
    sink: MongoSink,
    pending: Vec<MongoWriteOperation>,
    acknowledged: u64,
    transaction_id: Option<u64>,
    // Kept across transport failures until this exact batch is acknowledged.
    prepare_id: Option<String>,
    timer_error: Option<RhError>,
}

impl Buffer {
    fn drain(&mut self) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let c = &self.sink.config;
        if self.sink.transactional() {
            let id = if let Some(store) = &self.sink.store {
                store.prepare_transaction(
                    self.transaction_id,
                    &c.database,
                    &c.collection,
                    &self.pending,
                )?
            } else {
                let batch_id = self
                    .prepare_id
                    .get_or_insert_with(|| flink_core::OperatorID::new().to_string());
                c.retry(|attempt| {
                    wire::prepare_transaction(
                        c,
                        attempt,
                        self.transaction_id,
                        batch_id,
                        &self.pending,
                    )
                })?
            };
            self.transaction_id = Some(id);
            self.prepare_id = None;
        } else {
            c.retry(|attempt| {
                if let Some(store) = &self.sink.store {
                    return store.bulk_write(&c.database, &c.collection, &self.pending);
                }
                match wire::bulk_write(c, attempt, &self.pending)? {
                    wire::WireBulkOutcome::Complete(result) => Ok(result),
                    wire::WireBulkOutcome::Partial {
                        applied_count,
                        error,
                    } => {
                        // Retain only the unacknowledged suffix, even if this was
                        // the last retry. Replaying a prefix could repeat an $inc.
                        self.pending.drain(..applied_count);
                        self.acknowledged += applied_count as u64;
                        Err(error)
                    }
                }
            })?;
        }
        self.acknowledged += self.pending.len() as u64;
        self.pending.clear();
        Ok(())
    }

    fn checkpoint(&mut self) -> Result<()> {
        let c = &self.sink.config;
        if c.flush_on_checkpoint && c.delivery_guarantee != MongoDeliveryGuarantee::None {
            self.drain()?;
        }
        Ok(())
    }

    fn abort_unsealed(&mut self) -> Result<()> {
        if let Some(id) = self.transaction_id {
            self.sink.abort(id)?;
            self.transaction_id = None;
        }
        self.pending.clear();
        Ok(())
    }
}

pub struct MongoSinkWriter {
    buffer: Arc<Mutex<Buffer>>,
    timer: Option<(mpsc::Sender<()>, JoinHandle<()>)>,
    closed: bool,
}

impl Sink<MongoWriteOperation> for MongoSink {
    type Committable = MongoCommittable;
    type Writer = MongoSinkWriter;
    type Committer = MongoCommitter;

    fn create_writer(&self) -> Result<MongoSinkWriter> {
        let buffer = Arc::new(Mutex::new(Buffer {
            sink: self.clone(),
            pending: Vec::new(),
            acknowledged: 0,
            transaction_id: None,
            prepare_id: None,
            timer_error: None,
        }));
        let interval = Duration::from_millis(self.config.batch_interval_ms);
        let timer = if interval.is_zero() {
            None
        } else {
            let shared = buffer.clone();
            let (tx, rx) = mpsc::channel();
            // Holding the buffer lock through a flush makes checkpoints wait
            // for the acknowledgement of any in-flight timer batch.
            let task = thread::Builder::new()
                .name("mongodb-flush".into())
                .spawn(move || {
                    while let Err(mpsc::RecvTimeoutError::Timeout) = rx.recv_timeout(interval) {
                        let mut buffer = shared.lock().unwrap();
                        if buffer.timer_error.is_none() {
                            buffer.timer_error = buffer.drain().err();
                        }
                    }
                })?;
            Some((tx, task))
        };
        Ok(MongoSinkWriter {
            buffer,
            timer,
            closed: false,
        })
    }

    fn create_committer(&self) -> Result<Option<MongoCommitter>> {
        Ok(Some(MongoCommitter { sink: self.clone() }))
    }
}

impl MongoSinkWriter {
    fn buffer(&self) -> Result<MutexGuard<'_, Buffer>> {
        if self.closed {
            return Err(invalid("MongoDB writer closed"));
        }
        let mut buffer = self.buffer.lock().unwrap();
        if let Some(error) = buffer.timer_error.take() {
            return Err(error);
        }
        Ok(buffer)
    }

    fn stop_timer(&mut self) {
        if let Some((tx, task)) = self.timer.take() {
            drop(tx);
            let _ = task.join();
        }
    }
}

impl Drop for MongoSinkWriter {
    fn drop(&mut self) {
        self.stop_timer();
        if let Ok(mut buffer) = self.buffer.lock() {
            let _ = buffer.abort_unsealed();
        }
    }
}

impl SinkWriter<MongoWriteOperation> for MongoSinkWriter {
    type Committable = MongoCommittable;

    fn write(&mut self, operation: &MongoWriteOperation, _: Option<i64>) -> Result<()> {
        let mut buffer = self.buffer()?;
        operation.validate()?;
        if buffer.prepare_id.is_some() {
            // Resolve a lost acknowledgement before appending to the batch.
            buffer.drain()?;
        }
        buffer.pending.push(operation.clone());
        let size = buffer.sink.config.batch_size;
        if size > 0 && buffer.pending.len() >= size {
            buffer.drain()?;
        }
        Ok(())
    }

    fn flush(&mut self, end_of_input: bool) -> Result<()> {
        let mut buffer = self.buffer()?;
        if end_of_input {
            buffer.drain()
        } else {
            buffer.checkpoint()
        }
    }

    fn prepare_commit(&mut self) -> Result<Vec<Self::Committable>> {
        let mut buffer = self.buffer()?;
        buffer.checkpoint()?;
        let operations = std::mem::take(&mut buffer.acknowledged);
        if operations == 0 || buffer.sink.config.delivery_guarantee == MongoDeliveryGuarantee::None
        {
            return Ok(vec![]);
        }
        Ok(vec![MongoCommittable {
            database: buffer.sink.config.database.clone(),
            collection: buffer.sink.config.collection.clone(),
            transaction_id: buffer.transaction_id.take(),
            operations,
        }])
    }

    fn close(&mut self) -> Result<()> {
        if !self.closed {
            self.stop_timer();
            {
                let mut buffer = self.buffer()?;
                if buffer.sink.transactional() {
                    buffer.abort_unsealed()?;
                } else {
                    buffer.drain()?;
                }
            }
            self.closed = true;
        }
        Ok(())
    }
}

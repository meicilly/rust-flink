use super::{http, serialization, ElasticsearchStore};
use crate::common::invalid;
use crate::{CommitRequest, CommitStatus, Committer, Sink, SinkWriter};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::sync::{mpsc, Arc, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ElasticsearchVersion {
    V7,
    V8,
}

impl ElasticsearchVersion {
    pub fn identifier(self) -> &'static str {
        match self {
            Self::V7 => "elasticsearch-7",
            Self::V8 => "elasticsearch-8",
        }
    }
}

/// Policy for item errors remaining after retrying transient failures.
/// Transport and malformed response errors always fail the writer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ElasticsearchFailureHandler {
    Fail,
    Ignore,
}

/// A zero action, byte or interval threshold disables that trigger.
#[derive(Clone)]
pub struct ElasticsearchConfig {
    pub hosts: Vec<String>,
    pub index: String,
    pub version: ElasticsearchVersion,
    pub username: Option<String>,
    pub password: Option<String>,
    pub bulk_flush_max_actions: usize,
    pub bulk_flush_max_size_bytes: usize,
    pub bulk_flush_interval_ms: u64,
    pub bulk_flush_backoff_max_retries: usize,
    pub bulk_flush_backoff_delay_ms: u64,
    pub flush_on_checkpoint: bool,
    pub key_delimiter: String,
    pub failure_handler: ElasticsearchFailureHandler,
    /// Send to /<index>/_bulk and omit _index from the individual actions.
    pub bulk_index_in_path: bool,
    pub scan_fetch_size: usize,
    /// One split scans the whole index. For parallel scans set this to the
    /// number of primary shards in the index.
    pub scan_shards: usize,
    pub query: Value,
    pub scan_scroll: bool,
}

impl Default for ElasticsearchConfig {
    fn default() -> Self {
        Self {
            hosts: vec![],
            index: String::new(),
            version: ElasticsearchVersion::V8,
            username: None,
            password: None,
            bulk_flush_max_actions: 1000,
            bulk_flush_max_size_bytes: 2 * 1024 * 1024,
            bulk_flush_interval_ms: 0,
            bulk_flush_backoff_max_retries: 3,
            bulk_flush_backoff_delay_ms: 50,
            flush_on_checkpoint: true,
            key_delimiter: "_".into(),
            failure_handler: ElasticsearchFailureHandler::Fail,
            bulk_index_in_path: false,
            scan_fetch_size: 1000,
            scan_shards: 1,
            query: json!({"match_all": {}}),
            scan_scroll: false,
        }
    }
}

impl ElasticsearchConfig {
    pub fn new(
        hosts: Vec<String>,
        index: impl Into<String>,
        version: ElasticsearchVersion,
    ) -> Self {
        Self {
            hosts,
            index: index.into(),
            version,
            ..Self::default()
        }
    }

    pub fn validate(&self) -> Result<()> {
        self.validate_common()?;
        if self.hosts.is_empty() {
            return Err(invalid("missing Elasticsearch hosts"));
        }
        for host in &self.hosts {
            http::authority(host)?;
        }
        Ok(())
    }

    pub(super) fn validate_common(&self) -> Result<()> {
        if self.index.is_empty()
            || self.index.len() > 255
            || self.index.starts_with(['-', '_', '+'])
            || matches!(self.index.as_str(), "." | "..")
            || !self
                .index
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-+".contains(&b))
        {
            return Err(invalid("invalid Elasticsearch index"));
        }
        match (&self.username, &self.password) {
            (Some(u), Some(p)) if !u.trim().is_empty() && !u.contains(':') && !p.is_empty() => (),
            (None, None) => (),
            _ => return Err(invalid("supply both Elasticsearch username and password")),
        }
        if self.key_delimiter.is_empty() {
            return Err(invalid("empty key-delimiter"));
        }
        if self.scan_fetch_size == 0 || self.scan_shards == 0 {
            return Err(invalid("scan.fetch-size and scan.shards must be positive"));
        }
        if self.query.as_object().is_none_or(|q| q.len() != 1) {
            return Err(invalid("expected an Elasticsearch query object"));
        }
        Ok(())
    }

    fn metadata_index(&self) -> Option<&str> {
        (!self.bulk_index_in_path).then_some(self.index.as_str())
    }
}

/// Elasticsearch upserts are update actions with doc_as_upsert enabled.
#[derive(Clone, Debug, PartialEq)]
pub enum BulkAction {
    Index { id: Option<String>, document: Value },
    Update { id: String, document: Value },
    Delete { id: String },
    Upsert { id: String, document: Value },
}

impl BulkAction {
    pub fn index(id: impl Into<String>, document: Value) -> Self {
        Self::Index {
            id: Some(id.into()),
            document,
        }
    }
    pub fn insert(document: Value) -> Self {
        Self::Index { id: None, document }
    }
    pub fn update(id: impl Into<String>, document: Value) -> Self {
        Self::Update {
            id: id.into(),
            document,
        }
    }
    pub fn delete(id: impl Into<String>) -> Self {
        Self::Delete { id: id.into() }
    }
    pub fn upsert(id: impl Into<String>, document: Value) -> Self {
        Self::Upsert {
            id: id.into(),
            document,
        }
    }

    pub fn id(&self) -> Option<&str> {
        match self {
            Self::Index { id, .. } => id.as_deref(),
            Self::Update { id, .. } | Self::Delete { id } | Self::Upsert { id, .. } => Some(id),
        }
    }

    pub(super) fn verb(&self) -> &'static str {
        match self {
            Self::Index { .. } => "index",
            Self::Update { .. } | Self::Upsert { .. } => "update",
            Self::Delete { .. } => "delete",
        }
    }

    fn encode(&self, index: Option<&str>, out: &mut Vec<u8>) -> Result<()> {
        let mut meta = json!({});
        if let Some(index) = index {
            meta["_index"] = index.into();
        }
        if let Some(id) = self.id() {
            if id.is_empty() || id.len() > 512 {
                return Err(invalid("document ID must contain 1 to 512 bytes"));
            }
            meta["_id"] = id.into();
        }
        let doc = match self {
            Self::Delete { .. } => None,
            Self::Index { document, .. }
            | Self::Upsert { document, .. }
            | Self::Update { document, .. } => {
                if !document.is_object() {
                    return Err(invalid("Elasticsearch documents must be JSON objects"));
                }
                Some(document)
            }
        };
        serde_json::to_writer(&mut *out, &json!({(self.verb()):meta})).map_err(serialization)?;
        out.push(b'\n');
        if let Some(doc) = doc {
            if self.verb() == "update" {
                out.extend_from_slice(br#"{"doc":"#);
            }
            serde_json::to_writer(&mut *out, doc).map_err(serialization)?;
            match self {
                Self::Upsert { .. } => out.extend_from_slice(br#","doc_as_upsert":true}"#),
                Self::Update { .. } => out.push(b'}'),
                _ => (),
            }
            out.push(b'\n');
        }
        Ok(())
    }
}

#[derive(Default, Clone, Debug, PartialEq)]
pub struct BulkRequest {
    pub actions: Vec<BulkAction>,
}

#[derive(Debug, PartialEq)]
pub struct BulkItemResponse {
    pub status: u16,
    pub error: Option<Value>,
}

impl BulkRequest {
    pub fn new(actions: Vec<BulkAction>) -> Self {
        Self { actions }
    }

    /// Pass None when the target index is part of the request path.
    pub fn encode_ndjson(&self, index: Option<&str>) -> Result<Vec<u8>> {
        let mut body = vec![];
        for action in &self.actions {
            action.encode(index, &mut body)?;
        }
        Ok(body)
    }

    /// The order and count of items must correspond to the submitted actions.
    pub fn parse_response(&self, body: &[u8]) -> Result<Vec<BulkItemResponse>> {
        #[derive(Deserialize)]
        struct BulkResponse {
            #[serde(default, rename = "took")]
            _took: u64,
            errors: Option<bool>,
            items: Vec<Value>,
        }
        let response: BulkResponse = serde_json::from_slice(body).map_err(serialization)?;
        if response.items.len() != self.actions.len() {
            return Err(serialization("mismatched bulk response items"));
        }
        let items = self
            .actions
            .iter()
            .zip(response.items)
            .map(|(action, item)| {
                let result = &item[action.verb()];
                if let (Some(id), Some(returned)) = (action.id(), result.get("_id")) {
                    if returned != id {
                        return Err(serialization("mismatched bulk item ID"));
                    }
                }
                let status = result["status"]
                    .as_u64()
                    .filter(|n| (100..=599).contains(n))
                    .ok_or_else(|| serialization("missing or invalid bulk item status"))?;
                let error = result.get("error").filter(|v| !v.is_null()).cloned();
                Ok(BulkItemResponse {
                    status: status as u16,
                    error,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        // A delete of a missing document can have status 404 without an item error.
        if let Some(errors) = response.errors {
            if errors != items.iter().any(|item| item.error.is_some()) {
                return Err(serialization("inconsistent bulk error flag"));
            }
        }
        Ok(items)
    }
}

#[derive(Clone)]
pub struct ElasticsearchSink {
    config: ElasticsearchConfig,
    store: Option<ElasticsearchStore>,
}

impl ElasticsearchSink {
    pub fn new(config: ElasticsearchConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            store: None,
        })
    }

    pub fn with_store(config: ElasticsearchConfig, store: ElasticsearchStore) -> Result<Self> {
        config.validate_common()?;
        Ok(Self {
            config,
            store: Some(store),
        })
    }

    pub fn config(&self) -> &ElasticsearchConfig {
        &self.config
    }

    fn submit(
        &self,
        request: &BulkRequest,
        body: &[u8],
        attempt: usize,
    ) -> Result<Vec<BulkItemResponse>> {
        let config = &self.config;
        if let Some(store) = &self.store {
            return Ok(request
                .actions
                .iter()
                .map(|a| store.apply(&config.index, a))
                .collect());
        }
        let path = if config.bulk_index_in_path {
            format!("/{}/_bulk", config.index)
        } else {
            "/_bulk".into()
        };
        let response = http::request(config, attempt, "POST", &path, "application/x-ndjson", body)?;
        request.parse_response(&response)
    }
}

/// Receipt for writes already acknowledged by Elasticsearch, including
/// auto-flushed batches since the previous checkpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ElasticsearchCommittable {
    pub index: String,
    pub actions: u64,
}

pub struct ElasticsearchCommitter {
    index: String,
}

impl Committer<ElasticsearchCommittable> for ElasticsearchCommitter {
    fn commit(&mut self, requests: &mut [CommitRequest<ElasticsearchCommittable>]) -> Result<()> {
        for request in requests {
            if request.committable.index != self.index {
                return Err(invalid(
                    "Elasticsearch checkpoint belongs to a different index",
                ));
            }
            // Bulk has no transaction to finalize. Replaying a receipt must
            // never resubmit the original mutations (especially auto IDs).
            request.status = if request.status == CommitStatus::Pending {
                CommitStatus::Committed
            } else {
                CommitStatus::AlreadyCommitted
            };
        }
        Ok(())
    }
}

struct Buffer {
    sink: ElasticsearchSink,
    request: BulkRequest,
    body: Vec<u8>,
    acknowledged: u64,
    timer_error: Option<RhError>,
}

impl Buffer {
    fn push(&mut self, action: &BulkAction) -> Result<()> {
        let config = &self.sink.config;
        action.encode(config.metadata_index(), &mut self.body)?;
        self.request.actions.push(action.clone());
        if (config.bulk_flush_max_actions > 0
            && self.request.actions.len() >= config.bulk_flush_max_actions)
            || (config.bulk_flush_max_size_bytes > 0
                && self.body.len() >= config.bulk_flush_max_size_bytes)
        {
            self.drain()?;
        }
        Ok(())
    }

    fn drain(&mut self) -> Result<()> {
        // A retry of an earlier mutation must never overwrite a later write
        // to the same ID. Split only at flush time so triggers still count
        // all buffered actions, and leave the usual single batch intact.
        let mut ids = HashSet::new();
        let mut boundaries = Vec::new();
        for (i, action) in self.request.actions.iter().enumerate() {
            if let Some(id) = action.id() {
                if !ids.insert(id) {
                    boundaries.push(i);
                    ids.clear();
                    ids.insert(id);
                }
            }
        }
        if boundaries.is_empty() {
            return self.send_batch();
        }
        boundaries.push(self.request.actions.len());
        let mut remaining = std::mem::take(&mut self.request.actions).into_iter();
        let mut start = 0;
        for end in boundaries {
            self.request
                .actions
                .extend(remaining.by_ref().take(end - start));
            self.body = self
                .request
                .encode_ndjson(self.sink.config.metadata_index())?;
            if let Err(error) = self.send_batch() {
                self.request.actions.extend(remaining);
                self.body = self
                    .request
                    .encode_ndjson(self.sink.config.metadata_index())?;
                return Err(error);
            }
            start = end;
        }
        Ok(())
    }

    fn send_batch(&mut self) -> Result<()> {
        let config = &self.sink.config;
        let mut attempt = 0;
        while !self.request.actions.is_empty() {
            let exhausted = attempt >= config.bulk_flush_backoff_max_retries;
            match self.sink.submit(&self.request, &self.body, attempt) {
                Err(e) if !exhausted && matches!(e.code, ErrorCode::Io | ErrorCode::Network) => (),
                Err(e) => return Err(e),
                Ok(items) => {
                    let mut failure = None;
                    let mut pending = Vec::new();
                    for (action, item) in self.request.actions.drain(..).zip(items) {
                        let missing_delete =
                            matches!(action, BulkAction::Delete { .. }) && item.status == 404;
                        if item.error.is_none()
                            && ((200..300).contains(&item.status) || missing_delete)
                        {
                            self.acknowledged += 1;
                            continue;
                        }
                        if exhausted || !http::retryable(item.status) {
                            if config.failure_handler == ElasticsearchFailureHandler::Ignore {
                                continue;
                            }
                            failure.get_or_insert_with(|| {
                                RhError::new(
                                    ErrorCode::State,
                                    format!(
                                        "bulk {} failed with status {}: {}",
                                        action.verb(),
                                        item.status,
                                        item.error.unwrap_or_default()
                                    ),
                                )
                            });
                        }
                        pending.push(action);
                    }
                    self.request.actions = pending;
                    self.body = self.request.encode_ndjson(config.metadata_index())?;
                    if let Some(error) = failure {
                        return Err(error);
                    }
                    if self.request.actions.is_empty() {
                        break;
                    }
                }
            }
            attempt += 1;
            thread::sleep(Duration::from_millis(config.bulk_flush_backoff_delay_ms));
        }
        Ok(())
    }
}

pub struct ElasticsearchSinkWriter {
    buffer: Arc<Mutex<Buffer>>,
    timer: Option<(mpsc::Sender<()>, JoinHandle<()>)>,
    closed: bool,
}

impl Sink<BulkAction> for ElasticsearchSink {
    type Committable = ElasticsearchCommittable;
    type Writer = ElasticsearchSinkWriter;
    type Committer = ElasticsearchCommitter;

    fn create_writer(&self) -> Result<Self::Writer> {
        let buffer = Arc::new(Mutex::new(Buffer {
            sink: self.clone(),
            request: BulkRequest::default(),
            body: vec![],
            acknowledged: 0,
            timer_error: None,
        }));
        let interval = self.config.bulk_flush_interval_ms;
        let timer = if interval == 0 {
            None
        } else {
            // The writer contract is synchronous. Empty input must not delay
            // an interval flush, and checkpoints must wait for in-flight I/O.
            let shared = buffer.clone();
            let (tx, rx) = mpsc::channel();
            let handle = thread::Builder::new()
                .name("es-flush".into())
                .spawn(move || {
                    let interval = Duration::from_millis(interval);
                    while let Err(mpsc::RecvTimeoutError::Timeout) = rx.recv_timeout(interval) {
                        let mut buffer = shared.lock().unwrap();
                        if buffer.timer_error.is_none() {
                            buffer.timer_error = buffer.drain().err();
                        }
                    }
                })?;
            Some((tx, handle))
        };
        Ok(ElasticsearchSinkWriter {
            buffer,
            timer,
            closed: false,
        })
    }

    fn create_committer(&self) -> Result<Option<Self::Committer>> {
        Ok(Some(ElasticsearchCommitter {
            index: self.config.index.clone(),
        }))
    }
}

impl ElasticsearchSinkWriter {
    fn buffer(&self) -> Result<MutexGuard<'_, Buffer>> {
        if self.closed {
            return Err(invalid("Elasticsearch writer closed"));
        }
        let mut buffer = self.buffer.lock().unwrap();
        if let Some(error) = buffer.timer_error.take() {
            return Err(error);
        }
        Ok(buffer)
    }

    fn stop_timer(&mut self) {
        if let Some((tx, handle)) = self.timer.take() {
            drop(tx);
            let _ = handle.join();
        }
    }
}

impl Drop for ElasticsearchSinkWriter {
    fn drop(&mut self) {
        self.stop_timer();
    }
}

impl SinkWriter<BulkAction> for ElasticsearchSinkWriter {
    type Committable = ElasticsearchCommittable;

    fn write(&mut self, action: &BulkAction, _: Option<i64>) -> Result<()> {
        self.buffer()?.push(action)
    }

    fn flush(&mut self, end_of_input: bool) -> Result<()> {
        let mut buffer = self.buffer()?;
        if end_of_input || buffer.sink.config.flush_on_checkpoint {
            buffer.drain()?;
        }
        Ok(())
    }

    fn prepare_commit(&mut self) -> Result<Vec<Self::Committable>> {
        let mut buffer = self.buffer()?;
        if buffer.sink.config.flush_on_checkpoint {
            buffer.drain()?;
        }
        if buffer.acknowledged == 0 {
            return Ok(vec![]);
        }
        Ok(vec![ElasticsearchCommittable {
            index: buffer.sink.config.index.clone(),
            actions: std::mem::take(&mut buffer.acknowledged),
        }])
    }

    fn close(&mut self) -> Result<()> {
        if !self.closed {
            self.stop_timer();
            self.flush(true)?;
            self.closed = true;
        }
        Ok(())
    }
}

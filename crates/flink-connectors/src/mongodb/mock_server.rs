//! Tokio TCP loopback MongoDB mock server using BSON OP_MSG frames.
//!
//! Runs on a dedicated background runtime thread so synchronous `SourceReader`
//! and `SinkWriter` calls can block safely against `mongodb://127.0.0.1:<port>`.

use super::wire::{decode_header, encode_op_msg, HEADER_BYTES};
use super::{
    bson, serialization, MongoFindRequest, MongoPartitionStrategy, MongoStore, MongoWriteOperation,
};
use rh_common_error::Result;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

/// Injectable faults on [`MongoMockServer`] for testing retry/backoff and partial failures.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MongoFault {
    #[default]
    None,
    /// Fail the first `n` write/transaction commands with transient `PrimarySteppedDown` (code 189).
    TransientWriteUnavailable(usize),
    /// Drop the first `n` prepare replies after the server has staged the writes.
    LostPrepareReply(usize),
    /// Apply `op_index` items of an ordered `bulkWrite`, then fail item `op_index` transiently `times` times.
    PartialBulkTransient { op_index: usize, times: usize },
    /// Fail the first `n` `find` / `getMore` commands with transient `NetworkTimeout` (code 89).
    TransientReadTimeout(usize),
}

/// Recorded `OP_MSG` command received by [`MongoMockServer`].
#[derive(Clone, Debug)]
pub struct MongoRecordedCommand {
    pub name: String,
    pub database: String,
    pub body: Value,
}

/// Real Tokio TCP loopback server listening at `mongodb://127.0.0.1:<ephemeral_port>`.
pub struct MongoMockServer {
    pub uri: String,
    pub store: MongoStore,
    state: Arc<Mutex<ServerState>>,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

struct ServerState {
    store: MongoStore,
    fault: MongoFault,
    expected_auth: Option<(String, String)>,
    write_calls: usize,
    read_calls: usize,
    prepared_batches: HashMap<String, u64>,
    commands: Vec<MongoRecordedCommand>,
}

impl Drop for MongoMockServer {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            let result = task.join();
            if !thread::panicking() {
                result.unwrap();
            }
        }
    }
}

impl MongoMockServer {
    pub fn start(fault: MongoFault) -> Result<Self> {
        Self::start_with_store(MongoStore::new(), fault)
    }

    pub fn start_with_store(store: MongoStore, fault: MongoFault) -> Result<Self> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        // Entering the runtime also works when the caller is already in Tokio.
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let listener = {
            let _guard = rt.enter();
            TcpListener::from_std(listener)?
        };
        let uri = format!("mongodb://{}/?flinkMock=true", listener.local_addr()?);
        let (stop, mut shutdown) = oneshot::channel();
        let state = Arc::new(Mutex::new(ServerState {
            store: store.clone(),
            fault,
            expected_auth: None,
            write_calls: 0,
            read_calls: 0,
            prepared_batches: HashMap::new(),
            commands: Vec::new(),
        }));
        let shared = state.clone();
        let task = thread::Builder::new()
            .name("mongo-mock-srv".into())
            .spawn(move || {
                rt.block_on(async move {
                    loop {
                        tokio::select! {
                            _ = &mut shutdown => break,
                            accepted = listener.accept() => {
                                let Ok((stream, _)) = accepted else {
                                    break;
                                };
                                let conn_state = shared.clone();
                                tokio::spawn(async move {
                                    let _ = serve_connection(stream, conn_state).await;
                                });
                            }
                        }
                    }
                })
            })?;
        Ok(Self {
            uri,
            store,
            state,
            stop: Some(stop),
            task: Some(task),
        })
    }

    /// Connect using only standard commands, without the fixture's mixed
    /// batch, partition planning, authentication or transaction extensions.
    pub fn standard_uri(&self) -> &str {
        self.uri.split('?').next().unwrap()
    }

    pub fn require_auth(&self, username: impl Into<String>, password: impl Into<String>) {
        self.state.lock().unwrap().expected_auth = Some((username.into(), password.into()));
    }

    pub fn set_fault(&self, fault: MongoFault) {
        let mut state = self.state.lock().unwrap();
        state.fault = fault;
        state.write_calls = 0;
        state.read_calls = 0;
    }

    pub fn commands(&self) -> Vec<MongoRecordedCommand> {
        self.state.lock().unwrap().commands.clone()
    }
}

async fn serve_connection(mut stream: TcpStream, state: Arc<Mutex<ServerState>>) -> Result<()> {
    let mut srv_id: u32 = 1;
    loop {
        let mut header = [0u8; HEADER_BYTES];
        match stream.read_exact(&mut header).await {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(e) => return Err(e.into()),
        }
        let (request_id, response_to, size) = decode_header(&header)?;
        if response_to != 0 {
            return Err(serialization("unexpected OP_MSG response on server"));
        }
        let mut payload = vec![0u8; size];
        stream.read_exact(&mut payload).await?;
        let (name, cmd) = bson::decode_command(&payload)?;

        let reply = {
            let mut guard = state.lock().unwrap();
            let reply = guard.handle_command(name, cmd);
            if reply.get("txnNumber").is_some()
                && matches!(guard.fault, MongoFault::LostPrepareReply(n) if guard.write_calls <= n)
            {
                return Ok(());
            }
            reply
        };
        let frame = encode_op_msg(srv_id, request_id, &reply)?;
        srv_id = srv_id.wrapping_add(1);
        stream.write_all(&frame).await?;
    }
}

impl ServerState {
    fn write_command(&mut self, db: &str, kind: &str, cmd: &Value) -> Value {
        self.write_calls += 1;
        if matches!(self.fault, MongoFault::TransientWriteUnavailable(n) if self.write_calls <= n) {
            return error_reply(189, "PrimarySteppedDown", "primary stepped down", true);
        }
        let collection = cmd[kind].as_str().unwrap_or_default();
        let field = match kind {
            "insert" => "documents",
            "update" => "updates",
            "delete" => "deletes",
            _ => unreachable!(),
        };
        let Some(items) = cmd[field].as_array().filter(|items| !items.is_empty()) else {
            return error_reply(2, "BadValue", "expected non-empty write batch", false);
        };
        let mut n = 0;
        let mut modified = 0;
        let mut upserted = Vec::new();
        let mut reply = json!({"ok": 1});
        for (index, item) in items.iter().enumerate() {
            if matches!(self.fault, MongoFault::PartialBulkTransient {op_index, times}
                if index == op_index && self.write_calls <= times)
            {
                reply["writeErrors"] =
                    json!([{"index":index,"code":91,"errmsg":"ShutdownInProgress"}]);
                break;
            }
            let op = match kind {
                "insert" => MongoWriteOperation::insert_one(item.clone()),
                "delete" if item["limit"] == 1 => {
                    MongoWriteOperation::delete_one(item["q"].clone())
                }
                "update" if item["multi"] != true => {
                    let filter = item["q"].clone();
                    let update = item["u"].clone();
                    let upsert = item["upsert"].as_bool().unwrap_or(false);
                    if update
                        .as_object()
                        .is_some_and(|m| m.keys().any(|k| k.starts_with('$')))
                    {
                        MongoWriteOperation::update_one(filter, update, upsert)
                    } else {
                        MongoWriteOperation::replace_one(filter, update, upsert)
                    }
                }
                _ => return error_reply(2, "BadValue", "unsupported write operation", false),
            };
            match self.store.bulk_write(db, collection, &[op]) {
                Ok(res) => {
                    n += res.inserted_count
                        + res.deleted_count
                        + res.matched_count
                        + res.upserted_count;
                    modified += res.modified_count;
                    if res.upserted_count != 0 {
                        let id = item["q"].get("_id").unwrap_or(&item["u"]["_id"]);
                        upserted.push(json!({"index": index, "_id": id}));
                    }
                }
                Err(e) => {
                    let code = if e.message.contains("E11000") {
                        11000
                    } else {
                        2
                    };
                    reply["writeErrors"] =
                        json!([{"index":index, "code":code, "errmsg":e.message}]);
                    break;
                }
            }
        }
        // Exercise numeric reply variants independently of the server's
        // usual Int32 counts and Double ok field.
        reply["n"] = bson::int64(n as i64);
        if kind == "update" {
            reply["nModified"] = json!(modified as f64);
            if !upserted.is_empty() {
                reply["upserted"] = Value::Array(upserted);
            }
        }
        reply
    }

    fn handle_command(&mut self, command_name: &str, mut cmd: Value) -> Value {
        let Some(db) = cmd["$db"]
            .as_str()
            .filter(|db| !db.is_empty())
            .map(str::to_owned)
        else {
            return error_reply(2, "BadValue", "missing $db", false);
        };
        // Preserve the connector-level projection in the recorded command.
        if let Some(fields) = cmd["projection"].as_object() {
            let names: Vec<_> = fields
                .iter()
                .filter(|(_, v)| **v == 1)
                .map(|(k, _)| k)
                .collect();
            cmd["projection"] = json!(names);
        }
        let auth = cmd.as_object_mut().and_then(|obj| obj.remove("$auth"));

        self.commands.push(MongoRecordedCommand {
            name: command_name.into(),
            database: db.clone(),
            body: cmd.clone(),
        });

        if let Some((exp_user, exp_pass)) = &self.expected_auth {
            let authed = auth.as_ref().and_then(Value::as_object).is_some_and(|a| {
                a.get("user").and_then(Value::as_str) == Some(exp_user.as_str())
                    && a.get("password").and_then(Value::as_str) == Some(exp_pass.as_str())
            });
            if !authed {
                return json!({
                    "ok": 0.0,
                    "code": 13,
                    "codeName": "Unauthorized",
                    "errmsg": "authentication failed",
                });
            }
        }

        match command_name {
            "ping" => json!({"ok": 1.0}),
            "buildInfo" => json!({"ok": 1, "version": "8.0.0-mock", "versionArray":[8,0,0,0]}),
            "drop" => {
                let collection = cmd["drop"].as_str().unwrap_or_default();
                self.store.drop_collection(&db, collection);
                json!({"ok": 1.0, "ns":format!("{db}.{collection}")})
            }
            "insert" | "update" | "delete" => self.write_command(&db, command_name, &cmd),
            "planSplits" => {
                let collection = cmd["planSplits"].as_str().unwrap_or_default();
                let Ok(strategy) =
                    MongoPartitionStrategy::parse(cmd["strategy"].as_str().unwrap_or("single"))
                else {
                    return error_reply(2, "BadValue", "invalid partition strategy", false);
                };
                let record_size = cmd["recordSize"].as_u64().unwrap_or(64) as usize;
                let samples = cmd["samples"].as_u64().unwrap_or(10) as usize;
                let filter = cmd.get("filter").cloned().unwrap_or_else(|| json!({}));
                match self.store.plan_splits(
                    &db,
                    collection,
                    strategy,
                    record_size,
                    samples,
                    &filter,
                ) {
                    Ok(splits) => json!({"ok": 1.0, "splits": splits}),
                    Err(e) => error_reply(2, "BadValue", &e.message, false),
                }
            }
            "find" => {
                self.read_calls += 1;
                if matches!(self.fault, MongoFault::TransientReadTimeout(n) if self.read_calls <= n)
                {
                    return error_reply(89, "NetworkTimeout", "simulated read timeout", true);
                }
                let collection = cmd["find"].as_str().unwrap_or_default().to_owned();
                let projection = cmd["projection"].as_array().map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect()
                });
                let req = MongoFindRequest {
                    database: db.clone(),
                    collection: collection.clone(),
                    filter: cmd.get("filter").cloned().unwrap_or_else(|| json!({})),
                    projection,
                    min_key: cmd.pointer("/min/_id").cloned(),
                    max_key: cmd.pointer("/max/_id").cloned(),
                    skip: cmd["skip"].as_u64().unwrap_or(0) as usize,
                    limit: cmd["limit"].as_u64().map(|n| n as usize),
                    batch_size: cmd["batchSize"].as_u64().unwrap_or(1000) as usize,
                };
                match self.store.find(&req) {
                    Ok(batch) => json!({
                        "ok": 1.0,
                        "cursor": {
                            "id": bson::int64(batch.cursor_id.unwrap_or(0) as i64),
                            "ns": format!("{db}.{collection}"),
                            "firstBatch": batch.documents,
                        }
                    }),
                    Err(e) => error_reply(2, "BadValue", &e.message, false),
                }
            }
            "getMore" => {
                self.read_calls += 1;
                if matches!(self.fault, MongoFault::TransientReadTimeout(n) if self.read_calls <= n)
                {
                    return error_reply(89, "NetworkTimeout", "simulated getMore timeout", true);
                }
                let cursor_id = cmd["getMore"].as_u64().unwrap_or(0);
                let collection = cmd["collection"].as_str().unwrap_or_default();
                let batch_size = cmd["batchSize"].as_u64().unwrap_or(1000) as usize;
                match self.store.get_more(&db, collection, cursor_id, batch_size) {
                    Ok(batch) => json!({
                        "ok": 1.0,
                        "cursor": {
                            "id": bson::int64(batch.cursor_id.unwrap_or(0) as i64),
                            "ns": format!("{db}.{collection}"),
                            "nextBatch": batch.documents,
                        }
                    }),
                    Err(e) => {
                        let code = if e.message.contains("CursorNotFound") {
                            43
                        } else {
                            2
                        };
                        error_reply(code, "CursorNotFound", &e.message, false)
                    }
                }
            }
            "killCursors" => {
                let mut killed = Vec::new();
                let mut missing = Vec::new();
                if let Some(ids) = cmd["cursors"].as_array() {
                    for id in ids.iter().filter_map(Value::as_u64) {
                        if self.store.kill_cursor(id) {
                            killed.push(bson::int64(id as i64));
                        } else {
                            missing.push(bson::int64(id as i64));
                        }
                    }
                }
                json!({"ok": 1.0, "cursorsKilled": killed, "cursorsNotFound": missing, "cursorsAlive":[], "cursorsUnknown":[]})
            }
            "bulkWrite" => {
                self.write_calls += 1;
                if matches!(self.fault, MongoFault::TransientWriteUnavailable(n) if self.write_calls <= n)
                {
                    return error_reply(
                        189,
                        "PrimarySteppedDown",
                        "primary stepped down during bulkWrite",
                        true,
                    );
                }
                let collection = cmd["bulkWrite"].as_str().unwrap_or_default();
                let ops: Vec<MongoWriteOperation> =
                    match serde_json::from_value(cmd["operations"].clone()) {
                        Ok(ops) => ops,
                        Err(e) => return error_reply(2, "BadValue", &e.to_string(), false),
                    };

                if let MongoFault::PartialBulkTransient { op_index, times } = self.fault {
                    if self.write_calls <= times && op_index < ops.len() {
                        let prefix = &ops[..op_index];
                        if let Err(e) = self.store.bulk_write(&db, collection, prefix) {
                            return error_reply(11000, "WriteError", &e.message, false);
                        }
                        return json!({
                            "ok": 1.0,
                            "appliedCount": op_index,
                            "writeError": {
                                "index": op_index,
                                "code": 91,
                                "errmsg": "ShutdownInProgress during ordered bulkWrite",
                            }
                        });
                    }
                }

                match self.store.bulk_write(&db, collection, &ops) {
                    Ok(res) => json!({
                        "ok": 1.0,
                        "insertedCount": res.inserted_count,
                        "matchedCount": res.matched_count,
                        "modifiedCount": res.modified_count,
                        "deletedCount": res.deleted_count,
                        "upsertedCount": res.upserted_count,
                    }),
                    Err(e) => {
                        let code = if e.message.contains("E11000") {
                            11000
                        } else {
                            2
                        };
                        error_reply(code, "WriteError", &e.message, false)
                    }
                }
            }
            "prepareTransaction" => {
                self.write_calls += 1;
                if matches!(self.fault, MongoFault::TransientWriteUnavailable(n) if self.write_calls <= n)
                {
                    return error_reply(
                        189,
                        "PrimarySteppedDown",
                        "primary stepped down during prepareTransaction",
                        true,
                    );
                }
                let collection = cmd["prepareTransaction"].as_str().unwrap_or_default();
                let txn_id = cmd["txnNumber"].as_u64();
                let batch_id = cmd["batchId"].as_str();
                if let Some(id) = batch_id.and_then(|key| self.prepared_batches.get(key)) {
                    return json!({"ok": 1.0, "txnNumber": id});
                }
                let ops: Vec<MongoWriteOperation> =
                    match serde_json::from_value(cmd["operations"].clone()) {
                        Ok(ops) => ops,
                        Err(e) => return error_reply(2, "BadValue", &e.to_string(), false),
                    };
                match self
                    .store
                    .prepare_transaction(txn_id, &db, collection, &ops)
                {
                    Ok(id) => {
                        if let Some(key) = batch_id {
                            self.prepared_batches.insert(key.into(), id);
                        }
                        json!({"ok": 1.0, "txnNumber": id})
                    }
                    Err(e) => error_reply(2, "BadValue", &e.message, false),
                }
            }
            "commitTransaction" => {
                self.write_calls += 1;
                if matches!(self.fault, MongoFault::TransientWriteUnavailable(n) if self.write_calls <= n)
                {
                    return error_reply(
                        189,
                        "PrimarySteppedDown",
                        "primary stepped down during commitTransaction",
                        true,
                    );
                }
                let txn_id = cmd["txnNumber"].as_u64().unwrap_or(0);
                match self.store.commit_transaction(txn_id) {
                    Ok(already) => {
                        self.prepared_batches.retain(|_, id| *id != txn_id);
                        json!({"ok": 1.0, "alreadyCommitted": already})
                    }
                    Err(e) => error_reply(251, "NoSuchTransaction", &e.message, false),
                }
            }
            "abortTransaction" => {
                let txn_id = cmd["txnNumber"].as_u64().unwrap_or(0);
                match self.store.abort_transaction(txn_id) {
                    Ok(()) => {
                        self.prepared_batches.retain(|_, id| *id != txn_id);
                        json!({"ok": 1.0})
                    }
                    Err(e) => error_reply(251, "NoSuchTransaction", &e.message, false),
                }
            }
            other => error_reply(
                59,
                "CommandNotFound",
                &format!("no such command: {other}"),
                false,
            ),
        }
    }
}

fn error_reply(code: i64, code_name: &str, errmsg: &str, transient: bool) -> Value {
    let mut reply = json!({
        "ok": 0.0,
        "code": code,
        "codeName": code_name,
        "errmsg": errmsg,
    });
    if transient {
        reply["errorLabels"] = json!(["RetryableWriteError", "TransientTransactionError"]);
    }
    reply
}

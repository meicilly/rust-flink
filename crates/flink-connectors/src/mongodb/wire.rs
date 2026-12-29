//! Synchronous MongoDB OP_MSG transport with one kind-0 BSON body per frame.

use super::{
    bson, serialization, MongoBulkWriteResult, MongoConfig, MongoCursorBatch, MongoFindRequest,
    MongoPartitionSplit, MongoPartitionStrategy, MongoWriteOperation,
};
use crate::common::invalid;
use rh_common_error::{ErrorCode, Result, RhError};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{Ipv6Addr, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

pub(crate) const OP_MSG: u32 = 2013;
pub(crate) const HEADER_BYTES: usize = 21; // 16-byte MsgHeader + 4-byte flagBits + 1-byte sectionKind
pub(crate) const MAX_MESSAGE_BYTES: usize = 48_000_000;
const MAX_WRITE_BATCH_SIZE: usize = 100_000;
const TIMEOUT: Duration = Duration::from_secs(10);

static NEXT_REQUEST_ID: AtomicU32 = AtomicU32::new(1);

#[derive(Clone, Debug)]
pub(crate) struct ParsedMongoUri {
    pub hosts: Vec<String>,
    pub credentials: Option<(String, String)>,
    pub mock_extensions: bool,
}

pub(crate) fn parse_mongo_uri(uri: &str) -> Result<ParsedMongoUri> {
    let bad = || invalid("expected a MongoDB URI of the form mongodb://[user:pass@]host[:port]");
    if uri
        .bytes()
        .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
    {
        return Err(bad());
    }
    let rest = uri.strip_prefix("mongodb://").ok_or_else(bad)?;
    let (authority_and_hosts, _tail) = rest.split_once(['/', '?']).unwrap_or((rest, ""));
    if authority_and_hosts.is_empty() {
        return Err(bad());
    }
    let (credentials, hosts_part) = match authority_and_hosts.rsplit_once('@') {
        Some((userinfo, hosts)) => {
            let (user, pass) = userinfo.split_once(':').ok_or_else(bad)?;
            if user.is_empty() || pass.is_empty() || user.contains('@') {
                return Err(bad());
            }
            (Some((user.to_owned(), pass.to_owned())), hosts)
        }
        None => (None, authority_and_hosts),
    };
    if hosts_part.is_empty() {
        return Err(bad());
    }
    let mut hosts = Vec::new();
    for raw_host in hosts_part.split(',') {
        if raw_host.is_empty() {
            return Err(bad());
        }
        let normalized = normalize_host_port(raw_host, bad)?;
        hosts.push(normalized);
    }
    // Only the loopback fixture opts into the connector-specific planning,
    // fault injection and transaction commands.
    let mock_extensions = uri
        .split_once('?')
        .is_some_and(|(_, query)| query.split('&').any(|part| part == "flinkMock=true"));
    Ok(ParsedMongoUri {
        hosts,
        credentials,
        mock_extensions,
    })
}

fn normalize_host_port(raw: &str, bad: impl Fn() -> RhError + Copy) -> Result<String> {
    if let Some(ipv6) = raw.strip_prefix('[') {
        let (ip, suffix) = ipv6.split_once(']').ok_or_else(bad)?;
        ip.parse::<Ipv6Addr>().map_err(|_| bad())?;
        let port = if suffix.is_empty() {
            27017
        } else {
            parse_port(suffix.strip_prefix(':').ok_or_else(bad)?, bad)?
        };
        Ok(format!("[{ip}]:{port}"))
    } else {
        let (host, port_str) = raw
            .split_once(':')
            .map_or((raw, None), |(h, p)| (h, Some(p)));
        if host.is_empty()
            || host.split('.').any(|seg| {
                seg.is_empty()
                    || seg.starts_with('-')
                    || seg.ends_with('-')
                    || !seg.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
        {
            return Err(bad());
        }
        let port = match port_str {
            Some(p) => parse_port(p, bad)?,
            None => 27017,
        };
        Ok(format!("{host}:{port}"))
    }
}

fn parse_port(port: &str, bad: impl Fn() -> RhError) -> Result<u16> {
    if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
        return Err(bad());
    }
    match port.parse::<u16>() {
        Ok(p) if p > 0 => Ok(p),
        _ => Err(bad()),
    }
}

pub(crate) fn encode_op_msg(request_id: u32, response_to: u32, doc: &Value) -> Result<Vec<u8>> {
    // serde_json sorts keys, but MongoDB dispatches on the first BSON field.
    let first = if response_to == 0 {
        if doc["$db"].as_str().is_none_or(str::is_empty) {
            return Err(serialization("missing MongoDB $db"));
        }
        let name = [
            "ping",
            "buildInfo",
            "drop",
            "insert",
            "update",
            "delete",
            "find",
            "getMore",
            "killCursors",
            "planSplits",
            "bulkWrite",
            "prepareTransaction",
            "commitTransaction",
            "abortTransaction",
        ]
        .into_iter()
        .find(|name| doc.get(*name).is_some())
        .ok_or_else(|| serialization("missing MongoDB command name"))?;
        Some(name)
    } else {
        None
    };
    // Even small cursor ids must be BSON Int64. Keep this conversion at the
    // command boundary so a user's "cursors" or "getMore" field is unaffected.
    let mut typed;
    let doc = if matches!(first, Some("getMore" | "killCursors")) {
        typed = doc.clone();
        let long = |value: &Value| {
            value
                .as_i64()
                .map(bson::int64)
                .ok_or_else(|| serialization("invalid MongoDB cursor id"))
        };
        if first == Some("getMore") {
            typed["getMore"] = long(&doc["getMore"])?;
        } else {
            let ids = typed["cursors"]
                .as_array_mut()
                .ok_or_else(|| serialization("missing MongoDB cursors array"))?;
            for id in ids {
                *id = long(id)?;
            }
        }
        &typed
    } else {
        doc
    };
    // Encode directly into the frame so even a large batch needs only one
    // byte buffer. Both the message and document lengths include themselves.
    let mut frame = vec![0; HEADER_BYTES]; // zero flagBits and kind-0 section
    frame[4..8].copy_from_slice(&request_id.to_le_bytes());
    frame[8..12].copy_from_slice(&response_to.to_le_bytes());
    frame[12..16].copy_from_slice(&OP_MSG.to_le_bytes());
    bson::encode_document(&mut frame, doc, first)?;
    let total_len = frame.len();
    if total_len > MAX_MESSAGE_BYTES {
        return Err(serialization("MongoDB OP_MSG exceeds message size limit"));
    }
    frame[..4].copy_from_slice(&(total_len as u32).to_le_bytes());
    Ok(frame)
}

pub(super) fn decode_header(header: &[u8; HEADER_BYTES]) -> Result<(u32, u32, usize)> {
    let total_len = u32::from_le_bytes(header[0..4].try_into().unwrap()) as usize;
    let request_id = u32::from_le_bytes(header[4..8].try_into().unwrap());
    let response_to = u32::from_le_bytes(header[8..12].try_into().unwrap());
    let op_code = u32::from_le_bytes(header[12..16].try_into().unwrap());
    let section_kind = header[20];
    if op_code != OP_MSG || header[16..20] != [0; 4] || section_kind != 0 {
        return Err(serialization(
            "invalid MongoDB OP_MSG header or section kind",
        ));
    }
    if !(HEADER_BYTES + 5..=MAX_MESSAGE_BYTES).contains(&total_len) {
        return Err(serialization("invalid MongoDB OP_MSG frame length"));
    }
    Ok((request_id, response_to, total_len - HEADER_BYTES))
}

pub(crate) fn decode_op_msg(mut reader: impl Read) -> Result<(u32, u32, Value)> {
    let mut header = [0u8; HEADER_BYTES];
    reader.read_exact(&mut header)?;
    let (request_id, response_to, size) = decode_header(&header)?;
    let mut payload = vec![0u8; size];
    reader.read_exact(&mut payload)?;
    Ok((request_id, response_to, bson::decode_document(&payload)?))
}

pub(crate) fn is_transient_mongo_code(code: i64) -> bool {
    matches!(
        code,
        6 | 7 | 89 | 91 | 189 | 262 | 9001 | 10107 | 11600 | 11602 | 13435 | 13436
    )
}

pub(crate) fn command(config: &MongoConfig, attempt: usize, mut cmd: Value) -> Result<Value> {
    let parsed = parse_mongo_uri(&config.uri)?;
    let obj = cmd
        .as_object_mut()
        .ok_or_else(|| serialization("expected a MongoDB command"))?;
    obj.entry("$db").or_insert_with(|| json!(config.database));
    if let Some((user, password)) = &parsed.credentials {
        if !parsed.mock_extensions {
            return Err(invalid(
                "MongoDB authentication is only supported by the mock server",
            ));
        }
        obj.insert("$auth".into(), json!({"user": user, "password": password}));
    }
    let target = &parsed.hosts[attempt % parsed.hosts.len()];
    let req_id = NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed).max(1);
    let frame = encode_op_msg(req_id, 0, &cmd)?;

    let mut last_err = None;
    for addr in target.to_socket_addrs()? {
        match TcpStream::connect_timeout(&addr, TIMEOUT) {
            Ok(mut stream) => {
                stream.set_read_timeout(Some(TIMEOUT))?;
                stream.set_write_timeout(Some(TIMEOUT))?;
                stream.write_all(&frame)?;
                let (_srv_id, response_to, reply) = decode_op_msg(&mut stream)?;
                if response_to != req_id {
                    return Err(serialization(
                        "MongoDB OP_MSG responseTo did not match requestID",
                    ));
                }
                if reply["ok"].as_f64() != Some(1.0) {
                    return Err(command_error(&reply));
                }
                return Ok(reply);
            }
            Err(err) => last_err = Some(err),
        }
    }
    Err(last_err.map_or_else(
        || RhError::new(ErrorCode::Network, "no resolved MongoDB socket address"),
        RhError::from,
    ))
}

// Never convert Int64 identifiers through f64. Accept integral doubles only
// in the range where consecutive integers are exactly representable.
fn integer(value: &Value) -> Option<i64> {
    value.as_i64().or_else(|| {
        let n = value.as_f64()?;
        (n.fract() == 0.0 && n.abs() < (1u64 << 53) as f64).then_some(n as i64)
    })
}

fn command_error(reply: &Value) -> RhError {
    let code = integer(&reply["code"]).unwrap_or(0);
    let transient = reply["errorLabels"].as_array().is_some_and(|labels| {
        labels.iter().any(|l| {
            matches!(
                l.as_str(),
                Some("RetryableWriteError" | "TransientTransactionError")
            )
        })
    });
    let category = if is_transient_mongo_code(code) || transient {
        ErrorCode::Network
    } else {
        ErrorCode::State
    };
    let name = if code == 43 {
        "CursorNotFound"
    } else {
        reply["codeName"].as_str().unwrap_or("error")
    };
    let msg = reply["errmsg"].as_str().unwrap_or("MongoDB command failed");
    RhError::new(category, format!("MongoDB {name} (code {code}): {msg}"))
}

pub(crate) fn ping(config: &MongoConfig) -> Result<()> {
    command(config, 0, json!({"ping": 1, "$db": config.database}))?;
    Ok(())
}

pub(crate) fn plan_splits(config: &MongoConfig) -> Result<Vec<MongoPartitionSplit>> {
    if !parse_mongo_uri(&config.uri)?.mock_extensions {
        return plan_scan(config);
    }
    let reply = command(
        config,
        0,
        json!({
            "planSplits": config.collection,
            "$db": config.database,
            "strategy": config.partition_strategy.as_str(),
            "recordSize": config.partition_record_size,
            "samples": config.partition_samples,
            "filter": config.filter,
        }),
    )?;
    serde_json::from_value(reply["splits"].clone()).map_err(serialization)
}

// Standalone mongod has no planSplits command or shard metadata. The default
// scan needs no planning round trip. Other strategies can use the _id index.
fn plan_scan(config: &MongoConfig) -> Result<Vec<MongoPartitionSplit>> {
    let db = &config.database;
    let coll = &config.collection;
    let strategy = config.partition_strategy;
    let partition = |idx| format!("{db}.{coll}-{}-{idx}", strategy.as_str());
    if strategy == MongoPartitionStrategy::Single {
        return Ok(vec![MongoPartitionSplit::key_range(
            partition(0),
            db,
            coll,
            None,
            None,
        )]);
    }

    let pages = strategy == MongoPartitionStrategy::Pagination;
    let req = MongoFindRequest {
        database: db.clone(),
        collection: coll.clone(),
        filter: if pages {
            config.filter.clone()
        } else {
            json!({})
        },
        projection: Some(vec!["_id".into()]),
        min_key: None,
        max_key: None,
        skip: 0,
        limit: None,
        batch_size: config.fetch_size,
    };
    let mut batch = find(config, 0, &req)?;
    let mut splits = Vec::new();
    let mut lower = None;
    let mut seen = 0;
    let size = config.partition_record_size;
    loop {
        for mut doc in batch.documents {
            if seen > 0 && seen % size == 0 {
                let id = partition(splits.len());
                if pages {
                    splits.push(MongoPartitionSplit::paginated(
                        id,
                        db,
                        coll,
                        seen - size,
                        Some(size),
                    ));
                } else {
                    let upper = doc["_id"].take();
                    splits.push(MongoPartitionSplit::key_range(
                        id,
                        db,
                        coll,
                        lower,
                        Some(upper.clone()),
                    ));
                    lower = Some(upper);
                }
            }
            seen += 1;
        }
        let Some(cursor) = batch.cursor_id else { break };
        batch = get_more(config, 0, cursor, config.fetch_size).inspect_err(|_| {
            let _ = kill_cursors(config, cursor);
        })?;
    }
    let id = partition(splits.len());
    splits.push(if pages {
        MongoPartitionSplit::paginated(id, db, coll, splits.len() * size, None)
    } else {
        MongoPartitionSplit::key_range(id, db, coll, lower, None)
    });
    Ok(splits)
}

pub(crate) fn find(
    config: &MongoConfig,
    attempt: usize,
    req: &MongoFindRequest,
) -> Result<MongoCursorBatch> {
    // A fully consumed paginated split may be restored before its cursor
    // has been exhausted. On mongod, sending limit: 0 would remove the limit.
    if req.limit == Some(0) {
        return Ok(MongoCursorBatch {
            cursor_id: None,
            documents: Vec::new(),
        });
    }
    let mut cmd = json!({
        "find": req.collection,
        "$db": req.database,
        "filter": req.filter,
        "batchSize": req.batch_size,
        "skip": req.skip,
        "sort": {"_id": 1},
    });
    let obj = cmd.as_object_mut().unwrap();
    if let Some(proj) = &req.projection {
        // The connector projects only the requested fields. MongoDB includes
        // _id implicitly unless it is explicitly excluded.
        let mut projection = json!({"_id": 0});
        for name in proj {
            projection[name] = json!(1);
        }
        obj.insert("projection".into(), projection);
    }
    if req.min_key.is_some() || req.max_key.is_some() {
        obj.insert("hint".into(), json!({"_id": 1}));
    }
    if let Some(min_k) = &req.min_key {
        obj.insert("min".into(), json!({"_id": min_k}));
    }
    if let Some(max_k) = &req.max_key {
        obj.insert("max".into(), json!({"_id": max_k}));
    }
    if let Some(lim) = req.limit {
        obj.insert("limit".into(), json!(lim));
    }
    cursor_batch(config, command(config, attempt, cmd)?, "firstBatch")
}

pub(crate) fn get_more(
    config: &MongoConfig,
    attempt: usize,
    cursor_id: u64,
    batch_size: usize,
) -> Result<MongoCursorBatch> {
    let reply = command(
        config,
        attempt,
        json!({
            "getMore": cursor_id as i64,
            "collection": config.collection,
            "$db": config.database,
            "batchSize": batch_size,
        }),
    )?;
    cursor_batch(config, reply, "nextBatch")
}

fn cursor_batch(config: &MongoConfig, mut reply: Value, field: &str) -> Result<MongoCursorBatch> {
    let cursor = reply
        .get_mut("cursor")
        .and_then(Value::as_object_mut)
        .ok_or_else(|| serialization("missing MongoDB cursor"))?;
    let cid = cursor
        .get("id")
        .and_then(integer)
        .ok_or_else(|| serialization("missing MongoDB cursor.id"))? as u64;
    let ns = format!("{}.{}", config.database, config.collection);
    if cursor.get("ns").and_then(Value::as_str) != Some(&ns) {
        return Err(serialization("MongoDB cursor namespace mismatch"));
    }
    let documents = cursor
        .get_mut(field)
        .and_then(Value::as_array_mut)
        .filter(|docs| docs.len() <= config.fetch_size && docs.iter().all(Value::is_object))
        .ok_or_else(|| serialization(format!("invalid MongoDB cursor.{field}")))?;
    Ok(MongoCursorBatch {
        cursor_id: (cid != 0).then_some(cid),
        documents: std::mem::take(documents),
    })
}

pub(crate) fn kill_cursors(config: &MongoConfig, cursor_id: u64) -> Result<()> {
    let reply = command(
        config,
        0,
        json!({
            "killCursors": config.collection,
            "$db": config.database,
            "cursors": [cursor_id as i64],
        }),
    )?;
    if ["cursorsAlive", "cursorsUnknown"]
        .iter()
        .any(|field| reply[*field].as_array().is_some_and(|ids| !ids.is_empty()))
    {
        return Err(RhError::new(
            ErrorCode::State,
            "MongoDB cursor cleanup failed",
        ));
    }
    Ok(())
}

pub(crate) enum WireBulkOutcome {
    Complete(MongoBulkWriteResult),
    Partial {
        applied_count: usize,
        error: RhError,
    },
}

fn write_kind(op: &MongoWriteOperation) -> &'static str {
    match op {
        MongoWriteOperation::InsertOne { .. } => "insert",
        MongoWriteOperation::ReplaceOne { .. } | MongoWriteOperation::UpdateOne { .. } => "update",
        MongoWriteOperation::DeleteOne { .. } => "delete",
    }
}

fn write_item(op: &MongoWriteOperation) -> Value {
    match op {
        MongoWriteOperation::InsertOne { document } => document.clone(),
        MongoWriteOperation::ReplaceOne {
            filter,
            replacement,
            upsert,
        } => {
            json!({"q":filter, "u":replacement, "multi":false, "upsert":upsert})
        }
        MongoWriteOperation::UpdateOne {
            filter,
            update,
            upsert,
        } => {
            // A plain UpdateOne is a patch in MongoStore. A plain MongoDB
            // update document would instead replace the entire record.
            let patch = if update
                .as_object()
                .is_some_and(|m| m.keys().any(|k| k.starts_with('$')))
            {
                update.clone()
            } else {
                json!({"$set":update})
            };
            json!({"q":filter, "u":patch, "multi":false, "upsert":upsert})
        }
        MongoWriteOperation::DeleteOne { filter } => json!({"q":filter, "limit":1}),
    }
}

fn count(reply: &Value, field: &str) -> Result<u64> {
    integer(&reply[field])
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| serialization(format!("invalid MongoDB {field}")))
}

/// The ordered write error index counts successful operations. The n field
/// counts affected documents and may be smaller, e.g. for no-match deletes.
fn apply_write_reply(
    reply: &Value,
    kind: &str,
    batch_size: usize,
    result: &mut MongoBulkWriteResult,
    applied: &mut usize,
) -> Result<()> {
    if let Some(err) = reply.get("writeConcernError") {
        return Err(command_error(err));
    }
    if let Some(errors) = reply.get("writeErrors") {
        let errors = errors
            .as_array()
            .ok_or_else(|| serialization("invalid MongoDB writeErrors"))?;
        if let Some(err) = errors.first() {
            let index = count(err, "index")?;
            if index >= batch_size as u64 {
                return Err(serialization("invalid ordered write failure index"));
            }
            *applied += index as usize;
            return Err(command_error(err));
        }
    }
    let n = count(reply, "n")?;
    if n > batch_size as u64 || (kind == "insert" && n != batch_size as u64) {
        return Err(serialization("invalid MongoDB write count"));
    }
    match kind {
        "insert" => result.inserted_count += n,
        "delete" => result.deleted_count += n,
        "update" => {
            let upserted = match reply.get("upserted") {
                None => 0,
                Some(ids) => ids
                    .as_array()
                    .ok_or_else(|| serialization("invalid MongoDB upserted"))?
                    .len() as u64,
            };
            let modified = count(reply, "nModified")?;
            if upserted > n || modified > n - upserted {
                return Err(serialization("invalid MongoDB update count"));
            }
            result.matched_count += n - upserted;
            result.upserted_count += upserted;
            result.modified_count += modified;
        }
        _ => unreachable!(),
    }
    *applied += batch_size;
    Ok(())
}

pub(crate) fn bulk_write(
    config: &MongoConfig,
    attempt: usize,
    operations: &[MongoWriteOperation],
) -> Result<WireBulkOutcome> {
    if parse_mongo_uri(&config.uri)?.mock_extensions {
        // The fixture supports a single mixed batch for fault injection at
        // an arbitrary operation index, including across command boundaries.
        let reply = command(
            config,
            attempt,
            json!({
                "bulkWrite": config.collection, "ordered": true, "operations": operations,
            }),
        )?;
        if let Some(err) = reply.get("writeError") {
            let applied = count(&reply, "appliedCount")?;
            if applied >= operations.len() as u64 || count(err, "index")? != applied {
                return Err(serialization("invalid ordered bulkWrite failure index"));
            }
            return Ok(WireBulkOutcome::Partial {
                applied_count: applied as usize,
                error: command_error(err),
            });
        }
        return Ok(WireBulkOutcome::Complete(
            serde_json::from_value(reply).map_err(serialization)?,
        ));
    }

    // Combine adjacent operations of the same kind only. A later run may
    // depend on an earlier mutation to the same key.
    let mut result = MongoBulkWriteResult::default();
    let mut applied = 0;
    for run in operations.chunk_by(|a, b| write_kind(a) == write_kind(b)) {
        let kind = write_kind(&run[0]);
        let field = match kind {
            "insert" => "documents",
            "update" => "updates",
            "delete" => "deletes",
            _ => unreachable!(),
        };
        for batch in run.chunks(MAX_WRITE_BATCH_SIZE) {
            let mut cmd = json!({(kind): config.collection, "ordered": true});
            cmd[field] = Value::Array(batch.iter().map(write_item).collect());
            let sent = command(config, attempt, cmd).and_then(|reply| {
                apply_write_reply(&reply, kind, batch.len(), &mut result, &mut applied)
            });
            if let Err(error) = sent {
                return Ok(WireBulkOutcome::Partial {
                    applied_count: applied,
                    error,
                });
            }
        }
    }
    Ok(WireBulkOutcome::Complete(result))
}

pub(crate) fn prepare_transaction(
    config: &MongoConfig,
    attempt: usize,
    txn_id: Option<u64>,
    batch_id: &str,
    operations: &[MongoWriteOperation],
) -> Result<u64> {
    if !parse_mongo_uri(&config.uri)?.mock_extensions {
        return Err(invalid(
            "staged MongoDB transactions require the mock server or in-memory store",
        ));
    }
    let reply = command(
        config,
        attempt,
        json!({
            "prepareTransaction": config.collection,
            "$db": config.database,
            "txnNumber": txn_id,
            "batchId": batch_id,
            "operations": operations,
        }),
    )?;
    reply["txnNumber"]
        .as_u64()
        .filter(|&id| id != 0 && txn_id.is_none_or(|expected| expected == id))
        .ok_or_else(|| serialization("missing txnNumber in prepareTransaction reply"))
}

pub(crate) fn commit_transaction(
    config: &MongoConfig,
    attempt: usize,
    txn_id: u64,
) -> Result<bool> {
    let reply = command(
        config,
        attempt,
        json!({
            "commitTransaction": 1,
            "$db": config.database,
            "txnNumber": txn_id,
        }),
    )?;
    reply["alreadyCommitted"]
        .as_bool()
        .ok_or_else(|| serialization("missing commitTransaction acknowledgement"))
}

pub(crate) fn abort_transaction(config: &MongoConfig, attempt: usize, txn_id: u64) -> Result<()> {
    command(
        config,
        attempt,
        json!({
            "abortTransaction": 1,
            "$db": config.database,
            "txnNumber": txn_id,
        }),
    )?;
    Ok(())
}

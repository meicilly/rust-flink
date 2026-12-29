//! Synchronous PostgreSQL logical CDC over plain TCP (trust or cleartext auth).
//!
//! Create a slot, read its exported snapshot, then start replication for a
//! publication covering the same tables and columns. Each call to
//! [`RealPostgresCdcStream::next_transaction`] returns a complete commit.
//! Save the stream's commit-end offset with the downstream state before
//! acknowledging it. Individual row LSNs are not recovery points.

use super::{CdcRecord, CdcTableId, PostgresWalOffset};
use crate::{
    common::invalid,
    jdbc::pg_wire::{sql_literal, PgConfig, PgWireClient},
};
use flink_table_common::{FieldValue, RowData, RowKind};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::HashMap,
    io::{BufReader, ErrorKind, Read, Write},
    net::TcpStream,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const PG_EPOCH_MS: i64 = 946_684_800_000;

fn pg_time_us() -> i64 {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    elapsed.as_micros() as i64 - PG_EPOCH_MS * 1000
}

fn protocol(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Serialization, message)
}

pub fn parse_lsn(lsn: &str) -> Result<u64> {
    fn half(s: &str) -> Result<u64> {
        if s.len() > 8 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(invalid("invalid PostgreSQL LSN"));
        }
        u64::from_str_radix(s, 16).map_err(|_| invalid("invalid PostgreSQL LSN"))
    }
    let (high, low) = lsn
        .split_once('/')
        .ok_or_else(|| invalid("invalid PostgreSQL LSN"))?;
    Ok((half(high)? << 32) | half(low)?)
}

pub fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn as u32)
}

fn identifier(name: &str) -> Result<String> {
    if name.is_empty() || name.len() > 63 || name.contains('\0') {
        return Err(invalid("invalid PostgreSQL identifier"));
    }
    Ok(format!("\"{}\"", name.replace('"', "\"\"")))
}

fn slot_identifier(name: &str) -> Result<String> {
    if !name
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err(invalid("invalid PostgreSQL replication slot name"));
    }
    identifier(name)
}

fn query_row(client: &mut PgWireClient, sql: &str) -> Result<RowData> {
    let mut results = client.simple_query(sql)?;
    match results.as_mut_slice() {
        [result] if result.rows.len() == 1 => Ok(result.rows.pop().unwrap()),
        _ => Err(protocol("expected one PostgreSQL replication result row")),
    }
}

fn text(row: &RowData, index: usize) -> Result<&str> {
    row.get(index)
        .and_then(FieldValue::as_str)
        .ok_or_else(|| protocol("missing PostgreSQL replication result field"))
}

#[derive(Debug, PartialEq, Eq)]
pub struct PostgresSystemInfo {
    pub systemid: u64,
    pub timeline: u32,
    pub xlogpos: u64,
}

/// A connection configuration. Each stream owns its own replication session.
pub struct RealPostgresCdcClient {
    config: PgConfig,
}

impl RealPostgresCdcClient {
    pub fn new(mut config: PgConfig) -> Self {
        config.extra_params.remove("replication");
        config
            .extra_params
            .insert("client_encoding".into(), "UTF8".into());
        Self { config }
    }

    fn replication_config(&self) -> PgConfig {
        let mut config = self.config.clone();
        config
            .extra_params
            .insert("replication".into(), "database".into());
        config
            .extra_params
            .insert("bytea_output".into(), "hex".into());
        config
    }

    pub fn identify_system(&self) -> Result<PostgresSystemInfo> {
        let mut control = PgWireClient::connect(&self.replication_config())?;
        let row = query_row(&mut control, "IDENTIFY_SYSTEM")?;
        Ok(PostgresSystemInfo {
            systemid: text(&row, 0)?
                .parse()
                .map_err(|_| protocol("invalid system ID"))?,
            timeline: row
                .get(1)
                .and_then(FieldValue::as_i64)
                .and_then(|n| u32::try_from(n).ok())
                .ok_or_else(|| protocol("invalid timeline"))?,
            xlogpos: parse_lsn(text(&row, 2)?)?,
        })
    }

    /// The slot persists on the server until explicitly dropped.
    pub fn create_replication_slot(&self, name: &str) -> Result<PostgresLogicalSlot<'_>> {
        let slot = slot_identifier(name)?;
        let mut exporter = PgWireClient::connect(&self.replication_config())?;
        let row = query_row(
            &mut exporter,
            &format!("CREATE_REPLICATION_SLOT {slot} LOGICAL pgoutput"),
        )?;
        Ok(PostgresLogicalSlot {
            client: self,
            exporter,
            slot_name: text(&row, 0)?.into(),
            consistent_point: parse_lsn(text(&row, 1)?)?,
            snapshot_name: text(&row, 2)?.into(),
        })
    }

    pub fn drop_replication_slot(&self, name: &str) -> Result<()> {
        let slot = slot_identifier(name)?;
        PgWireClient::connect(&self.replication_config())?
            .simple_query(&format!("DROP_REPLICATION_SLOT {slot} WAIT"))?;
        Ok(())
    }

    /// Start or resume at an exported consistent point or a saved commit end.
    /// PostgreSQL silently advances a stale request to confirmed_flush_lsn.
    /// Refuse such a restore instead of skipping unprocessed transactions.
    pub fn start_replication(
        &self,
        publication: &str,
        offset: &PostgresWalOffset,
    ) -> Result<RealPostgresCdcStream> {
        let slot = slot_identifier(&offset.slot_name)?;
        let publication = identifier(publication)?.replace('\'', "''");
        let mut sql = PgWireClient::connect(&self.config)?;
        let row = query_row(
            &mut sql,
            &format!(
                "SELECT confirmed_flush_lsn, pg_current_wal_lsn() FROM pg_replication_slots
             WHERE slot_name = '{}' AND database = current_database() AND plugin = 'pgoutput'",
                offset.slot_name
            ),
        )?;
        let confirmed = parse_lsn(text(&row, 0)?)?;
        let head = parse_lsn(text(&row, 1)?)?;
        if !(confirmed..=head).contains(&offset.lsn) {
            return Err(RhError::new(
                ErrorCode::Checkpoint,
                "checkpoint outside replication slot's available WAL",
            ));
        }
        let command = format!(
            "START_REPLICATION SLOT {slot} LOGICAL {} (proto_version '1', publication_names '{publication}')",
            format_lsn(offset.lsn)
        );
        let wire = CopyBoth::connect(&self.replication_config(), &command)?;
        Ok(RealPostgresCdcStream {
            wire: Some(wire),
            decoder: PgOutputDecoder::new(&self.config.database, &offset.slot_name),
            delivered: offset.clone(),
            confirmed_lsn: offset.lsn,
        })
    }
}

/// Keeps the exporting session open and idle until all snapshots are imported.
pub struct PostgresLogicalSlot<'a> {
    client: &'a RealPostgresCdcClient,
    exporter: PgWireClient,
    pub slot_name: String,
    pub consistent_point: u64,
    pub snapshot_name: String,
}

impl PostgresLogicalSlot<'_> {
    pub fn offset(&self) -> PostgresWalOffset {
        PostgresWalOffset {
            lsn: self.consistent_point,
            tx_id: 0,
            slot_name: self.slot_name.clone(),
        }
    }

    /// Read a whole table as of slot creation, including when writes race the SELECT.
    pub fn snapshot(&self, schema: &str, table: &str) -> Result<Vec<CdcRecord>> {
        let name = format!("{}.{}", identifier(schema)?, identifier(table)?);
        let snapshot = sql_literal(&FieldValue::VarChar(self.snapshot_name.clone()))?;
        let mut sql = PgWireClient::connect(&self.client.config)?;
        sql.simple_query(&format!(
            "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT {snapshot}"
        ))?;
        let rows = sql
            .simple_query(&format!("SELECT * FROM {name}"))?
            .pop()
            .ok_or_else(|| protocol("missing PostgreSQL snapshot result"))?
            .rows;
        sql.simple_query("COMMIT")?;
        let id = CdcTableId {
            database: self.client.config.database.clone(),
            schema: schema.into(),
            table: table.into(),
        };
        let timestamp = PG_EPOCH_MS + pg_time_us() / 1000;
        Ok(rows
            .into_iter()
            .map(|row| CdcRecord {
                table: id.clone(),
                row,
                offset: self.offset().into(),
                timestamp,
            })
            .collect())
    }

    pub fn start_replication(self, publication: &str) -> Result<RealPostgresCdcStream> {
        let offset = self.offset();
        drop(self.exporter);
        self.client.start_replication(publication, &offset)
    }
}

// The JDBC simple-query client ends exchanges at ReadyForQuery. START_REPLICATION
// instead hands the socket to a bidirectional COPY exchange at CopyBothResponse.
struct CopyBoth<S = TcpStream> {
    socket: BufReader<S>,
    payload: Vec<u8>,
}

fn push_string(buf: &mut Vec<u8>, s: &str) -> Result<()> {
    if s.contains('\0') {
        return Err(invalid("NUL in PostgreSQL protocol string"));
    }
    buf.extend_from_slice(s.as_bytes());
    buf.push(0);
    Ok(())
}

fn startup(config: &PgConfig) -> Result<Vec<u8>> {
    let mut data = Vec::from(196608_u32.to_be_bytes());
    for s in ["user", &config.user, "database", &config.database] {
        push_string(&mut data, s)?;
    }
    for (key, value) in &config.extra_params {
        if matches!(key.as_str(), "" | "user" | "database") {
            return Err(invalid("invalid PostgreSQL startup parameter"));
        }
        push_string(&mut data, key)?;
        push_string(&mut data, value)?;
    }
    data.push(0);
    Ok(data)
}

impl CopyBoth<TcpStream> {
    fn connect(config: &PgConfig, command: &str) -> Result<Self> {
        let socket = TcpStream::connect(&config.addr)?;
        socket.set_nodelay(true)?;
        socket.set_read_timeout(Some(Duration::from_secs(30)))?;
        socket.set_write_timeout(Some(Duration::from_secs(30)))?;
        let mut wire = Self {
            socket: BufReader::new(socket),
            payload: Vec::new(),
        };
        wire.send(None, &startup(config)?)?;
        let mut authenticated = false;
        loop {
            match wire.receive(None)? {
                (b'R', [0, 0, 0, 0]) => authenticated = true,
                (b'R', [0, 0, 0, 3]) if !authenticated => {
                    let password = config
                        .password
                        .as_deref()
                        .ok_or_else(|| invalid("PostgreSQL password required"))?;
                    wire.send_string(b'p', password)?;
                }
                (b'R', _) => return Err(invalid("unsupported PostgreSQL authentication method")),
                (b'K', _) => (),
                (b'Z', [b'I']) if authenticated => break,
                _ => return Err(protocol("unexpected PostgreSQL startup response")),
            }
        }
        wire.send_string(b'Q', command)?;
        match wire.receive(None)? {
            (b'W', [0, 0, 0]) => Ok(wire),
            _ => Err(protocol("expected PostgreSQL CopyBothResponse")),
        }
    }
}

impl<S: Read + Write> CopyBoth<S> {
    fn send(&mut self, tag: Option<u8>, data: &[u8]) -> Result<()> {
        let len =
            i32::try_from(data.len() + 4).map_err(|_| invalid("PostgreSQL message too large"))?;
        let socket = self.socket.get_mut();
        if let Some(tag) = tag {
            socket.write_all(&[tag])?;
        }
        socket.write_all(&len.to_be_bytes())?;
        socket.write_all(data)?;
        Ok(())
    }

    fn send_string(&mut self, tag: u8, s: &str) -> Result<()> {
        let mut data = Vec::new();
        push_string(&mut data, s)?;
        self.send(Some(tag), &data)
    }

    fn receive(&mut self, idle_feedback: Option<u64>) -> Result<(u8, &[u8])> {
        loop {
            // An idle publication may have no data for longer than the socket
            // timeout. Only retry before the first byte of a new frame.
            let mut tag = [0];
            if let Err(e) = self.socket.read_exact(&mut tag) {
                if let (Some(lsn), ErrorKind::WouldBlock | ErrorKind::TimedOut) =
                    (idle_feedback, e.kind())
                {
                    self.status(lsn)?;
                    continue;
                }
                return Err(e.into());
            }
            let mut length = [0; 4];
            self.socket.read_exact(&mut length)?;
            let length = i32::from_be_bytes(length);
            if !(4..=128 * 1024 * 1024).contains(&length) {
                return Err(protocol("invalid PostgreSQL replication frame length"));
            }
            self.payload.resize(length as usize - 4, 0);
            self.socket.read_exact(&mut self.payload)?;
            match tag[0] {
                b'N' | b'S' | b'A' => continue,
                b'E' => {
                    let mut data = Payload(&self.payload);
                    let (mut code, mut message) = ("?????", "replication error");
                    loop {
                        match data.byte()? {
                            0 => break,
                            b'C' => code = data.cstr()?,
                            b'M' => message = data.cstr()?,
                            _ => {
                                data.cstr()?;
                            }
                        }
                    }
                    return Err(RhError::new(
                        ErrorCode::State,
                        format!("PostgreSQL [{code}] {message}"),
                    ));
                }
                tag => return Ok((tag, &self.payload)),
            }
        }
    }

    fn status(&mut self, lsn: u64) -> Result<()> {
        self.socket
            .get_mut()
            .write_all(&standby_status(lsn, pg_time_us()))?;
        Ok(())
    }

    fn next_commit(
        &mut self,
        decoder: &mut PgOutputDecoder,
        confirmed_lsn: u64,
    ) -> Result<(PostgresWalOffset, Vec<CdcRecord>)> {
        loop {
            let (b'd', payload) = self.receive(Some(confirmed_lsn))? else {
                return Err(protocol("expected PostgreSQL replication CopyData"));
            };
            match copy_data(payload)? {
                CopyData::Keepalive {
                    reply_requested, ..
                } => {
                    // Never confirm the server's WAL head or unsaved deliveries.
                    if reply_requested {
                        self.status(confirmed_lsn)?;
                    }
                }
                CopyData::XLogData {
                    wal_start, message, ..
                } => {
                    if let Some(commit) = decoder.decode(wal_start, message)? {
                        return Ok(commit);
                    }
                }
            }
        }
    }

    fn close(mut self) -> Result<()> {
        self.send(Some(b'c'), &[])?;
        // Drain already queued WAL, CopyDone and CommandComplete before
        // reconnecting so the server has processed feedback and released the slot.
        loop {
            match self.receive(None)? {
                (b'd' | b'c' | b'C', _) => (),
                (b'Z', [b'I']) => return self.send(Some(b'X'), &[]),
                _ => return Err(protocol("unexpected PostgreSQL CopyDone response")),
            }
        }
    }
}

fn standby_status(lsn: u64, client_time_us: i64) -> [u8; 39] {
    let mut frame = [0; 39];
    frame[..6].copy_from_slice(b"d\0\0\0\x26r");
    for field in frame[6..30].chunks_exact_mut(8) {
        field.copy_from_slice(&lsn.to_be_bytes());
    }
    frame[30..38].copy_from_slice(&client_time_us.to_be_bytes());
    frame
}

// Reads cannot cross the current CopyData boundary.
struct Payload<'a>(&'a [u8]);

impl<'a> Payload<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let (bytes, rest) = self
            .0
            .split_at_checked(len)
            .ok_or_else(|| protocol("truncated PostgreSQL replication message"))?;
        self.0 = rest;
        Ok(bytes)
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn count(&mut self) -> Result<usize> {
        let n = i16::from_be_bytes(self.take(2)?.try_into().unwrap());
        usize::try_from(n).map_err(|_| protocol("negative pgoutput column count"))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn lsn(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn time(&mut self) -> Result<i64> {
        Ok(i64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn cstr(&mut self) -> Result<&'a str> {
        let len = self
            .0
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| protocol("unterminated pgoutput string"))?;
        utf8(&self.take(len + 1)?[..len])
    }

    fn finish(self) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(protocol("trailing bytes in PostgreSQL replication message"))
        }
    }
}

fn utf8(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes)
        .map_err(|_| protocol("invalid UTF-8 in PostgreSQL replication message"))
}

#[derive(Debug, PartialEq)]
enum CopyData<'a> {
    XLogData {
        wal_start: u64,
        wal_end: u64,
        server_time_us: i64,
        message: &'a [u8],
    },
    Keepalive {
        wal_end: u64,
        server_time_us: i64,
        reply_requested: bool,
    },
}

fn copy_data(bytes: &[u8]) -> Result<CopyData<'_>> {
    let mut data = Payload(bytes);
    match data.byte()? {
        b'w' => Ok(CopyData::XLogData {
            wal_start: data.lsn()?,
            wal_end: data.lsn()?,
            server_time_us: data.time()?,
            message: data.0,
        }),
        b'k' => {
            let keepalive = CopyData::Keepalive {
                wal_end: data.lsn()?,
                server_time_us: data.time()?,
                reply_requested: data.byte()? != 0,
            };
            data.finish()?;
            Ok(keepalive)
        }
        _ => Err(protocol("unknown PostgreSQL CopyData payload")),
    }
}

// Keep the text mappings consistent with JDBC snapshots. Unknown types retain
// PostgreSQL's text representation. The replication session requests hex bytea.
fn decode_field(oid: u32, text: &str) -> Result<FieldValue> {
    use FieldValue::*;
    let malformed = |_| protocol(format!("invalid pgoutput value for OID {oid}"));
    Ok(match oid {
        16 => match text {
            "t" | "true" => Boolean(true),
            "f" | "false" => Boolean(false),
            _ => return Err(protocol("invalid pgoutput boolean")),
        },
        17 => {
            let hex = text
                .strip_prefix("\\x")
                .filter(|s| s.is_ascii() && s.len() % 2 == 0)
                .ok_or_else(|| protocol("invalid pgoutput bytea"))?;
            VarBinary(
                (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).map_err(malformed))
                    .collect::<Result<_>>()?,
            )
        }
        20 => BigInt(text.parse().map_err(malformed)?),
        21 => SmallInt(text.parse().map_err(malformed)?),
        23 => Int(text.parse().map_err(malformed)?),
        700 => Float(
            text.parse()
                .map_err(|_| protocol("invalid pgoutput float"))?,
        ),
        701 | 1700 => Double(
            text.parse()
                .map_err(|_| protocol("invalid pgoutput double"))?,
        ),
        _ => VarChar(text.into()),
    })
}

#[derive(Debug, PartialEq)]
struct Column {
    flags: u8,
    name: String,
    type_oid: u32,
    type_mod: i32,
}

#[derive(Debug, PartialEq)]
struct Relation {
    table: CdcTableId,
    replica_identity: u8,
    columns: Vec<Column>,
}

impl Relation {
    fn decode(data: &mut Payload<'_>, database: &str) -> Result<Self> {
        let namespace = data.cstr()?;
        let table = CdcTableId {
            database: database.into(),
            schema: if namespace.is_empty() {
                "pg_catalog"
            } else {
                namespace
            }
            .into(),
            table: data.cstr()?.into(),
        };
        let replica_identity = data.byte()?;
        let count = data.count()?;
        let mut columns = Vec::with_capacity(count);
        for _ in 0..count {
            columns.push(Column {
                flags: data.byte()?,
                name: data.cstr()?.into(),
                type_oid: data.u32()?,
                type_mod: data.i32()?,
            });
        }
        Ok(Self {
            table,
            replica_identity,
            columns,
        })
    }

    fn tuple(
        &self,
        data: &mut Payload<'_>,
        kind: RowKind,
        old: Option<&RowData>,
    ) -> Result<RowData> {
        if data.count()? != self.columns.len() {
            return Err(protocol("pgoutput tuple does not match relation"));
        }
        let mut fields = Vec::with_capacity(self.columns.len());
        for (i, col) in self.columns.iter().enumerate() {
            fields.push(match data.byte()? {
                b'n' => FieldValue::Null,
                b'u' => old
                    .and_then(|row| row.get(i))
                    .cloned()
                    .unwrap_or(FieldValue::Null),
                b't' => {
                    let len = usize::try_from(data.i32()?)
                        .map_err(|_| protocol("negative pgoutput field length"))?;
                    decode_field(col.type_oid, utf8(data.take(len)?)?)?
                }
                _ => return Err(protocol("unknown pgoutput tuple field")),
            });
        }
        Ok(RowData::with_kind(kind, fields))
    }
}

struct Transaction {
    final_lsn: u64,
    commit_time_us: i64,
    xid: u32,
    records: Vec<CdcRecord>,
}

struct PgOutputDecoder {
    database: String,
    slot: String,
    relations: HashMap<u32, Relation>,
    transaction: Option<Transaction>,
}

impl PgOutputDecoder {
    fn new(database: &str, slot: &str) -> Self {
        Self {
            database: database.into(),
            slot: slot.into(),
            relations: HashMap::new(),
            transaction: None,
        }
    }

    /// Protocol v1 serializes transactions. Nothing escapes until COMMIT,
    /// including when a connection fails between two images of one update.
    fn decode(
        &mut self,
        wal_start: u64,
        bytes: &[u8],
    ) -> Result<Option<(PostgresWalOffset, Vec<CdcRecord>)>> {
        let mut data = Payload(bytes);
        match data.byte()? {
            b'B' => {
                if self.transaction.is_some() {
                    return Err(protocol("nested pgoutput Begin"));
                }
                self.transaction = Some(Transaction {
                    final_lsn: data.lsn()?,
                    commit_time_us: data.time()?,
                    xid: data.u32()?,
                    records: Vec::new(),
                });
            }
            b'C' => {
                let flags = data.byte()?;
                let commit_lsn = data.lsn()?;
                let end_lsn = data.lsn()?;
                let commit_time_us = data.time()?;
                data.finish()?;
                let tx = self
                    .transaction
                    .take()
                    .ok_or_else(|| protocol("pgoutput Commit without Begin"))?;
                if flags != 0
                    || commit_lsn != tx.final_lsn
                    || end_lsn <= commit_lsn
                    || commit_time_us != tx.commit_time_us
                {
                    return Err(protocol("inconsistent pgoutput Commit"));
                }
                let offset = PostgresWalOffset {
                    lsn: end_lsn,
                    tx_id: tx.xid.into(),
                    slot_name: self.slot.clone(),
                };
                return Ok(Some((offset, tx.records)));
            }
            b'R' => {
                let id = data.u32()?;
                let relation = Relation::decode(&mut data, &self.database)?;
                self.relations.insert(id, relation);
            }
            b'Y' => {
                // User-defined type metadata. Tuples use text format.
                data.u32()?;
                data.cstr()?;
                data.cstr()?;
            }
            b'O' => {
                // Replication origin.
                data.lsn()?;
                data.cstr()?;
            }
            tag @ (b'I' | b'U' | b'D') => {
                let tx = self
                    .transaction
                    .as_mut()
                    .ok_or_else(|| protocol("pgoutput change without Begin"))?;
                let id = data.u32()?;
                let relation = self
                    .relations
                    .get(&id)
                    .ok_or_else(|| protocol(format!("unknown pgoutput relation {id}")))?;
                let mut marker = data.byte()?;
                let mut old = None;
                if tag != b'I' && matches!(marker, b'K' | b'O') {
                    let kind = if tag == b'D' {
                        RowKind::Delete
                    } else {
                        RowKind::UpdateBefore
                    };
                    old = Some(relation.tuple(&mut data, kind, None)?);
                    if tag == b'U' {
                        marker = data.byte()?;
                    }
                }
                let new = match (tag, marker) {
                    (b'I', b'N') => Some(relation.tuple(&mut data, RowKind::Insert, None)?),
                    (b'U', b'N') => {
                        Some(relation.tuple(&mut data, RowKind::UpdateAfter, old.as_ref())?)
                    }
                    (b'D', b'K' | b'O') => None,
                    _ => return Err(protocol("invalid pgoutput tuple marker")),
                };
                for row in old.into_iter().chain(new) {
                    tx.records.push(CdcRecord {
                        table: relation.table.clone(),
                        row,
                        offset: PostgresWalOffset {
                            lsn: wal_start,
                            tx_id: tx.xid.into(),
                            slot_name: self.slot.clone(),
                        }
                        .into(),
                        timestamp: PG_EPOCH_MS + tx.commit_time_us.div_euclid(1000),
                    });
                }
            }
            tag => return Err(protocol(format!("unsupported pgoutput message {tag:#x}"))),
        }
        data.finish()?;
        Ok(None)
    }
}

/// A blocking pgoutput v1 stream. A transaction is buffered until its commit.
/// Both images of an update refer to the same physical WAL record. With
/// REPLICA IDENTITY FULL an unchanged TOAST value is copied from the old
/// tuple. Unavailable columns (e.g. in key-only tuples) are represented by NULL.
pub struct RealPostgresCdcStream {
    wire: Option<CopyBoth>,
    decoder: PgOutputDecoder,
    delivered: PostgresWalOffset,
    confirmed_lsn: u64,
}

impl RealPostgresCdcStream {
    fn take_wire(&mut self) -> Result<CopyBoth> {
        self.wire.take().ok_or_else(|| {
            RhError::new(
                ErrorCode::State,
                "replication stream failed, restore from checkpoint",
            )
        })
    }

    /// Wait for one committed transaction. On a wire or decoding error,
    /// reconnect from the last saved checkpoint.
    pub fn next_transaction(&mut self) -> Result<Vec<CdcRecord>> {
        // Drop the connection on any error. Continuing past a malformed
        // change could allow a partial transaction to be checkpointed.
        let mut wire = self.take_wire()?;
        loop {
            let (offset, records) = wire.next_commit(&mut self.decoder, self.confirmed_lsn)?;
            // Concurrent transactions may have row LSNs predating the
            // checkpoint. Only the commit end orders whole transactions.
            if offset.lsn > self.delivered.lsn {
                self.delivered = offset;
                self.wire = Some(wire);
                return Ok(records);
            }
        }
    }

    /// Save this offset atomically with the output of the last transaction.
    pub fn offset(&self) -> &PostgresWalOffset {
        &self.delivered
    }

    /// Confirm the last delivered commit to PostgreSQL after saving it locally.
    pub fn checkpoint(&mut self) -> Result<PostgresWalOffset> {
        let mut wire = self.take_wire()?;
        wire.status(self.delivered.lsn)?;
        self.wire = Some(wire);
        self.confirmed_lsn = self.delivered.lsn;
        Ok(self.delivered.clone())
    }

    /// Finish COPY and release the slot without acknowledging any further WAL.
    pub fn close(mut self) -> Result<()> {
        self.take_wire()?.close()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cdc::CdcOffset;
    use flink_table_common::{FieldValue::*, RowKind::*};

    const BEGIN: &[u8] = b"B\0\0\0\0\0\0\x01\x00\0\0\0\0\0\0\x03\xe8\0\0\0\x07";
    const RELATION: &[u8] = b"R\0\0\0\x2apublic\0items\0f\0\x03\
        \x01id\0\0\0\0\x14\xff\xff\xff\xff\
        \0name\0\0\0\0\x19\xff\xff\xff\xff\
        \0qty\0\0\0\0\x17\xff\xff\xff\xff";
    const INSERT: &[u8] = b"I\0\0\0\x2aN\0\x03t\0\0\0\x011t\0\0\0\x03onet\0\0\0\x0210";
    const UPDATE: &[u8] = b"U\0\0\0\x2aO\0\x03t\0\0\0\x011t\0\0\0\x03onet\0\0\0\x0210\
        N\0\x03t\0\0\0\x011ut\0\0\0\x0211";
    const DELETE: &[u8] = b"D\0\0\0\x2aO\0\x03t\0\0\0\x011t\0\0\0\x03onet\0\0\0\x0211";
    const COMMIT: &[u8] = b"C\0\0\0\0\0\0\0\x01\x00\0\0\0\0\0\0\x01\x28\0\0\0\0\0\0\x03\xe8";

    fn item(kind: RowKind, id: i64, name: &str, qty: i32) -> RowData {
        RowData::with_kind(kind, vec![BigInt(id), VarChar(name.into()), Int(qty)])
    }

    fn wal(record: &CdcRecord) -> &PostgresWalOffset {
        let CdcOffset::Postgres(offset) = &record.offset else {
            panic!("expected PostgreSQL WAL offset");
        };
        offset
    }

    #[test]
    fn postgres_lsn_round_trip() -> Result<()> {
        assert_eq!(parse_lsn("0/16B3748")?, 0x16B3748);
        assert_eq!(format_lsn(0x16B3748), "0/16B3748");
        assert_eq!(parse_lsn("abc/0000000f")?, 0xabc_0000000f);
        for n in [0, 1, 1 << 32, u64::MAX] {
            assert_eq!(parse_lsn(&format_lsn(n))?, n);
        }
        for s in [
            "",
            "/",
            "1/",
            "/1",
            "0/1/2",
            "1/xyz",
            "+1/0",
            "100000000/0",
            "0/100000000",
        ] {
            assert!(parse_lsn(s).is_err(), "{s}");
        }
        Ok(())
    }

    #[test]
    fn pgoutput_transaction_and_typed_tuples() -> Result<()> {
        let mut decoder = PgOutputDecoder::new("db", "slot");
        assert!(decoder.decode(10, BEGIN)?.is_none());
        let tx = decoder.transaction.as_ref().unwrap();
        assert_eq!((tx.final_lsn, tx.commit_time_us, tx.xid), (256, 1000, 7));
        assert!(decoder.decode(0, RELATION)?.is_none());
        let relation = &decoder.relations[&42];
        assert_eq!(
            relation.table,
            CdcTableId {
                database: "db".into(),
                schema: "public".into(),
                table: "items".into(),
            }
        );
        assert_eq!(relation.replica_identity, b'f');
        assert_eq!(
            relation
                .columns
                .iter()
                .map(|c| (c.flags, c.name.as_str(), c.type_oid, c.type_mod))
                .collect::<Vec<_>>(),
            [(1, "id", 20, -1), (0, "name", 25, -1), (0, "qty", 23, -1)]
        );
        for (lsn, bytes) in [(10, INSERT), (50, UPDATE), (100, DELETE)] {
            assert!(decoder.decode(lsn, bytes)?.is_none());
        }
        let (commit, records) = decoder.decode(296, COMMIT)?.unwrap();
        assert_eq!(
            commit,
            PostgresWalOffset {
                lsn: 296,
                tx_id: 7,
                slot_name: "slot".into()
            }
        );
        assert!(decoder.transaction.is_none());
        assert_eq!(records.len(), 4);
        for (record, (lsn, kind, qty)) in records.iter().zip([
            (10, Insert, 10),
            (50, UpdateBefore, 10),
            (50, UpdateAfter, 11),
            (100, Delete, 11),
        ]) {
            assert_eq!(record.row, item(kind, 1, "one", qty));
            assert_eq!(record.timestamp, PG_EPOCH_MS + 1);
            assert_eq!(record.table, decoder.relations[&42].table);
            assert_eq!(
                wal(record),
                &PostgresWalOffset {
                    lsn,
                    ..commit.clone()
                }
            );
        }
        Ok(())
    }

    #[test]
    fn pgoutput_key_only_update_delete_and_nulls() -> Result<()> {
        let mut decoder = PgOutputDecoder::new("db", "slot");
        decoder.decode(0, RELATION)?;
        decoder.decode(10, BEGIN)?;
        decoder.decode(10, b"U\0\0\0\x2aN\0\x03t\0\0\0\x011nn")?;
        decoder.decode(20, b"U\0\0\0\x2aK\0\x03t\0\0\0\x011nnN\0\x03t\0\0\0\x012nn")?;
        decoder.decode(30, b"D\0\0\0\x2aK\0\x03t\0\0\0\x012nn")?;
        let (_, rows) = decoder.decode(296, COMMIT)?.unwrap();
        assert_eq!(rows.len(), 4);
        for (r, (kind, id)) in rows.iter().zip([
            (UpdateAfter, 1),
            (UpdateBefore, 1),
            (UpdateAfter, 2),
            (Delete, 2),
        ]) {
            assert_eq!(
                r.row,
                RowData::with_kind(kind, vec![BigInt(id), Null, Null])
            );
        }
        assert_eq!(decode_field(16, "t")?, Boolean(true));
        assert_eq!(decode_field(17, r"\x00acff")?, VarBinary(vec![0, 172, 255]));
        assert_eq!(decode_field(21, "-7")?, SmallInt(-7));
        assert_eq!(decode_field(700, "1.25")?, Float(1.25));
        assert_eq!(decode_field(701, "2.5")?, Double(2.5));
        assert_eq!(decode_field(1043, "café")?, VarChar("café".into()));
        assert!(decode_field(23, "2147483648").is_err());
        Ok(())
    }

    #[test]
    fn pgoutput_rejects_malformed_frames() -> Result<()> {
        let mut decoder = PgOutputDecoder::new("db", "slot");
        assert!(decoder.decode(10, INSERT).is_err());
        assert!(decoder.decode(296, COMMIT).is_err());
        decoder.decode(10, BEGIN)?;
        assert!(decoder.decode(10, INSERT).is_err());
        decoder.decode(0, RELATION)?;
        for bad in [
            &RELATION[..RELATION.len() - 1],
            &INSERT[..INSERT.len() - 1],
            b"I\0\0\0\x2aN\0\x02nn",
            b"I\0\0\0\x2aN\0\x03t\xff\xff\xff\xffnn",
            b"U\0\0\0\x2aK\0\x03nnn",
            b"D\0\0\0\x2aN\0\x03nnn",
            b"R\0\0\0\x2abad",
        ] {
            assert!(decoder.decode(10, bad).is_err());
        }
        let mut bad_commit = COMMIT.to_vec();
        bad_commit[9] ^= 1;
        assert!(decoder.decode(296, &bad_commit).is_err());
        assert!(copy_data(b"w\0").is_err());
        assert!(copy_data(b"k\0").is_err());
        Ok(())
    }

    #[test]
    fn wal_headers_and_standby_status() -> Result<()> {
        let client = RealPostgresCdcClient::new(PgConfig::new("localhost:5432", "alice", "db"));
        let packet = startup(&client.replication_config())?;
        assert_eq!(&packet[..4], &196608_u32.to_be_bytes());
        assert!(packet.ends_with(b"replication\0database\0\0"));
        assert!(!client.config.extra_params.contains_key("replication"));
        assert!(slot_identifier("bad slot'").is_err());

        let mut data = vec![b'w'];
        data.extend(0x1_00000001_u64.to_be_bytes());
        data.extend(0x2_00000003_u64.to_be_bytes());
        data.extend((-42_i64).to_be_bytes());
        data.extend(BEGIN);
        assert_eq!(
            copy_data(&data)?,
            CopyData::XLogData {
                wal_start: 0x1_00000001,
                wal_end: 0x2_00000003,
                server_time_us: -42,
                message: BEGIN,
            }
        );
        let mut keepalive = vec![b'k'];
        keepalive.extend(123_u64.to_be_bytes());
        keepalive.extend(456_i64.to_be_bytes());
        keepalive.push(1);
        assert_eq!(
            copy_data(&keepalive)?,
            CopyData::Keepalive {
                wal_end: 123,
                server_time_us: 456,
                reply_requested: true,
            }
        );
        let frame = standby_status(0x1_00000002, -42);
        assert_eq!(frame.len(), 39);
        assert_eq!(&frame[..6], b"d\0\0\0\x26r");
        for i in [6, 14, 22] {
            assert_eq!(&frame[i..i + 8], &0x1_00000002_u64.to_be_bytes());
        }
        assert_eq!(&frame[30..38], &(-42_i64).to_be_bytes());
        assert_eq!(frame[38], 0);
        Ok(())
    }

    #[test]
    fn idle_and_requested_feedback_only_confirm_saved_wal() -> Result<()> {
        struct Wire<'a> {
            idle: bool,
            incoming: &'a [u8],
            sent: Vec<u8>,
        }
        impl Read for Wire<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if std::mem::take(&mut self.idle) {
                    return Err(ErrorKind::TimedOut.into());
                }
                self.incoming.read(buf)
            }
        }
        impl Write for Wire<'_> {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.sent.write(buf)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let mut incoming = Vec::new();
        for message in [BEGIN, RELATION, INSERT, COMMIT] {
            incoming.push(b'd');
            incoming.extend((29 + message.len() as u32).to_be_bytes());
            incoming.push(b'w');
            incoming.extend(10_u64.to_be_bytes());
            incoming.extend(500_u64.to_be_bytes());
            incoming.extend(1000_i64.to_be_bytes());
            incoming.extend(message);
            if message == INSERT {
                // The server's head is well ahead of this in-flight insert.
                for reply in [0, 1] {
                    incoming.extend(b"d\0\0\0\x16k");
                    incoming.extend(500_u64.to_be_bytes());
                    incoming.extend(1000_i64.to_be_bytes());
                    incoming.push(reply);
                }
            }
        }
        let mut wire = CopyBoth {
            socket: BufReader::new(Wire {
                idle: true,
                incoming: &incoming,
                sent: Vec::new(),
            }),
            payload: Vec::new(),
        };
        let mut decoder = PgOutputDecoder::new("db", "slot");
        let (offset, rows) = wire.next_commit(&mut decoder, 8)?;
        assert_eq!(offset.lsn, 296);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].row, item(Insert, 1, "one", 10));
        let sent = &wire.socket.get_ref().sent;
        assert_eq!(sent.len(), 2 * 39);
        for frame in sent.chunks_exact(39) {
            assert_eq!(&frame[..30], &standby_status(8, 0)[..30]);
            assert_eq!(frame[38], 0);
        }
        Ok(())
    }

    struct TestObjects<'a> {
        client: &'a RealPostgresCdcClient,
        sql: PgWireClient,
        table: &'a str,
        publication: &'a str,
        slot: Option<&'a str>,
    }

    impl Drop for TestObjects<'_> {
        fn drop(&mut self) {
            let slot = self
                .slot
                .map(|name| self.client.drop_replication_slot(name))
                .transpose();
            let ddl = self.sql.simple_query(&format!(
                "DROP PUBLICATION IF EXISTS {}; DROP TABLE IF EXISTS public.{}",
                self.publication, self.table
            ));
            if !std::thread::panicking() {
                slot.expect("drop integration test replication slot");
                ddl.expect("drop integration test publication and table");
            }
        }
    }

    fn check_batch(
        stream: &mut RealPostgresCdcStream,
        table: &CdcTableId,
        tx_id: u64,
        expected: &[RowData],
    ) -> Result<PostgresWalOffset> {
        let previous = stream.offset().clone();
        let records = stream.next_transaction()?;
        assert_eq!(records.len(), expected.len());
        let mut lsn = previous.lsn;
        for (index, (record, row)) in records.iter().zip(expected).enumerate() {
            assert_eq!(&record.table, table);
            assert_eq!(&record.row, row);
            assert!(record.timestamp > PG_EPOCH_MS);
            let offset = wal(record);
            assert_eq!(offset.slot_name, previous.slot_name);
            assert_eq!(offset.tx_id, tx_id);
            // An end LSN is exclusive: the next record can start exactly there.
            // Both images of one U frame carry the same WAL start.
            if index == 0 {
                assert!(offset.lsn >= previous.lsn);
            } else if row.kind == UpdateAfter {
                assert_eq!(offset.lsn, lsn);
            } else {
                assert!(offset.lsn > lsn, "{offset:?} after {}", format_lsn(lsn));
            }
            lsn = offset.lsn;
        }
        let saved: PostgresWalOffset =
            serde_json::from_slice(&serde_json::to_vec(stream.offset()).unwrap()).unwrap();
        assert_eq!(saved.slot_name, previous.slot_name);
        assert_eq!(saved.tx_id, tx_id);
        assert!(saved.lsn > lsn);
        assert_eq!(stream.checkpoint()?, saved);
        eprintln!(
            "xid {tx_id} delivered {} images, checkpoint {}",
            records.len(),
            format_lsn(saved.lsn)
        );
        Ok(saved)
    }

    #[test]
    fn test_real_postgres_wal_logical_cdc_snapshot_incremental_and_restore() -> Result<()> {
        let addr = match std::env::var("M14_REAL_PG_ADDR") {
            Ok(addr) => addr,
            Err(std::env::VarError::NotPresent) => {
                postgres_lsn_round_trip()?;
                pgoutput_transaction_and_typed_tuples()?;
                pgoutput_key_only_update_delete_and_nulls()?;
                return wal_headers_and_standby_status();
            }
            Err(error) => return Err(invalid(error.to_string())),
        };
        let config = PgConfig::new(addr, "postgres", "postgres");
        let mut sql = PgWireClient::connect(&config)?;
        let version = &sql.parameters()["server_version"];
        assert!(version.starts_with("17.12"));
        let client = RealPostgresCdcClient::new(config);
        let system = client.identify_system()?;
        assert!(system.systemid > 0 && system.timeline > 0 && system.xlogpos > 0);
        eprintln!("PostgreSQL {version}, {system:?}");

        let suffix = format!(
            "{}_{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let table = format!("m14_cdc_items_{suffix}");
        let publication = format!("m14_pub_{suffix}");
        let slot_name = format!("m14_slot_{suffix}");
        sql.simple_query(&format!(
            "CREATE TABLE public.{table} (id BIGINT PRIMARY KEY, name TEXT, qty INT);
             ALTER TABLE public.{table} REPLICA IDENTITY FULL;
             CREATE PUBLICATION {publication} FOR TABLE public.{table};
             INSERT INTO public.{table} VALUES (1, 'one', 10), (2, 'two', 20)"
        ))?;
        let mut objects = TestObjects {
            client: &client,
            sql,
            table: &table,
            publication: &publication,
            slot: None,
        };
        let sql = &mut objects.sql;
        let slot = client.create_replication_slot(&slot_name)?;
        objects.slot = Some(&slot_name);
        assert_eq!(slot.slot_name, slot_name);
        assert!(!slot.snapshot_name.is_empty());
        assert!(slot.consistent_point >= system.xlogpos);
        let initial = slot.offset();
        let id = CdcTableId {
            database: "postgres".into(),
            schema: "public".into(),
            table: table.clone(),
        };
        let check_snapshot = || -> Result<()> {
            let mut snapshot = slot.snapshot("public", &table)?;
            snapshot.sort_by_key(|record| record.row.fields[0].as_i64());
            assert_eq!(snapshot.len(), 2);
            for (record, row) in snapshot
                .iter()
                .zip([item(Insert, 1, "one", 10), item(Insert, 2, "two", 20)])
            {
                assert_eq!(record.table, id);
                assert_eq!(record.row, row);
                assert_eq!(wal(record), &initial);
            }
            Ok(())
        };
        check_snapshot()?;
        let batch = sql.simple_query(&format!(
            "BEGIN;
             INSERT INTO public.{table} VALUES (3, 'three', 30) RETURNING xmin::text;
             UPDATE public.{table} SET qty = 11 WHERE id = 1;
             DELETE FROM public.{table} WHERE id = 2;
             COMMIT"
        ))?;
        let xid = text(&batch[1].rows[0], 0)?.parse().unwrap();
        // Even after the commit, importing the slot snapshot must still show
        // only the original rows. The entire batch belongs on the WAL side.
        check_snapshot()?;
        let mut stream = slot.start_replication(&publication)?;
        assert_eq!(stream.offset(), &initial);
        let saved = check_batch(
            &mut stream,
            &id,
            xid,
            &[
                item(Insert, 3, "three", 30),
                item(UpdateBefore, 1, "one", 10),
                item(UpdateAfter, 1, "one", 11),
                item(Delete, 2, "two", 20),
            ],
        )?;
        stream.close()?;
        let state = query_row(sql, &format!(
            "SELECT confirmed_flush_lsn, active FROM pg_replication_slots WHERE slot_name = '{slot_name}'"
        ))?;
        assert_eq!(parse_lsn(text(&state, 0)?)?, saved.lsn);
        assert_eq!(state.fields[1], Boolean(false));
        assert!(
            matches!(client.start_replication(&publication, &initial), Err(e) if e.code == ErrorCode::Checkpoint)
        );

        let batch = sql.simple_query(&format!(
            "BEGIN;
             INSERT INTO public.{table} VALUES (4, 'four', 40) RETURNING xmin::text;
             UPDATE public.{table} SET qty = 33 WHERE id = 3;
             COMMIT"
        ))?;
        let xid = text(&batch[1].rows[0], 0)?.parse().unwrap();
        assert_ne!(xid, saved.tx_id);
        let mut restored = client.start_replication(&publication, &saved)?;
        assert_eq!(restored.offset(), &saved);
        check_batch(
            &mut restored,
            &id,
            xid,
            &[
                item(Insert, 4, "four", 40),
                item(UpdateBefore, 3, "three", 30),
                item(UpdateAfter, 3, "three", 33),
            ],
        )?;
        restored.close()?;
        let pending = query_row(sql, &format!(
            "SELECT count(*) FROM pg_logical_slot_peek_binary_changes(
                '{slot_name}', NULL, NULL, 'proto_version', '1', 'publication_names', '{publication}')"
        ))?;
        assert_eq!(pending.fields, [BigInt(0)]);
        Ok(())
    }
}

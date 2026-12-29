//! Synchronous MySQL/MariaDB CDC over plain TCP. Use a trusted network and
//! a ROW binlog with FULL row images. Each stream needs a unique server ID.
//!
//! Persist [`RealMySqlCdcStream::checkpoint`] with the delivered rows. A row's
//! offset identifies its event, which can hold multiple images. Only a commit
//! boundary is safe for resuming a transaction.
//!
//! Strings use UTF-8. BIT and binary columns yield `VarBinary`. DECIMAL values
//! use exact decimal strings because `FieldValue` has no decimal variant.

use super::{BinlogOffset, CdcRecord, CdcTableId};
use crate::common::invalid;
use flink_filesystems::crypto::sha1;
use flink_table_common::{FieldValue, RowData, RowKind};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::{BTreeMap, HashMap},
    io::{self, BufReader, ErrorKind, Read, Write},
    net::{Shutdown, TcpStream},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

fn protocol(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Serialization, message)
}

fn utf8(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| protocol("invalid MySQL UTF-8"))
}

// All lengths, including lengths within a binlog event, are bounded by their
// enclosing packet. Never advance the cursor past the end of that slice.
struct Bytes<'a>(&'a [u8]);

impl<'a> Bytes<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (bytes, rest) = self
            .0
            .split_at_checked(n)
            .ok_or_else(|| protocol("truncated MySQL payload"))?;
        self.0 = rest;
        Ok(bytes)
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn le(&mut self, width: usize) -> Result<u64> {
        let mut bytes = [0; 8];
        bytes[..width].copy_from_slice(self.take(width)?);
        Ok(u64::from_le_bytes(bytes))
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(self.le(2)? as u16)
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(self.le(4)? as u32)
    }

    fn packed(&mut self) -> Result<usize> {
        let n = match self.byte()? {
            n @ 0..=250 => n.into(),
            0xfc => self.le(2)?,
            0xfd => self.le(3)?,
            0xfe => self.le(8)?,
            _ => return Err(protocol("invalid MySQL packed integer")),
        };
        usize::try_from(n).map_err(|_| protocol("oversize MySQL length"))
    }

    fn sized(&mut self) -> Result<&'a [u8]> {
        let n = self.packed()?;
        self.take(n)
    }

    fn cstr(&mut self) -> Result<&'a str> {
        let n = self
            .0
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| protocol("unterminated MySQL string"))?;
        utf8(&self.take(n + 1)?[..n])
    }

    fn finish(self) -> Result<()> {
        if !self.0.is_empty() {
            return Err(protocol("trailing bytes in MySQL payload"));
        }
        Ok(())
    }
}

const MAX_FRAME: usize = 0xff_ffff;
const MAX_PACKET: usize = 1 << 30;

// The client and server share the sequence counter for a command. Preserve
// partially read headers and payloads across replication polling timeouts.
#[derive(Default)]
struct Packets {
    sequence: u8,
    header: [u8; 4],
    header_read: usize,
    data: Vec<u8>,
    data_read: usize,
}

impl Packets {
    fn send(&mut self, out: &mut impl Write, mut payload: &[u8]) -> Result<()> {
        if payload.len() > MAX_PACKET {
            return Err(invalid("MySQL packet exceeds 1 GiB"));
        }
        loop {
            let n = payload.len().min(MAX_FRAME);
            let mut header = (n as u32).to_le_bytes();
            header[3] = self.sequence;
            self.sequence = self.sequence.wrapping_add(1);
            out.write_all(&header)?;
            out.write_all(&payload[..n])?;
            if n < MAX_FRAME {
                return Ok(());
            }
            payload = &payload[n..];
        }
    }

    fn read(
        &mut self,
        mut read: impl FnMut(&mut [u8]) -> io::Result<usize>,
    ) -> io::Result<Vec<u8>> {
        let mut fill = |buf: &mut [u8], offset: &mut usize| -> io::Result<()> {
            while *offset < buf.len() {
                match read(&mut buf[*offset..]) {
                    Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
                    Ok(n) => *offset += n,
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
            }
            Ok(())
        };
        loop {
            if self.header_read < 4 {
                fill(&mut self.header, &mut self.header_read)?;
                if self.header[3] != self.sequence {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "wrong MySQL packet sequence",
                    ));
                }
                self.sequence = self.sequence.wrapping_add(1);
                self.header[3] = 0;
                let len = self.data.len() + u32::from_le_bytes(self.header) as usize;
                if len > MAX_PACKET {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "oversize MySQL packet",
                    ));
                }
                self.data.resize(len, 0);
            }
            fill(&mut self.data, &mut self.data_read)?;
            self.header_read = 0;
            if u32::from_le_bytes(self.header) as usize != MAX_FRAME {
                self.data_read = 0;
                return Ok(std::mem::take(&mut self.data));
            }
        }
    }
}

const LONG_PASSWORD: u32 = 1;
const CONNECT_WITH_DB: u32 = 1 << 3;
const PROTOCOL_41: u32 = 1 << 9;
const TRANSACTIONS: u32 = 1 << 13;
const SECURE_CONNECTION: u32 = 1 << 15;
const PLUGIN_AUTH: u32 = 1 << 19;
const NATIVE: &str = "mysql_native_password";

/// Server greeting for a protocol 4.1 connection.
#[derive(Debug)]
pub struct MySqlHandshakeV10 {
    pub server_version: String,
    pub connection_id: u32,
    pub capabilities: u32,
    pub charset: u8,
    pub status_flags: u16,
    pub auth_plugin: String,
    auth_data: Vec<u8>,
}

impl MySqlHandshakeV10 {
    fn parse(packet: &[u8]) -> Result<Self> {
        let mut data = Bytes(packet);
        if data.byte()? != 10 {
            return Err(protocol("expected MySQL HandshakeV10"));
        }
        let server_version = data.cstr()?.to_owned();
        let connection_id = data.u32()?;
        let mut auth_data = data.take(8)?.to_vec();
        data.take(1)?;
        let low = data.u16()?;
        let charset = data.byte()?;
        let status_flags = data.u16()?;
        let capabilities = u32::from(low) | (u32::from(data.u16()?) << 16);
        let required = PROTOCOL_41 | SECURE_CONNECTION;
        if capabilities & required != required {
            return Err(protocol(
                "server lacks MySQL secure protocol 4.1 authentication",
            ));
        }
        let auth_len = usize::from(data.byte()?);
        data.take(10)?;
        let tail = data.take(auth_len.saturating_sub(8).max(13).min(data.0.len()))?;
        auth_data.extend_from_slice(tail.strip_suffix(&[0]).unwrap_or(tail));
        let auth_plugin = if capabilities & PLUGIN_AUTH != 0 && !data.0.is_empty() {
            utf8(data.0.strip_suffix(&[0]).unwrap_or(data.0))?.to_owned()
        } else {
            NATIVE.into()
        };
        Ok(Self {
            server_version,
            connection_id,
            capabilities,
            charset,
            status_flags,
            auth_data,
            auth_plugin,
        })
    }

    fn response(&self, user: &str, password: &str, database: Option<&str>) -> Result<Vec<u8>> {
        if user.contains('\0') || database.is_some_and(|s| s.contains('\0')) {
            return Err(invalid("NUL in MySQL username or database"));
        }
        let mut caps =
            (LONG_PASSWORD | PROTOCOL_41 | TRANSACTIONS | SECURE_CONNECTION | PLUGIN_AUTH)
                & self.capabilities;
        if database.is_some() {
            if self.capabilities & CONNECT_WITH_DB == 0 {
                return Err(protocol("server does not support CLIENT_CONNECT_WITH_DB"));
            }
            caps |= CONNECT_WITH_DB;
        }
        let mut response = Vec::from(caps.to_le_bytes());
        response.extend((MAX_PACKET as u32).to_le_bytes());
        response.push(45); // utf8mb4_general_ci, supported by both servers
        response.extend([0; 23]);
        response.extend(user.as_bytes());
        response.push(0);
        let auth = native_password(password, &self.auth_data)?;
        response.push(auth.len() as u8);
        response.extend(auth);
        if let Some(db) = database {
            response.extend(db.as_bytes());
            response.push(0);
        }
        if caps & PLUGIN_AUTH != 0 {
            // An empty password needs no plugin-specific scramble. For a
            // password explicitly request native auth, even on MySQL 8.
            let plugin = if password.is_empty() {
                &self.auth_plugin
            } else {
                NATIVE
            };
            response.extend(plugin.as_bytes());
            response.push(0);
        }
        Ok(response)
    }
}

fn native_password(password: &str, nonce: &[u8]) -> Result<Vec<u8>> {
    if password.is_empty() {
        return Ok(Vec::new());
    }
    if nonce.len() != 20 {
        return Err(protocol("invalid mysql_native_password nonce"));
    }
    let stage1 = sha1(password.as_bytes());
    let mut input = nonce.to_vec();
    input.extend(sha1(&stage1));
    Ok(stage1
        .into_iter()
        .zip(sha1(&input))
        .map(|(a, b)| a ^ b)
        .collect())
}

fn server_error(packet: &[u8]) -> RhError {
    let mut data = Bytes(packet);
    let Ok(code) = data.u16() else {
        return protocol("truncated MySQL ERR packet");
    };
    let message = String::from_utf8_lossy(data.0);
    RhError::new(ErrorCode::State, format!("MySQL [{code}] {message}"))
}

struct Connection {
    socket: BufReader<TcpStream>,
    packets: Packets,
    greeting: MySqlHandshakeV10,
}

struct Credentials {
    addr: String,
    user: String,
    password: String,
    database: Option<String>,
}

impl Credentials {
    fn connect(&self) -> Result<Connection> {
        let socket = TcpStream::connect(&self.addr)?;
        socket.set_nodelay(true)?;
        socket.set_read_timeout(Some(Duration::from_secs(30)))?;
        socket.set_write_timeout(Some(Duration::from_secs(30)))?;
        let mut socket = BufReader::new(socket);
        let mut packets = Packets::default();
        let hello = packets.read(|buf| socket.read(buf))?;
        if let Some(error) = hello.strip_prefix(&[0xff]) {
            return Err(server_error(error));
        }
        let greeting = MySqlHandshakeV10::parse(&hello)?;
        let response = greeting.response(&self.user, &self.password, self.database.as_deref())?;
        packets.send(socket.get_mut(), &response)?;
        let mut wire = Connection {
            socket,
            packets,
            greeting,
        };
        let mut reply = wire.packet()?;
        if let Some(request) = reply.strip_prefix(&[0xfe]) {
            let mut data = Bytes(request);
            let plugin = data.cstr()?;
            if plugin != NATIVE && !(plugin == "caching_sha2_password" && self.password.is_empty())
            {
                return Err(invalid(format!(
                    "unsupported MySQL authentication plugin {plugin}"
                )));
            }
            let nonce = data.0.strip_suffix(&[0]).unwrap_or(data.0);
            wire.packets.send(
                wire.socket.get_mut(),
                &native_password(&self.password, nonce)?,
            )?;
            reply = wire.packet()?;
        }
        if reply == [1, 3] {
            // caching_sha2_password fast authentication succeeded
            reply = wire.packet()?;
        }
        if reply.first() != Some(&0) {
            return Err(protocol("expected MySQL authentication OK"));
        }
        Ok(wire)
    }
}

impl Connection {
    fn command(&mut self, tag: u8, payload: &[u8]) -> Result<()> {
        let mut command = Vec::with_capacity(1 + payload.len());
        command.push(tag);
        command.extend_from_slice(payload);
        self.packets.sequence = 0;
        self.packets.send(self.socket.get_mut(), &command)
    }

    fn receive(&mut self, deadline: Option<Instant>) -> Result<Option<Vec<u8>>> {
        let packet = self.packets.read(|buf| {
            if let Some(end) = deadline {
                if self.socket.buffer().is_empty() {
                    let left = end.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return Err(ErrorKind::TimedOut.into());
                    }
                    self.socket.get_ref().set_read_timeout(Some(left))?;
                }
            }
            self.socket.read(buf)
        });
        match packet {
            Err(e)
                if deadline.is_some()
                    && matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) =>
            {
                Ok(None)
            }
            Err(e) => Err(e.into()),
            Ok(packet) => match packet.split_first() {
                None => Err(protocol("empty MySQL response packet")),
                Some((0xff, err)) => Err(server_error(err)),
                _ => Ok(Some(packet)),
            },
        }
    }

    fn packet(&mut self) -> Result<Vec<u8>> {
        self.receive(None)?
            .ok_or_else(|| protocol("missing MySQL packet"))
    }

    fn query(&mut self, sql: &str) -> Result<ResultSet> {
        self.command(0x03, sql.as_bytes())?;
        let first = self.packet()?;
        if first[0] == 0 {
            return Ok(ResultSet::default());
        }
        let mut header = Bytes(&first);
        let count = header.packed()?;
        header.finish()?;
        if count > u16::MAX.into() {
            return Err(protocol("too many MySQL result columns"));
        }
        let mut columns = Vec::with_capacity(count);
        for _ in 0..count {
            columns.push(Column::definition(&self.packet()?)?);
        }
        // CLIENT_DEPRECATE_EOF was deliberately left clear.
        if !is_eof(&self.packet()?) {
            return Err(protocol("missing EOF after MySQL column definitions"));
        }
        let mut rows = Vec::new();
        loop {
            let packet = self.packet()?;
            if is_eof(&packet) {
                return Ok(ResultSet { columns, rows });
            }
            rows.push(text_row(&columns, &packet)?);
        }
    }

    fn watermark(&mut self) -> Result<BinlogOffset> {
        let result = match self.query("SHOW MASTER STATUS") {
            // MySQL 8.4 removed the old syntax.
            Err(e) if e.code == ErrorCode::State => self.query("SHOW BINARY LOG STATUS")?,
            other => other?,
        };
        let Some(row) = result.rows.first() else {
            return Err(invalid("MySQL binary logging is disabled"));
        };
        let file = row
            .get(0)
            .and_then(FieldValue::as_str)
            .filter(|file| !file.is_empty())
            .ok_or_else(|| protocol("missing MySQL binlog filename"))?;
        let position = row
            .get(1)
            .and_then(|v| v.as_i64().or_else(|| v.as_str()?.parse().ok()))
            .filter(|&pos| pos >= 4)
            .ok_or_else(|| protocol("invalid MySQL binlog position"))?;
        Ok(BinlogOffset {
            file: file.into(),
            position: position as u64,
            gtid_set: None,
        })
    }

    fn column_hints(&mut self, db: &str, table: &str) -> Result<Vec<Column>> {
        let name = qualified(db, table)?;
        match self.query(&format!("SELECT * FROM {name} LIMIT 0")) {
            Ok(result) => Ok(result.columns),
            // Historical tables may no longer exist or be readable.
            Err(e) if e.code == ErrorCode::State => Ok(Vec::new()),
            Err(e) => Err(e),
        }
    }
}

// The 0xfe length prefix needs at least nine bytes including the length.
fn is_eof(packet: &[u8]) -> bool {
    packet.first() == Some(&0xfe) && packet.len() < 9
}

const TINY: u8 = 1;
const SHORT: u8 = 2;
const LONG: u8 = 3;
const FLOAT: u8 = 4;
const DOUBLE: u8 = 5;
const LONGLONG: u8 = 8;
const INT24: u8 = 9;
const VARCHAR: u8 = 15;
const BIT: u8 = 16;
const TIMESTAMP2: u8 = 17;
const DATETIME2: u8 = 18;
const TIME2: u8 = 19;
const JSON: u8 = 245;
const NEWDECIMAL: u8 = 246;
const ENUM: u8 = 247;
const SET: u8 = 248;
const TINY_BLOB: u8 = 249;
const BLOB: u8 = 252;
const VAR_STRING: u8 = 253;
const STRING: u8 = 254;
const GEOMETRY: u8 = 255;

#[derive(Default)]
struct ResultSet {
    columns: Vec<Column>,
    rows: Vec<RowData>,
}

#[derive(Debug)]
struct Column {
    ty: u8,
    meta: u16,
    binary: bool,
    unsigned: bool,
}

impl Column {
    fn definition(packet: &[u8]) -> Result<Self> {
        let mut data = Bytes(packet);
        for _ in 0..6 {
            data.sized()?; // catalog, schema, table, original table, name, original name
        }
        let mut fixed = Bytes(data.sized()?);
        let charset = fixed.u16()?;
        fixed.u32()?; // maximum display length
        let ty = fixed.byte()?;
        let flags = fixed.u16()?;
        fixed.take(3)?; // decimals and filler
        Ok(Self {
            ty,
            meta: 0,
            binary: charset == 63,
            unsigned: flags & 0x20 != 0,
        })
    }

    fn integer(&self, value: i128) -> Result<FieldValue> {
        use FieldValue::*;
        let overflow = |_| protocol("integer outside MySQL column range");
        Ok(match (self.ty, self.unsigned) {
            (TINY, false) => TinyInt(value.try_into().map_err(overflow)?),
            (TINY, true) | (SHORT, false) => SmallInt(value.try_into().map_err(overflow)?),
            (SHORT, true) | (INT24, _) | (LONG, false) => {
                Int(value.try_into().map_err(overflow)?)
            }
            (LONGLONG, true) if value > i64::MAX.into() => VarChar(value.to_string()),
            _ => BigInt(value.try_into().map_err(overflow)?),
        })
    }

    fn string(&self, value: &[u8]) -> Result<FieldValue> {
        if self.binary {
            Ok(FieldValue::VarBinary(value.to_vec()))
        } else {
            Ok(FieldValue::VarChar(utf8(value)?.to_owned()))
        }
    }

    fn text(&self, bytes: &[u8]) -> Result<FieldValue> {
        use FieldValue::*;
        Ok(match self.ty {
            TINY | SHORT | LONG | INT24 | LONGLONG => self.integer(
                utf8(bytes)?
                    .parse()
                    .map_err(|_| protocol("invalid MySQL integer"))?,
            )?,
            FLOAT => Float(
                utf8(bytes)?
                    .parse()
                    .map_err(|_| protocol("invalid MySQL float"))?,
            ),
            DOUBLE => Double(
                utf8(bytes)?
                    .parse()
                    .map_err(|_| protocol("invalid MySQL double"))?,
            ),
            BIT | GEOMETRY => VarBinary(bytes.to_vec()),
            VARCHAR | TINY_BLOB..=BLOB | VAR_STRING | STRING => self.string(bytes)?,
            // FieldValue has no decimal. Preserve every digit and trailing zero.
            _ => VarChar(utf8(bytes)?.to_owned()),
        })
    }
}

fn text_row(columns: &[Column], packet: &[u8]) -> Result<RowData> {
    let mut data = Bytes(packet);
    let mut fields = Vec::with_capacity(columns.len());
    for col in columns {
        fields.push(if data.0.first() == Some(&0xfb) {
            data.byte()?;
            FieldValue::Null
        } else {
            col.text(data.sized()?)?
        });
    }
    data.finish()?;
    Ok(RowData::insert(fields))
}

fn table_id(database: &str, table: &str) -> CdcTableId {
    CdcTableId {
        database: database.into(),
        schema: database.into(),
        table: table.into(),
    }
}

fn qualified(database: &str, table: &str) -> Result<String> {
    fn identifier(name: &str) -> Result<String> {
        if name.is_empty() || name.contains('\0') {
            return Err(invalid("invalid MySQL identifier"));
        }
        Ok(format!("`{}`", name.replace('`', "``")))
    }
    Ok(format!("{}.{}", identifier(database)?, identifier(table)?))
}

fn register_slave(
    server_id: u32,
    host: &str,
    user: &str,
    password: &str,
    port: u16,
) -> Result<Vec<u8>> {
    let mut data = Vec::from(server_id.to_le_bytes());
    for value in [host, user, password] {
        data.push(
            u8::try_from(value.len()).map_err(|_| invalid("replica field exceeds 255 bytes"))?,
        );
        data.extend(value.as_bytes());
    }
    data.extend(port.to_le_bytes());
    data.extend([0; 8]); // replication rank and master ID
    Ok(data)
}

fn dump_request(server_id: u32, offset: &BinlogOffset) -> Result<Vec<u8>> {
    if server_id == 0
        || offset.position < 4
        || offset.file.is_empty()
        || offset.file.contains('\0')
        || offset.gtid_set.is_some()
    {
        return Err(invalid(
            "expected a nonzero replica ID and a MySQL file/position offset",
        ));
    }
    let pos = u32::try_from(offset.position)
        .map_err(|_| invalid("binlog position exceeds COM_BINLOG_DUMP range"))?;
    let mut data = Vec::from(pos.to_le_bytes());
    data.extend(0_u16.to_le_bytes()); // blocking dump
    data.extend(server_id.to_le_bytes());
    data.extend(offset.file.as_bytes());
    Ok(data)
}

/// A live SQL session. Snapshots and replication use independent connections,
/// so queries on this session can continue while a stream is active.
pub struct RealMySqlCdcClient {
    credentials: Credentials,
    sql: Connection,
    server_id: u32,
}

impl RealMySqlCdcClient {
    pub fn connect(
        addr: impl Into<String>,
        user: impl Into<String>,
        password: impl Into<String>,
    ) -> Result<Self> {
        Self::connect_with_database(addr, user, password, None)
    }

    pub fn connect_with_database(
        addr: impl Into<String>,
        user: impl Into<String>,
        password: impl Into<String>,
        database: Option<&str>,
    ) -> Result<Self> {
        let credentials = Credentials {
            addr: addr.into(),
            user: user.into(),
            password: password.into(),
            database: database.map(str::to_owned),
        };
        let sql = credentials.connect()?;
        // Distinguish concurrent clients on the same primary by default.
        let server_id = sql.greeting.connection_id | 0x8000_0000;
        Ok(Self {
            credentials,
            sql,
            server_id,
        })
    }

    pub fn with_server_id(mut self, server_id: u32) -> Self {
        self.server_id = server_id;
        self
    }

    pub fn handshake(&self) -> &MySqlHandshakeV10 {
        &self.sql.greeting
    }

    /// Execute a single COM_QUERY. Commands returning OK yield an empty vector.
    pub fn query(&mut self, sql: &str) -> Result<Vec<RowData>> {
        Ok(self.sql.query(sql)?.rows)
    }

    pub fn current_offset(&mut self) -> Result<BinlogOffset> {
        self.sql.watermark()
    }

    /// Hold a READ lock on just the captured table across the status query
    /// and SELECT. This requires LOCK TABLES and blocks writes during the scan.
    /// The dedicated session also releases the lock on any early return.
    pub fn snapshot_and_watermark(
        &self,
        database: &str,
        table: &str,
    ) -> Result<(Vec<CdcRecord>, BinlogOffset)> {
        let name = qualified(database, table)?;
        let mut sql = self.credentials.connect()?;
        sql.query(&format!("LOCK TABLES {name} READ"))?;
        let offset = sql.watermark()?;
        let rows = sql.query(&format!("SELECT * FROM {name}"))?.rows;
        sql.query("UNLOCK TABLES")?;
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let id = table_id(database, table);
        let records = rows
            .into_iter()
            .map(|row| CdcRecord {
                table: id.clone(),
                row,
                offset: offset.clone().into(),
                timestamp,
            })
            .collect();
        Ok((records, offset))
    }

    /// Begin a blocking ROW dump at the first event after the saved boundary.
    /// With no filter, a separate SQL session looks up column definitions on
    /// first use. When neither the table nor optional log metadata is available,
    /// integers default to signed and BLOB/TEXT data is retained as bytes.
    pub fn start_binlog_stream(
        &self,
        offset: BinlogOffset,
        filter: Option<(String, String)>,
    ) -> Result<RealMySqlCdcStream> {
        let request = dump_request(self.server_id, &offset)?;
        let mut wire = self.credentials.connect()?;
        // Basic TABLE_MAP metadata does not distinguish TEXT from BLOB,
        // VARBINARY from VARCHAR or signed from unsigned integer columns.
        let mut decoder = BinlogDecoder::new(offset, filter);
        if let Some((db, table)) = &decoder.filter {
            decoder
                .catalog
                .columns
                .insert(table_id(db, table), wire.column_hints(db, table)?);
        } else {
            decoder.catalog.sql = Some(self.credentials.connect()?);
        }
        wire.query("SET @master_binlog_checksum = @@global.binlog_checksum")?;
        // These are replica reporting fields. Do not send the login password
        // in plaintext or advertise a listening port for this client.
        let registration =
            register_slave(self.server_id, "rust-flink", &self.credentials.user, "", 0)?;
        wire.command(0x15, &registration)?;
        if wire.packet()?[0] != 0 {
            return Err(protocol("expected COM_REGISTER_SLAVE OK"));
        }
        wire.command(0x12, &request)?;
        Ok(RealMySqlCdcStream {
            wire: Some(wire),
            decoder,
        })
    }
}

// NEWDECIMAL is big-endian, in groups of up to nine decimal digits.
// The high bit of the first byte is flipped and negatives are complemented.
fn decimal(data: &mut Bytes<'_>, precision: usize, scale: usize) -> Result<String> {
    const WIDTH: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
    if !(1..=65).contains(&precision) || scale > precision {
        return Err(protocol("invalid MySQL decimal precision or scale"));
    }
    let negative = data
        .0
        .first()
        .ok_or_else(|| protocol("truncated MySQL decimal"))?
        & 0x80
        == 0;
    let mut sign_bit = 0x80;
    let mut digits = String::with_capacity(precision);
    let mut group = |size: usize| -> Result<()> {
        let mut n = 0u32;
        for &b in data.take(WIDTH[size])? {
            let byte = b ^ sign_bit;
            sign_bit = 0;
            n = (n << 8) | u32::from(if negative { !byte } else { byte });
        }
        if n >= 10u32.pow(size as u32) {
            return Err(protocol("invalid MySQL packed decimal digits"));
        }
        digits.push_str(&format!("{n:0size$}"));
        Ok(())
    };
    let integer = precision - scale;
    if integer % 9 != 0 {
        group(integer % 9)?;
    }
    for _ in 0..(integer / 9 + scale / 9) {
        group(9)?;
    }
    if scale % 9 != 0 {
        group(scale % 9)?;
    }
    let (whole, fraction) = digits.split_at(integer);
    let whole = whole.trim_start_matches('0');
    let mut value = String::new();
    if negative {
        value.push('-');
    }
    value.push_str(if whole.is_empty() { "0" } else { whole });
    if scale != 0 {
        value.push('.');
        value.push_str(fraction);
    }
    Ok(value)
}

impl Column {
    fn from_map(mut ty: u8, metadata: &mut Bytes<'_>) -> Result<Self> {
        let meta = match ty {
            VARCHAR | VAR_STRING => metadata.u16()?,
            STRING => {
                // Long CHAR folds bits 8 and 9 of the length into the type.
                // ENUM and SET also use STRING with a different real type.
                let high = metadata.byte()?;
                let low = metadata.byte()?;
                ty = high | 0x30;
                u16::from(low) | (u16::from((high & 0x30) ^ 0x30) << 4)
            }
            NEWDECIMAL | ENUM | SET => u16::from_be_bytes(metadata.take(2)?.try_into().unwrap()),
            BIT => {
                let bits = u16::from(metadata.byte()?);
                let bytes = u16::from(metadata.byte()?);
                if bits > 7 || !(1..=64).contains(&(bytes * 8 + bits)) {
                    return Err(protocol("invalid MySQL BIT width"));
                }
                bytes + u16::from(bits != 0)
            }
            BLOB | FLOAT | DOUBLE | JSON | GEOMETRY | TIME2 | DATETIME2 | TIMESTAMP2 => {
                metadata.byte()?.into()
            }
            TINY_BLOB => 1,
            250 => 3,
            251 => 4,
            _ => 0,
        };
        Ok(Self {
            ty,
            meta,
            binary: matches!(ty, TINY_BLOB..=BLOB | GEOMETRY),
            unsigned: false,
        })
    }

    fn value(&self, data: &mut Bytes<'_>) -> Result<FieldValue> {
        use FieldValue::*;
        let width = usize::from(self.meta);
        Ok(match self.ty {
            TINY | SHORT | LONG | LONGLONG | INT24 => {
                let n = match self.ty {
                    TINY => 1,
                    SHORT => 2,
                    INT24 => 3,
                    LONG => 4,
                    _ => 8,
                };
                let value = data.le(n)?;
                let shift = 64 - n * 8;
                let signed = ((value << shift) as i64) >> shift;
                self.integer(if self.unsigned {
                    value.into()
                } else {
                    signed.into()
                })?
            }
            FLOAT if width == 4 => Float(f32::from_bits(data.u32()?)),
            DOUBLE if width == 8 => Double(f64::from_bits(data.le(8)?)),
            VARCHAR | STRING | VAR_STRING => {
                let len = data.le(if width < 256 { 1 } else { 2 })? as usize;
                if len > width {
                    return Err(protocol("string exceeds MySQL column width"));
                }
                self.string(data.take(len)?)?
            }
            BIT => VarBinary(data.take(width)?.to_vec()),
            NEWDECIMAL => VarChar(decimal(data, width >> 8, width & 255)?),
            TINY_BLOB..=BLOB | GEOMETRY if (1..=4).contains(&width) => {
                let len = data.le(width)? as usize;
                self.string(data.take(len)?)?
            }
            _ => {
                return Err(protocol(format!(
                    "unsupported MySQL row type {} (metadata {})",
                    self.ty, self.meta
                )))
            }
        })
    }
}

fn bit(bitmap: &[u8], i: usize) -> bool {
    bitmap[i / 8] & (1 << (i % 8)) != 0
}

#[derive(Debug)]
struct TableMap {
    table: CdcTableId,
    columns: Vec<Column>,
    nullable: Vec<u8>,
}

impl TableMap {
    fn parse(data: &mut Bytes<'_>, table: CdcTableId, hints: &[Column]) -> Result<Self> {
        let count = data.packed()?;
        if !(1..=u16::MAX.into()).contains(&count) {
            return Err(protocol("invalid MySQL table map column count"));
        }
        let types = data.take(count)?;
        let mut metadata = Bytes(data.sized()?);
        let mut columns = Vec::with_capacity(count);
        for &ty in types {
            columns.push(Column::from_map(ty, &mut metadata)?);
        }
        metadata.finish()?;
        let nullable = data.take(count.div_ceil(8))?.to_vec();

        if hints.len() == count {
            for (column, hint) in columns.iter_mut().zip(hints) {
                column.unsigned = hint.unsigned;
                column.binary = hint.binary;
            }
        }
        // Optional TABLE_MAP metadata is a sequence of type/length/value
        // fields. Prefer it to today's schema when replaying older events.
        // SIGNEDNESS uses MSB-first bits over numeric columns only.
        while !data.0.is_empty() {
            let tag = data.byte()?;
            let mut field = Bytes(data.sized()?);
            match tag {
                1 => {
                    let numeric = columns.iter_mut().filter(|c| {
                        matches!(
                            c.ty,
                            TINY | SHORT | LONG | LONGLONG | INT24 | FLOAT | DOUBLE | NEWDECIMAL
                        )
                    });
                    for (i, c) in numeric.enumerate() {
                        let byte = field
                            .0
                            .get(i / 8)
                            .ok_or_else(|| protocol("truncated SIGNEDNESS bitmap"))?;
                        c.unsigned = byte & (0x80 >> (i % 8)) != 0;
                    }
                }
                2 | 3 => {
                    let mut strings: Vec<_> = columns
                        .iter_mut()
                        .filter(|c| matches!(c.ty, VARCHAR | VAR_STRING | STRING | BLOB))
                        .collect();
                    if tag == 2 {
                        let default = field.packed()?;
                        for col in &mut strings {
                            col.binary = default == 63;
                        }
                        while !field.0.is_empty() {
                            let idx = field.packed()?;
                            strings
                                .get_mut(idx)
                                .ok_or_else(|| protocol("bad MySQL charset index"))?
                                .binary = field.packed()? == 63;
                        }
                    } else {
                        for col in strings {
                            col.binary = field.packed()? == 63;
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(Self {
            table,
            columns,
            nullable,
        })
    }

    fn row(&self, data: &mut Bytes<'_>, present: &[u8], kind: RowKind) -> Result<RowData> {
        let count = (0..self.columns.len()).filter(|&i| bit(present, i)).count();
        if count == 0 {
            return Err(protocol("empty MySQL columns-present bitmap"));
        }
        let nulls = data.take(count.div_ceil(8))?;
        let mut fields = Vec::with_capacity(self.columns.len());
        let mut index = 0;
        for (i, col) in self.columns.iter().enumerate() {
            // Null bits are packed only for columns included in this image.
            if !bit(present, i) {
                fields.push(FieldValue::Null);
                continue;
            }
            fields.push(if bit(nulls, index) {
                if !bit(&self.nullable, i) {
                    return Err(protocol("NULL for non-nullable MySQL column"));
                }
                FieldValue::Null
            } else {
                col.value(data)?
            });
            index += 1;
        }
        Ok(RowData::with_kind(kind, fields))
    }

    fn rows(
        &self,
        data: &mut Bytes<'_>,
        event: u8,
        timestamp: i64,
        offset: &BinlogOffset,
    ) -> Result<Vec<CdcRecord>> {
        let count = data.packed()?;
        if count != self.columns.len() {
            return Err(protocol("MySQL row width differs from table map"));
        }
        let first = data.take(count.div_ceil(8))?;
        let kind = match event {
            WRITE_V1 | WRITE_V2 => RowKind::Insert,
            DELETE_V1 | DELETE_V2 => RowKind::Delete,
            _ => RowKind::UpdateBefore,
        };
        let second = if kind == RowKind::UpdateBefore {
            Some(data.take(first.len())?)
        } else {
            None
        };
        let mut records = Vec::new();
        let mut emit = |row| {
            records.push(CdcRecord {
                table: self.table.clone(),
                row,
                offset: offset.clone().into(),
                timestamp,
            })
        };
        if data.0.is_empty() {
            return Err(protocol("MySQL rows event contains no images"));
        }
        while !data.0.is_empty() {
            emit(self.row(data, first, kind)?);
            if let Some(after) = second {
                emit(self.row(data, after, RowKind::UpdateAfter)?);
            }
        }
        Ok(records)
    }
}

const QUERY: u8 = 2;
const ROTATE: u8 = 4;
const FORMAT_DESCRIPTION: u8 = 15;
const XID: u8 = 16;
const TABLE_MAP: u8 = 19;
const WRITE_V1: u8 = 23;
const UPDATE_V1: u8 = 24;
const DELETE_V1: u8 = 25;
const WRITE_V2: u8 = 30;
const UPDATE_V2: u8 = 31;
const DELETE_V2: u8 = 32;
const MARIADB_GTID: u8 = 162;
const EVENT_HEADER: usize = 19;
const STMT_END: u16 = 1;

fn crc32(bytes: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0; 256];
        let mut i = 0;
        while i < 256 {
            let mut crc = i as u32;
            let mut bit = 0;
            while bit < 8 {
                crc = (crc >> 1) ^ if crc & 1 != 0 { 0xedb8_8320 } else { 0 };
                bit += 1;
            }
            table[i] = crc;
            i += 1;
        }
        table
    };
    let mut crc = u32::MAX;
    for &byte in bytes {
        crc = (crc >> 8) ^ TABLE[(crc as u8 ^ byte) as usize];
    }
    !crc
}

struct Event<'a> {
    timestamp: i64,
    ty: u8,
    next: u32,
    flags: u16,
    body: Bytes<'a>,
}

impl<'a> Event<'a> {
    fn parse(packet: &'a [u8], checksum: &mut Option<bool>) -> Result<Self> {
        let raw = packet
            .strip_prefix(&[0])
            .ok_or_else(|| protocol("expected binlog OK marker"))?;
        let mut data = Bytes(raw);
        let timestamp = i64::from(data.u32()?) * 1000;
        let ty = data.byte()?;
        let _server_id = data.u32()?;
        let len = data.u32()? as usize;
        let next = data.u32()?;
        let flags = data.u16()?;
        if len != raw.len() {
            return Err(protocol("incorrect MySQL binlog event length"));
        }
        if ty == FORMAT_DESCRIPTION {
            let mut description = Bytes(data.0);
            let version = description.u16()?;
            description.take(50 + 4)?; // server version and creation time
            if version != 4 || usize::from(description.byte()?) != EVENT_HEADER {
                return Err(protocol("expected binlog v4 with a 19-byte event header"));
            }
            // Even a checksum-aware server with NONE reserves four bytes
            // following the descriptor's algorithm byte.
            let rest = description.0;
            if rest.len() < 5 {
                return Err(protocol("missing binlog checksum descriptor"));
            }
            *checksum = Some(match rest[rest.len() - 5] {
                0 => false,
                1 => true,
                _ => return Err(protocol("unsupported binlog checksum algorithm")),
            });
        }
        // The artificial rotate on connection precedes the FDE. Recognize its
        // optional checksum by value, without swallowing part of the filename.
        if *checksum == Some(true) || (checksum.is_none() && ty == ROTATE) {
            if data.0.len() < 4 {
                return Err(protocol("truncated MySQL event checksum"));
            }
            let (content, trailer) = raw.split_at(len - 4);
            let expected = u32::from_le_bytes(trailer.try_into().unwrap());
            let actual = if ty == FORMAT_DESCRIPTION && flags & 1 != 0 {
                // LOG_EVENT_BINLOG_IN_USE_F can change after writing the CRC.
                let mut header = content.to_vec();
                header[17] &= !1;
                crc32(&header)
            } else {
                crc32(content)
            };
            if expected == actual {
                data = Bytes(&content[EVENT_HEADER..]);
            } else if *checksum == Some(true) {
                return Err(protocol(format!(
                    "binlog CRC32 mismatch for event {ty} at {next}"
                )));
            }
        }
        Ok(Self {
            timestamp,
            ty,
            next,
            flags,
            body: data,
        })
    }
}

fn query_statement<'a>(data: &mut Bytes<'a>) -> Result<&'a [u8]> {
    data.take(8)?; // thread ID and execution time
    let schema_len = data.byte()?;
    data.u16()?; // error code
    let status_len = data.u16()?;
    data.take(usize::from(status_len) + usize::from(schema_len) + 1)?;
    Ok(data.0.trim_ascii())
}

fn map_name<'a>(data: &mut Bytes<'a>) -> Result<&'a str> {
    let name = utf8(data.sized()?)?;
    if data.byte()? != 0 {
        return Err(protocol("missing NUL after MySQL table map name"));
    }
    Ok(name)
}

#[derive(Default)]
struct ColumnCatalog {
    sql: Option<Connection>,
    columns: BTreeMap<CdcTableId, Vec<Column>>,
}

impl ColumnCatalog {
    fn lookup(&mut self, table: &CdcTableId) -> Result<&[Column]> {
        if let Some(sql) = &mut self.sql {
            if !self.columns.contains_key(table) {
                let columns = sql.column_hints(&table.database, &table.table)?;
                self.columns.insert(table.clone(), columns);
            }
        }
        Ok(self.columns.get(table).map_or(&[], Vec::as_slice))
    }
}

struct BinlogDecoder {
    filter: Option<(String, String)>,
    catalog: ColumnCatalog,
    tables: HashMap<u64, Option<TableMap>>,
    checksum: Option<bool>,
    cursor: BinlogOffset,
    committed: BinlogOffset,
    in_transaction: bool,
    pending: Vec<CdcRecord>,
}

impl BinlogDecoder {
    fn new(offset: BinlogOffset, filter: Option<(String, String)>) -> Self {
        Self {
            filter,
            catalog: ColumnCatalog::default(),
            tables: HashMap::new(),
            checksum: None,
            cursor: offset.clone(),
            committed: offset,
            in_transaction: false,
            pending: Vec::new(),
        }
    }

    fn commit(&mut self) -> Vec<CdcRecord> {
        self.in_transaction = false;
        self.tables.clear();
        self.committed = self.cursor.clone();
        std::mem::take(&mut self.pending)
    }

    fn decode(&mut self, packet: &[u8]) -> Result<Vec<CdcRecord>> {
        let Event {
            timestamp,
            ty,
            next,
            flags,
            mut body,
        } = Event::parse(packet, &mut self.checksum)?;
        if ty == ROTATE {
            if self.in_transaction || !self.pending.is_empty() {
                return Err(protocol("binlog rotation inside a transaction"));
            }
            let position = body.le(8)?;
            let file = utf8(body.0)?;
            if position < 4 || file.is_empty() || file.contains('\0') {
                return Err(protocol("invalid MySQL rotate target"));
            }
            self.cursor = BinlogOffset {
                file: file.into(),
                position,
                gtid_set: None,
            };
            return Ok(self.commit());
        }
        if next != 0 {
            self.cursor.position = u64::from(next);
        } else if flags & 0x20 == 0 && !matches!(ty, FORMAT_DESCRIPTION | 27 | 41 | 163) {
            // MariaDB 11.4+ can leave end_log_pos zero for cached events.
            // Artificial events, replayed descriptions and heartbeats occupy
            // no space at the requested position.
            self.cursor.position = self
                .cursor
                .position
                .checked_add((packet.len() - 1) as u64)
                .ok_or_else(|| protocol("binlog position overflow"))?;
        }
        match ty {
            FORMAT_DESCRIPTION => self.tables.clear(),
            MARIADB_GTID => {
                body.take(12)?;
                self.in_transaction = body.byte()? & 1 == 0; // !FL_STANDALONE
            }
            QUERY => {
                let sql = query_statement(&mut body)?;
                if sql.eq_ignore_ascii_case(b"BEGIN") {
                    self.in_transaction = true;
                } else if sql.eq_ignore_ascii_case(b"COMMIT") {
                    return Ok(self.commit());
                } else if sql.eq_ignore_ascii_case(b"ROLLBACK") {
                    self.pending.clear();
                    return Ok(self.commit());
                } else if !self.in_transaction && self.catalog.sql.is_some() {
                    // A standalone statement can change a table's definition.
                    self.catalog.columns.clear();
                }
            }
            XID => {
                body.le(8)?;
                body.finish()?;
                return Ok(self.commit());
            }
            TABLE_MAP => {
                let id = body.le(6)?;
                body.u16()?;
                let db = map_name(&mut body)?;
                let table = map_name(&mut body)?;
                let selected = self
                    .filter
                    .as_ref()
                    .is_none_or(|(d, t)| d == db && t == table);
                let mapping = if selected {
                    let table = table_id(db, table);
                    let hints = self.catalog.lookup(&table)?;
                    Some(TableMap::parse(&mut body, table, hints)?)
                } else {
                    None
                };
                self.tables.insert(id, mapping);
            }
            WRITE_V1 | UPDATE_V1 | DELETE_V1 | WRITE_V2 | UPDATE_V2 | DELETE_V2 => {
                let id = body.le(6)?;
                let row_flags = body.u16()?;
                if ty >= WRITE_V2 {
                    let extra = body
                        .u16()?
                        .checked_sub(2)
                        .ok_or_else(|| protocol("invalid v2 rows extra data length"))?;
                    body.take(usize::from(extra))?;
                }
                let mapping = self
                    .tables
                    .get(&id)
                    .ok_or_else(|| protocol(format!("missing MySQL table map {id}")))?;
                if let Some(table) = mapping {
                    self.pending
                        .extend(table.rows(&mut body, ty, timestamp, &self.cursor)?);
                }
                if row_flags & STMT_END != 0 {
                    self.tables.clear();
                    // Standalone row statements have no terminating XID.
                    if !self.in_transaction {
                        return Ok(self.commit());
                    }
                }
            }
            // Never silently checkpoint past unsupported row encodings.
            20..=22 | 39 | 40 | 166..=171 => {
                return Err(protocol(format!("unsupported MySQL binlog event {ty}")));
            }
            _ => {} // e.g. annotations, GTID lists and heartbeats
        }
        Ok(Vec::new())
    }
}

/// A blocking binlog dump. A timeout preserves both an incomplete packet and
/// uncommitted row images. After an error, start a new stream at the checkpoint.
pub struct RealMySqlCdcStream {
    wire: Option<Connection>,
    decoder: BinlogDecoder,
}

impl RealMySqlCdcStream {
    /// Return the next matching transaction or standalone statement, or an
    /// empty vector if the deadline expires without a complete delivery.
    pub fn next_transaction_or_events(&mut self, timeout: Duration) -> Result<Vec<CdcRecord>> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| invalid("invalid binlog timeout"))?;
        let mut wire = self.wire.take().ok_or_else(|| {
            RhError::new(
                ErrorCode::State,
                "MySQL stream failed, restore from checkpoint",
            )
        })?;
        let mut records = Vec::new();
        while Instant::now() < deadline {
            let Some(packet) = wire.receive(Some(deadline))? else {
                break;
            };
            if is_eof(&packet) {
                return Err(protocol("unexpected end of MySQL binlog dump"));
            }
            records = self.decoder.decode(&packet)?;
            if !records.is_empty() {
                break;
            }
        }
        self.wire = Some(wire);
        Ok(records)
    }

    pub fn checkpoint(&self) -> BinlogOffset {
        self.decoder.committed.clone()
    }

    pub fn close(self) -> Result<()> {
        if let Some(wire) = self.wire {
            wire.socket.get_ref().shutdown(Shutdown::Both)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cdc::CdcOffset;
    use flink_table_common::{FieldValue::*, RowKind::*};

    #[test]
    fn packet_framing_and_partial_read_timeout() -> Result<()> {
        let mut packets = Packets::default();
        let mut wire = Vec::new();
        packets.send(&mut wire, b"\x03SELECT 1")?;
        packets.send(&mut wire, b"\0")?;
        assert_eq!(wire, b"\x09\0\0\0\x03SELECT 1\x01\0\0\x01\0");
        let mut reader = Packets::default();
        let mut input = wire.as_slice();
        for n in [2, 5] {
            let (mut part, rest) = input.split_at(n);
            let err = reader
                .read(|buf| {
                    if part.is_empty() {
                        Err(ErrorKind::TimedOut.into())
                    } else {
                        part.read(buf)
                    }
                })
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::TimedOut);
            input = rest;
        }
        assert_eq!(reader.read(|buf| input.read(buf))?, b"\x03SELECT 1");
        assert_eq!(reader.read(|buf| input.read(buf))?, [0]);
        assert!(input.is_empty());
        let mut bad = &b"\x01\0\0\x03\0"[..];
        assert!(reader.read(|buf| bad.read(buf)).is_err());
        let mut packed = Bytes(b"\xfc\xfb\0\xfd\0\0\x01\xfe\0\0\0\x01\0\0\0\0");
        assert_eq!(packed.packed()?, 251);
        assert_eq!(packed.packed()?, 65536);
        assert_eq!(packed.packed()?, 1 << 24);
        packed.finish()
    }

    #[test]
    fn handshake_v10_response_and_native_password() -> Result<()> {
        let caps = PROTOCOL_41
            | LONG_PASSWORD
            | PLUGIN_AUTH
            | SECURE_CONNECTION
            | TRANSACTIONS
            | CONNECT_WITH_DB;
        let mut packet = b"\x0a11.8.9-MariaDB\0\x04\x03\x02\x0112345678\0".to_vec();
        packet.extend((caps as u16).to_le_bytes());
        packet.extend([45, 2, 0]);
        packet.extend(((caps >> 16) as u16).to_le_bytes());
        packet.push(21);
        packet.extend([0; 10]);
        packet.extend(b"901234567890\0mysql_native_password\0");
        let greeting = MySqlHandshakeV10::parse(&packet)?;
        assert_eq!(greeting.server_version, "11.8.9-MariaDB");
        assert_eq!(greeting.connection_id, 0x01020304);
        assert_eq!(greeting.capabilities, caps);
        assert_eq!(greeting.charset, 45);
        assert_eq!(greeting.status_flags, 2);
        assert_eq!(greeting.auth_plugin, NATIVE);
        assert_eq!(greeting.auth_data, b"12345678901234567890");
        let response = greeting.response("root", "password", Some("db"))?;
        assert_eq!(response[..4], caps.to_le_bytes());
        assert_eq!(&response[32..38], b"root\0\x14");
        assert_eq!(
            flink_filesystems::crypto::hex(&response[38..58]),
            "1957dce2724282e018f40d905824cb6361f88d41"
        );
        assert_eq!(&response[58..], b"db\0mysql_native_password\0");
        let empty = greeting.response("root", "", None)?;
        assert_eq!(&empty[32..], b"root\0\0mysql_native_password\0");
        assert_eq!(empty[..4], (caps & !CONNECT_WITH_DB).to_le_bytes());
        assert!(MySqlHandshakeV10::parse(&packet[..20]).is_err());
        assert_eq!(
            register_slave(13307, "host", "u", "p", 3306)?,
            b"\xfb\x33\0\0\x04host\x01u\x01p\xea\x0c\0\0\0\0\0\0\0\0"
        );
        assert_eq!(
            dump_request(13307, &start())?,
            b"\x04\0\0\0\0\0\xfb\x33\0\0bin.000001"
        );
        Ok(())
    }

    #[test]
    fn column_definitions_and_text_rows() -> Result<()> {
        let mut columns = Vec::new();
        for ty in [
            TINY, SHORT, LONG, LONGLONG, FLOAT, DOUBLE, STRING, VAR_STRING, NEWDECIMAL, BIT, BLOB,
            LONG,
        ] {
            let mut def = b"\x03def\0\0\0\x01x\0\x0c".to_vec();
            def.extend([
                if ty == BLOB { 63 } else { 45 },
                0,
                64,
                0,
                0,
                0,
                ty,
                0,
                0,
                0,
                0,
                0,
            ]);
            columns.push(Column::definition(&def)?);
        }
        let packet = b"\x02-1\x012\x013\x014\x035.5\x046.25\x01A\0\x047.80\x01\x81\x02\xff\0\xfb";
        let row = text_row(&columns, packet)?;
        assert_eq!(
            row.fields,
            [
                TinyInt(-1),
                SmallInt(2),
                Int(3),
                BigInt(4),
                Float(5.5),
                Double(6.25),
                VarChar("A".into()),
                VarChar(String::new()),
                VarChar("7.80".into()),
                VarBinary(vec![0x81]),
                VarBinary(vec![255, 0]),
                Null,
            ]
        );
        assert!(text_row(&columns, &packet[..packet.len() - 1]).is_err());
        assert!(!is_eof(b"\xfe\0\0\0\0\0\0\0\0"));
        let err = server_error(b"\x28\x04#42000bad query");
        assert_eq!(err.code, ErrorCode::State);
        assert!(err.message.contains("1064") && err.message.contains("bad query"));
        Ok(())
    }

    fn start() -> BinlogOffset {
        BinlogOffset {
            file: "bin.000001".into(),
            position: 4,
            gtid_set: None,
        }
    }

    fn event(ty: u8, next: u32, body: &[u8], checksum: bool) -> Vec<u8> {
        let mut packet = vec![0];
        let size = EVENT_HEADER + body.len() + if checksum { 4 } else { 0 };
        packet.extend(123u32.to_le_bytes());
        packet.push(ty);
        packet.extend(13306u32.to_le_bytes());
        packet.extend((size as u32).to_le_bytes());
        packet.extend(next.to_le_bytes());
        packet.extend(0u16.to_le_bytes());
        packet.extend(body);
        if checksum {
            packet.extend(crc32(&packet[1..]).to_le_bytes());
        }
        packet
    }

    fn description(algorithm: u8) -> Vec<u8> {
        let mut body = vec![4, 0];
        body.extend(b"8.0.42");
        body.resize(56, 0);
        body.push(19);
        body.extend([0; 40]);
        body.push(algorithm);
        event(FORMAT_DESCRIPTION, 0, &body, true)
    }

    #[test]
    fn format_description_crc32_and_rotate() -> Result<()> {
        assert_eq!(crc32(b"123456789"), 0xcbf43926);
        let mut decoder = BinlogDecoder::new(start(), None);
        let mut rotate = 456u64.to_le_bytes().to_vec();
        rotate.extend(b"bin.000002");
        decoder.decode(&event(ROTATE, 0, &rotate, true))?;
        assert_eq!(decoder.committed.file, "bin.000002");
        assert_eq!(decoder.committed.position, 456);
        decoder.decode(&description(1))?;
        assert_eq!(decoder.checksum, Some(true));
        assert_eq!(decoder.cursor.position, 456);
        let mut corrupt = event(XID, 490, &[0; 8], true);
        corrupt[20] ^= 1;
        assert!(decoder
            .decode(&corrupt)
            .unwrap_err()
            .message
            .contains("CRC32"));
        assert_eq!(decoder.committed.position, 456);
        rotate = 4u64.to_le_bytes().to_vec();
        rotate.extend(b"bin.000003");
        decoder.decode(&event(ROTATE, 0, &rotate, true))?;
        assert_eq!(decoder.committed.file, "bin.000003");
        assert_eq!(decoder.committed.position, 4);
        decoder.decode(&description(0))?;
        assert_eq!(decoder.checksum, Some(false));
        decoder.decode(&event(XID, 260, &[0; 8], false))?;
        assert_eq!(decoder.committed.position, 260);
        assert!(decoder.decode(&description(2)).is_err());
        let mut wrong = description(1);
        wrong[20 + 56] = 18;
        assert!(decoder.decode(&wrong).is_err());
        Ok(())
    }

    const ID: [u8; 6] = [1, 2, 3, 4, 5, 6];

    fn map(types: &[u8], metadata: &[u8]) -> Vec<u8> {
        let mut body = ID.to_vec();
        body.extend(b"\0\0\x02db\0\x06orders\0");
        body.push(types.len() as u8);
        body.extend(types);
        body.push(metadata.len() as u8);
        body.extend(metadata);
        body.extend(vec![0xff; types.len().div_ceil(8)]);
        body
    }

    fn rows(ty: u8, next: u32, images: &[u8]) -> Vec<u8> {
        let mut body = ID.to_vec();
        body.extend(STMT_END.to_le_bytes());
        if ty >= WRITE_V2 {
            body.extend([4, 0, 0xab, 0xcd]); // length includes its own two bytes
        }
        body.extend(images);
        event(ty, next, &body, true)
    }

    fn binlog(record: &CdcRecord) -> &BinlogOffset {
        let CdcOffset::MySql(offset) = &record.offset else {
            panic!("expected a MySQL offset")
        };
        offset
    }

    #[test]
    fn table_map_write_update_delete_v2_and_xid() -> Result<()> {
        let mut decoder = BinlogDecoder::new(start(), None);
        decoder.decode(&description(1))?;
        let mut begin = vec![0; 14];
        begin.extend(b"BEGIN");
        decoder.decode(&event(QUERY, 160, &begin, true))?;
        let body = map(&[LONG, VARCHAR, VARCHAR], &[64, 0, 44, 1]);
        decoder.decode(&event(TABLE_MAP, 200, &body, true))?;
        let mapping = decoder.tables[&0x0605_0403_0201].as_ref().unwrap();
        assert_eq!(mapping.table, table_id("db", "orders"));
        assert_eq!(mapping.columns[1].meta, 64);
        assert_eq!(mapping.columns[2].meta, 300);
        let mut insert = vec![3, 7, 0, 1, 0, 0, 0, 1, b'A', 4, 1];
        insert.extend([b'x'; 260]);
        insert.extend([4, 2, 0, 0, 0, 1, b'B']); // NULL long string
        assert!(decoder.decode(&rows(WRITE_V2, 550, &insert))?.is_empty());
        decoder.decode(&event(TABLE_MAP, 600, &body, true))?;
        // The first image omits column 1. Column 2 has null-bit index 1.
        let update = [3, 5, 7, 2, 2, 0, 0, 0, 0, 2, 0, 0, 0, 1, b'C', 1, 0, b'!'];
        assert!(decoder.decode(&rows(UPDATE_V2, 680, &update))?.is_empty());
        decoder.decode(&event(TABLE_MAP, 730, &body, true))?;
        assert!(decoder
            .decode(&rows(DELETE_V2, 800, &[3, 7, 6, 2, 0, 0, 0]))?
            .is_empty());
        assert_eq!(decoder.committed, start());
        let records = decoder.decode(&event(XID, 831, &[0; 8], true))?;
        let expected = [
            (
                Insert,
                550,
                vec![Int(1), VarChar("A".into()), VarChar("x".repeat(260))],
            ),
            (Insert, 550, vec![Int(2), VarChar("B".into()), Null]),
            (UpdateBefore, 680, vec![Int(2), Null, Null]),
            (
                UpdateAfter,
                680,
                vec![Int(2), VarChar("C".into()), VarChar("!".into())],
            ),
            (Delete, 800, vec![Int(2), Null, Null]),
        ];
        assert_eq!(records.len(), expected.len());
        for (record, (kind, pos, fields)) in records.iter().zip(expected) {
            assert_eq!(record.table, table_id("db", "orders"));
            assert_eq!(record.row, RowData::with_kind(kind, fields));
            assert_eq!(record.timestamp, 123000);
            assert_eq!(binlog(record).position, pos);
            assert_eq!(binlog(record).file, "bin.000001");
        }
        assert_eq!(decoder.committed.position, 831);
        Ok(())
    }

    #[test]
    fn v1_rows_filtering_and_zero_end_positions() -> Result<()> {
        let mut decoder = BinlogDecoder::new(start(), Some(("db".into(), "orders".into())));
        decoder.decode(&description(1))?;
        let mut mapping = map(&[TINY], &[]);
        mapping[13] = b'x'; // different table
        decoder.decode(&event(TABLE_MAP, 200, &mapping, true))?;
        assert!(decoder
            .decode(&rows(WRITE_V1, 240, &[1, 1, 0, 3]))?
            .is_empty());
        assert_eq!(decoder.committed.position, 240);
        decoder.decode(&event(MARIADB_GTID, 280, &[0; 19], true))?;
        let mut pos = 280;
        for (ty, bytes) in [
            (WRITE_V1, &[1, 1, 0, 3][..]),
            (UPDATE_V1, &[1, 1, 1, 0, 3, 0, 4]),
            (DELETE_V1, &[1, 1, 0, 4]),
        ] {
            let mapping = event(TABLE_MAP, 0, &map(&[TINY], &[]), true);
            let packet = rows(ty, 0, bytes);
            pos += (mapping.len() + packet.len() - 2) as u64;
            decoder.decode(&mapping)?;
            assert!(decoder.decode(&packet)?.is_empty());
            assert_eq!(decoder.cursor.position, pos);
            assert_eq!(decoder.committed.position, 240);
        }
        let records = decoder.decode(&event(XID, 0, &[0; 8], true))?;
        assert_eq!(
            records.iter().map(CdcRecord::kind).collect::<Vec<_>>(),
            [Insert, UpdateBefore, UpdateAfter, Delete]
        );
        assert_eq!(records[2].row.fields, [TinyInt(4)]);
        assert_eq!(decoder.committed.position, pos + 31);
        Ok(())
    }

    #[test]
    fn binary_columns_decimal_bit_and_long_char() -> Result<()> {
        let types = [
            TINY, SHORT, LONG, LONGLONG, INT24, FLOAT, DOUBLE, BIT, NEWDECIMAL, BLOB, BLOB,
            VAR_STRING, STRING,
        ];
        let metadata = [4, 8, 1, 1, 7, 2, 2, 1, 50, 0, 0xee, 44];
        let mut body = map(&types, &metadata);
        body.extend([3, 4, 63, 45, 45, 45]); // BLOB, TEXT, VARCHAR, CHAR
        let mapping = TableMap::parse(&mut Bytes(&body[20..]), table_id("db", "orders"), &[])?;
        let mut image = vec![0, 0, 255];
        image.extend((-112i16).to_le_bytes());
        image.extend(i32::MIN.to_le_bytes());
        image.extend(i64::MIN.to_le_bytes());
        image.extend([0xfe, 0xff, 0xff]);
        image.extend(1.25f32.to_le_bytes());
        image.extend((-3.5f64).to_le_bytes());
        image.extend([1, 128, 0x7f, 0xcf, 0xc6, 0xbc]);
        image.extend(b"\x02\0\xff\xfe\x03foo\x01z\x03\0bar");
        let mut data = Bytes(&image);
        let row = mapping.row(&mut data, &[255, 31], Insert)?;
        data.finish()?;
        assert_eq!(
            row.fields,
            [
                TinyInt(-1),
                SmallInt(-112),
                Int(i32::MIN),
                BigInt(i64::MIN),
                Int(-2),
                Float(1.25),
                Double(-3.5),
                VarBinary(vec![1, 128]),
                VarChar("-12345.67".into()),
                VarBinary(vec![255, 254]),
                VarChar("foo".into()),
                VarChar("z".into()),
                VarChar("bar".into()),
            ]
        );
        assert_eq!(decimal(&mut Bytes(&[0x80, 0x05]), 4, 4)?, "0.0005");
        assert_eq!(
            decimal(&mut Bytes(&[0x81, 0, 0, 0, 2, 0, 0, 0, 3, 4]), 20, 10)?,
            "1000000002.0000000034"
        );
        assert!(decimal(&mut Bytes(&[0xff]), 2, 0).is_err());
        let mut metadata = Bytes(&[3, 5, 6]);
        for ty in [TIME2, DATETIME2, TIMESTAMP2] {
            Column::from_map(ty, &mut metadata)?;
        }
        metadata.finish()
    }

    struct TestDatabase {
        sql: RealMySqlCdcClient,
        name: String,
    }

    impl Drop for TestDatabase {
        fn drop(&mut self) {
            let result = self.sql.query(&format!("DROP DATABASE `{}`", self.name));
            if !std::thread::panicking() {
                result.expect("drop MySQL integration database");
            }
        }
    }

    fn order(kind: RowKind, id: i64, customer: &str, amount: i32, note: Option<&str>) -> RowData {
        RowData::with_kind(
            kind,
            vec![
                BigInt(id),
                VarChar(customer.into()),
                Int(amount),
                note.map_or(Null, |s| VarChar(s.into())),
            ],
        )
    }

    fn check_transaction(
        stream: &mut RealMySqlCdcStream,
        table: &CdcTableId,
        expected: &[RowData],
    ) -> Result<BinlogOffset> {
        let previous = stream.checkpoint();
        let records = stream.next_transaction_or_events(Duration::from_secs(5))?;
        assert_eq!(records.len(), expected.len(), "{records:?}");
        let mut last = previous.position;
        for (record, row) in records.iter().zip(expected) {
            assert_eq!(&record.table, table);
            assert_eq!(&record.row, row);
            assert!(record.timestamp > 0);
            let offset = binlog(record);
            assert_eq!(offset.file, previous.file);
            assert_eq!(offset.gtid_set, None);
            if row.kind == UpdateAfter {
                assert_eq!(offset.position, last);
            } else {
                assert!(offset.position > last, "{offset:?} after {last}");
            }
            last = offset.position;
        }
        let saved = stream.checkpoint();
        assert_eq!(saved.file, previous.file);
        assert!(saved.position > last, "{saved:?} after {last}");
        eprintln!(
            "Row image positions {:?}, committed at {saved:?}",
            records
                .iter()
                .map(|r| binlog(r).position)
                .collect::<Vec<_>>()
        );
        Ok(saved)
    }

    fn check_live_column_types(addr: &str, db: &str) -> Result<()> {
        let mut sql = RealMySqlCdcClient::connect_with_database(addr, "root", "", Some(db))?;
        assert!(matches!(
            sql.query("SELECT * FROM missing_table"),
            Err(e) if e.code == ErrorCode::State && e.message.contains("1146")
        ));
        sql.query(
            "CREATE TABLE typed_values (
            id INT PRIMARY KEY, a TINYINT, b SMALLINT, c MEDIUMINT, d INT UNSIGNED,
            e FLOAT, f DOUBLE, g BIT(9), h DECIMAL(20,10), i CHAR(80), j BLOB,
            k TEXT, l VARBINARY(32)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        )?;
        let initial = sql.current_offset()?;
        let mut stream = sql.start_binlog_stream(
            initial.clone(),
            Some((db.to_owned(), "typed_values".into())),
        )?;
        assert!(stream
            .next_transaction_or_events(Duration::from_millis(50))?
            .is_empty());
        assert_eq!(stream.checkpoint(), initial);
        sql.query(
            "INSERT INTO typed_values VALUES (
            1, -7, -311, -70000, 4294967295, 1.25, -3.5, b'110000000',
            -1000000002.0000000034, 'café', X'ff00', 'text', X'fe01')",
        )?;
        let expected = [RowData::insert(vec![
            Int(1),
            TinyInt(-7),
            SmallInt(-311),
            Int(-70000),
            BigInt(4294967295),
            Float(1.25),
            Double(-3.5),
            VarBinary(vec![1, 128]),
            VarChar("-1000000002.0000000034".into()),
            VarChar("café".into()),
            VarBinary(vec![255, 0]),
            VarChar("text".into()),
            VarBinary(vec![254, 1]),
        ])];
        assert_eq!(sql.query("SELECT * FROM typed_values")?, expected);
        let id = table_id(db, "typed_values");
        let saved = check_transaction(&mut stream, &id, &expected)?;
        assert_eq!(saved, sql.current_offset()?);
        stream.close()?;
        let mut stream = sql.start_binlog_stream(initial, None)?;
        assert_eq!(check_transaction(&mut stream, &id, &expected)?, saved);
        stream.close()
    }

    #[test]
    fn test_real_mysql_binlog_row_cdc_snapshot_incremental_and_restore() -> Result<()> {
        let addr = match std::env::var("M14_REAL_MYSQL_ADDR") {
            Ok(addr) => addr,
            Err(std::env::VarError::NotPresent) => {
                packet_framing_and_partial_read_timeout()?;
                handshake_v10_response_and_native_password()?;
                column_definitions_and_text_rows()?;
                format_description_crc32_and_rotate()?;
                table_map_write_update_delete_v2_and_xid()?;
                v1_rows_filtering_and_zero_end_positions()?;
                return binary_columns_decimal_bit_and_long_char();
            }
            Err(e) => return Err(invalid(e.to_string())),
        };
        let mut sql = RealMySqlCdcClient::connect(&addr, "root", "")?.with_server_id(13307);
        eprintln!(
            "MySQL protocol v10, server {}",
            sql.handshake().server_version
        );
        let db = format!(
            "m14_cdc_db_{}_{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        sql.query(&format!("CREATE DATABASE `{db}`"))?;
        let mut objects = TestDatabase {
            sql,
            name: db.clone(),
        };
        let sql = &mut objects.sql;
        let name = qualified(&db, "orders")?;
        let table = table_id(&db, "orders");
        let filter = Some((db.clone(), "orders".to_owned()));
        // Length prefixes depend on the maximum byte width. With utf8mb4,
        // VARCHAR(64) would already require a two-byte length.
        sql.query(&format!(
            "CREATE TABLE {name} (id BIGINT PRIMARY KEY, customer VARCHAR(64),
             amount INT, note VARCHAR(300)) ENGINE=InnoDB DEFAULT CHARSET=ascii"
        ))?;
        sql.query(&format!(
            "INSERT INTO {name} VALUES (1,'Ada',10,'first'),(2,'Ben',20,NULL)"
        ))?;
        let (mut snapshot, watermark) = sql.snapshot_and_watermark(&db, "orders")?;
        assert_eq!(snapshot.len(), 2);
        assert!(!watermark.file.is_empty() && watermark.position > 4);
        assert_eq!(watermark.gtid_set, None);
        assert_eq!(sql.current_offset()?, watermark);
        eprintln!("{} snapshot rows at {watermark:?}", snapshot.len());
        snapshot.sort_by_key(|record| record.row.fields[0].as_i64());
        for (record, expected) in snapshot.iter().zip([
            order(Insert, 1, "Ada", 10, Some("first")),
            order(Insert, 2, "Ben", 20, None),
        ]) {
            assert_eq!(record.table, table);
            assert_eq!(record.row, expected);
            assert_eq!(binlog(record), &watermark);
        }

        let long_note = "x".repeat(270);
        sql.query("BEGIN")?;
        sql.query(&format!(
            "INSERT INTO {name} VALUES (3,'Cy',-30,REPEAT('x',270))"
        ))?;
        sql.query(&format!(
            "UPDATE {name} SET amount=11, customer='Ada L' WHERE id=1"
        ))?;
        sql.query(&format!("DELETE FROM {name} WHERE id=2"))?;
        sql.query("COMMIT")?;
        let mut stream = sql.start_binlog_stream(watermark.clone(), filter.clone())?;
        assert_eq!(stream.checkpoint(), watermark);
        let saved = check_transaction(
            &mut stream,
            &table,
            &[
                order(Insert, 3, "Cy", -30, Some(&long_note)),
                order(UpdateBefore, 1, "Ada", 10, Some("first")),
                order(UpdateAfter, 1, "Ada L", 11, Some("first")),
                order(Delete, 2, "Ben", 20, None),
            ],
        )?;
        assert_eq!(saved, sql.current_offset()?);
        stream.close()?;

        // Two independent commits while disconnected. The first must appear
        // exactly once and the update must retain its complete before image.
        sql.query(&format!("INSERT INTO {name} VALUES (4,'Dee',40,'')"))?;
        let inserted = sql.current_offset()?;
        sql.query(&format!(
            "UPDATE {name} SET amount=33, note=NULL WHERE id=3"
        ))?;
        let updated = sql.current_offset()?;
        let restored: BinlogOffset =
            serde_json::from_slice(&serde_json::to_vec(&saved).unwrap()).unwrap();
        let mut stream = sql.start_binlog_stream(restored, filter)?;
        assert_eq!(stream.checkpoint(), saved);
        assert_eq!(
            check_transaction(
                &mut stream,
                &table,
                &[order(Insert, 4, "Dee", 40, Some(""))]
            )?,
            inserted
        );
        assert_eq!(
            check_transaction(
                &mut stream,
                &table,
                &[
                    order(UpdateBefore, 3, "Cy", -30, Some(&long_note)),
                    order(UpdateAfter, 3, "Cy", 33, None),
                ]
            )?,
            updated
        );
        assert!(stream
            .next_transaction_or_events(Duration::from_millis(100))?
            .is_empty());
        assert_eq!(stream.checkpoint(), updated);
        stream.close()?;
        check_live_column_types(&addr, &db)?;
        drop(objects);
        Ok(())
    }
}

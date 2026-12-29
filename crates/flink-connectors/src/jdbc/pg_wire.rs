//! Synchronous PostgreSQL v3 startup and simple queries over a plain TCP socket.
//! Only use cleartext passwords on a trusted connection.

use crate::common::invalid;
use flink_table_common::{FieldValue, RowData};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::BTreeMap,
    fmt::Write as _,
    io::{BufReader, Read, Write},
    net::TcpStream,
    time::Duration,
};

const PROTOCOL_V3: i32 = 196608;
const MAX_MESSAGE_LEN: i32 = 128 * 1024 * 1024;

#[derive(Clone)]
pub struct PgConfig {
    pub addr: String,
    pub user: String,
    pub database: String,
    pub password: Option<String>,
    /// Additional StartupMessage parameters, e.g. `replication=database`.
    pub extra_params: BTreeMap<String, String>,
}

impl PgConfig {
    pub fn new(
        addr: impl Into<String>,
        user: impl Into<String>,
        database: impl Into<String>,
    ) -> Self {
        Self {
            addr: addr.into(),
            user: user.into(),
            database: database.into(),
            password: None,
            extra_params: BTreeMap::from([("client_encoding".into(), "UTF8".into())]),
        }
    }

    pub(super) fn startup_message(&self) -> Result<Vec<u8>> {
        let mut buf = vec![0; 4];
        buf.extend(PROTOCOL_V3.to_be_bytes());
        for value in ["user", &self.user, "database", &self.database] {
            push_string(&mut buf, value)?;
        }
        for (key, value) in &self.extra_params {
            if matches!(key.as_str(), "" | "user" | "database") {
                return Err(invalid("invalid extra PostgreSQL startup parameter"));
            }
            push_string(&mut buf, key)?;
            push_string(&mut buf, value)?;
        }
        buf.push(0);
        let len = message_len(buf.len())?;
        buf[..4].copy_from_slice(&len.to_be_bytes());
        Ok(buf)
    }

    pub(super) fn password_message(&self) -> Result<Vec<u8>> {
        let password = self.password.as_deref().ok_or_else(|| {
            invalid("PostgreSQL requested a cleartext password but none was provided")
        })?;
        string_message(b'p', password)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgColumn {
    pub name: String,
    pub type_oid: u32,
}

#[derive(Debug, Default, PartialEq)]
pub struct PgQueryResult {
    pub columns: Vec<PgColumn>,
    pub rows: Vec<RowData>,
    pub command_tag: String,
}

fn protocol(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Serialization, message)
}

fn message_len(n: usize) -> Result<i32> {
    i32::try_from(n).map_err(|_| invalid("PostgreSQL message too large"))
}

fn push_string(buf: &mut Vec<u8>, value: &str) -> Result<()> {
    if value.contains('\0') {
        return Err(invalid("NUL in PostgreSQL string"));
    }
    buf.extend(value.as_bytes());
    buf.push(0);
    Ok(())
}

fn string_message(tag: u8, value: &str) -> Result<Vec<u8>> {
    let mut buf = vec![tag];
    buf.extend(message_len(value.len() + 5)?.to_be_bytes());
    push_string(&mut buf, value)?;
    Ok(buf)
}

/// Quoting with an explicit escape string works with either setting of
/// standard_conforming_strings.
pub fn sql_literal(value: &FieldValue) -> Result<String> {
    use FieldValue::*;
    Ok(match value {
        Null => "NULL".into(),
        Boolean(v) => v.to_string(),
        TinyInt(v) => v.to_string(),
        SmallInt(v) => v.to_string(),
        Int(v) => v.to_string(),
        BigInt(v) | Timestamp(v) => v.to_string(),
        Float(v) if v.is_finite() => v.to_string(),
        Double(v) if v.is_finite() => v.to_string(),
        Float(v) => format!("'{v}'"),
        Double(v) => format!("'{v}'"),
        VarChar(s) => {
            if s.contains('\0') {
                return Err(invalid("NUL in PostgreSQL text"));
            }
            format!("E'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
        }
        VarBinary(bytes) => {
            let mut s = String::from("decode('");
            for byte in bytes {
                write!(s, "{byte:02x}").unwrap();
            }
            s.push_str("','hex')");
            s
        }
    })
}

fn decode_bytea(text: &str) -> Result<Vec<u8>> {
    let malformed = || protocol("invalid PostgreSQL bytea");
    if let Some(hex) = text.strip_prefix("\\x") {
        if hex.len() % 2 != 0 || !hex.is_ascii() {
            return Err(malformed());
        }
        return (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).map_err(|_| malformed()))
            .collect();
    }
    // With bytea_output=escape, backslashes are doubled and other
    // non-printable bytes use three octal digits.
    let mut bytes = Vec::new();
    let mut input = text.as_bytes();
    while let Some((&first, rest)) = input.split_first() {
        input = rest;
        if first != b'\\' {
            bytes.push(first);
        } else if let Some(rest) = input.strip_prefix(b"\\") {
            bytes.push(b'\\');
            input = rest;
        } else {
            let (octal, rest) = input.split_at_checked(3).ok_or_else(malformed)?;
            bytes.push(u8::from_str_radix(utf8(octal)?, 8).map_err(|_| malformed())?);
            input = rest;
        }
    }
    Ok(bytes)
}

fn utf8(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| protocol("invalid UTF-8 in PostgreSQL message"))
}

/// NUMERIC is read as a double because FieldValue has no decimal variant.
/// Types without a dedicated mapping retain their PostgreSQL text representation.
pub(super) fn decode_field(oid: u32, text: &str) -> Result<FieldValue> {
    use FieldValue::*;
    let malformed = || protocol(format!("invalid PostgreSQL text value for type OID {oid}"));
    Ok(match oid {
        16 => Boolean(match text {
            "t" | "true" => true,
            "f" | "false" => false,
            _ => return Err(malformed()),
        }),
        17 => VarBinary(decode_bytea(text)?),
        21 => SmallInt(text.parse().map_err(|_| malformed())?),
        23 => Int(text.parse().map_err(|_| malformed())?),
        20 => BigInt(text.parse().map_err(|_| malformed())?),
        700 => Float(text.parse().map_err(|_| malformed())?),
        701 | 1700 => Double(text.parse().map_err(|_| malformed())?),
        // Includes text (25), varchar (1043) and bpchar (1042).
        _ => VarChar(text.into()),
    })
}

// All reads are bounded by the current backend message, including C strings.
struct Payload<'a>(&'a [u8]);

impl<'a> Payload<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let (value, rest) = self
            .0
            .split_at_checked(len)
            .ok_or_else(|| protocol("truncated PostgreSQL message"))?;
        self.0 = rest;
        Ok(value)
    }

    fn i16(&mut self) -> Result<i16> {
        Ok(i16::from_be_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn string(&mut self) -> Result<&'a str> {
        let len = self
            .0
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| protocol("unterminated PostgreSQL string"))?;
        utf8(&self.take(len + 1)?[..len])
    }

    fn columns(&mut self) -> Result<Vec<PgColumn>> {
        let count = self.i16()?;
        if count < 0 {
            return Err(protocol("negative PostgreSQL column count"));
        }
        let mut columns = Vec::new();
        for _ in 0..count {
            let name = self.string()?.to_owned();
            self.take(6)?; // table OID and attribute number
            let type_oid = self.i32()? as u32;
            self.take(6)?; // type size and modifier
            if self.i16()? != 0 {
                return Err(protocol("binary PostgreSQL results are unsupported"));
            }
            columns.push(PgColumn { name, type_oid });
        }
        Ok(columns)
    }

    fn row(&mut self, columns: &[PgColumn]) -> Result<RowData> {
        if self.i16()? as usize != columns.len() {
            return Err(protocol("PostgreSQL DataRow column count mismatch"));
        }
        let mut fields = Vec::with_capacity(columns.len());
        for col in columns {
            let value = match self.i32()? {
                -1 => FieldValue::Null,
                len if len >= 0 => decode_field(col.type_oid, utf8(self.take(len as usize)?)?)?,
                _ => return Err(protocol("invalid PostgreSQL field length")),
            };
            fields.push(value);
        }
        Ok(RowData::insert(fields))
    }

    fn diagnostic(&mut self) -> Result<RhError> {
        let (mut severity, mut code, mut message) = ("ERROR", "?????", "");
        loop {
            let tag = self.take(1)?[0];
            if tag == 0 {
                break;
            }
            let value = self.string()?;
            match tag {
                b'S' => severity = value,
                b'C' => code = value,
                b'M' => message = value,
                _ => (),
            }
        }
        Ok(RhError::new(
            ErrorCode::State,
            format!("PostgreSQL {severity} [{code}] {message}"),
        ))
    }
}

#[derive(Debug)]
pub(super) enum Message {
    AuthenticationOk,
    CleartextPassword,
    ParameterStatus(String, String),
    BackendKeyData(u32, u32),
    Ready(u8),
    RowDescription(Vec<PgColumn>),
    DataRow(RowData),
    CommandComplete(String),
    EmptyQuery,
    Notice(RhError),
    Error(RhError),
}

pub(super) fn decode_message(tag: u8, bytes: &[u8], columns: &[PgColumn]) -> Result<Message> {
    let mut data = Payload(bytes);
    let msg = match tag {
        b'R' => match data.i32()? {
            0 => Message::AuthenticationOk,
            3 => Message::CleartextPassword,
            n => {
                return Err(invalid(format!(
                    "unsupported PostgreSQL authentication method {n}"
                )))
            }
        },
        b'S' => Message::ParameterStatus(data.string()?.into(), data.string()?.into()),
        b'K' => Message::BackendKeyData(data.i32()? as u32, data.i32()? as u32),
        b'Z' => match data.take(1)?[0] {
            status @ (b'I' | b'T' | b'E') => Message::Ready(status),
            _ => return Err(protocol("invalid PostgreSQL transaction status")),
        },
        b'T' => Message::RowDescription(data.columns()?),
        b'D' => Message::DataRow(data.row(columns)?),
        b'C' => Message::CommandComplete(data.string()?.into()),
        b'I' => Message::EmptyQuery,
        b'N' => Message::Notice(data.diagnostic()?),
        b'E' => Message::Error(data.diagnostic()?),
        _ => return Err(protocol(format!("unsupported PostgreSQL message {tag:#x}"))),
    };
    if !data.0.is_empty() {
        return Err(protocol("trailing bytes in PostgreSQL message"));
    }
    Ok(msg)
}

pub struct PgWireClient {
    socket: BufReader<TcpStream>,
    payload: Vec<u8>,
    parameters: BTreeMap<String, String>,
    backend_key: Option<(u32, u32)>,
    notices: Vec<RhError>,
    // None until ReadyForQuery. An incomplete exchange must never be reused.
    status: Option<u8>,
}

impl PgWireClient {
    pub fn connect(config: &PgConfig) -> Result<Self> {
        let startup = config.startup_message()?;
        let mut socket = TcpStream::connect(&config.addr)?;
        let timeout = Some(Duration::from_secs(30));
        socket.set_read_timeout(timeout)?;
        socket.set_write_timeout(timeout)?;
        socket.set_nodelay(true)?;
        socket.write_all(&startup)?;
        let mut client = Self {
            socket: BufReader::new(socket),
            payload: Vec::new(),
            parameters: BTreeMap::new(),
            backend_key: None,
            notices: Vec::new(),
            status: None,
        };
        let mut authenticated = false;
        loop {
            match client.receive(&[])? {
                Message::AuthenticationOk => authenticated = true,
                Message::CleartextPassword if !authenticated => {
                    client
                        .socket
                        .get_mut()
                        .write_all(&config.password_message()?)?;
                }
                Message::Ready(b'I') if authenticated => return Ok(client),
                Message::Error(e) => return Err(e),
                _ => return Err(protocol("unexpected PostgreSQL startup response")),
            }
        }
    }

    pub fn parameters(&self) -> &BTreeMap<String, String> {
        &self.parameters
    }

    pub fn backend_key(&self) -> Option<(u32, u32)> {
        self.backend_key
    }

    pub fn notices(&self) -> &[RhError] {
        &self.notices
    }

    /// ReadyForQuery status (I = idle, T = transaction, E = failed transaction).
    pub fn transaction_status(&self) -> Option<u8> {
        self.status
    }

    fn receive(&mut self, columns: &[PgColumn]) -> Result<Message> {
        loop {
            let mut header = [0; 5];
            self.socket.read_exact(&mut header)?;
            let len = i32::from_be_bytes(header[1..].try_into().unwrap());
            if !(4..=MAX_MESSAGE_LEN).contains(&len) {
                return Err(protocol(format!("invalid PostgreSQL message length {len}")));
            }
            self.payload.resize(len as usize - 4, 0);
            self.socket.read_exact(&mut self.payload)?;
            let message = decode_message(header[0], &self.payload, columns)?;
            match message {
                Message::ParameterStatus(name, value) => {
                    self.parameters.insert(name, value);
                }
                Message::BackendKeyData(pid, key) => self.backend_key = Some((pid, key)),
                Message::Notice(notice) => self.notices.push(notice),
                Message::Ready(status) => {
                    self.status = Some(status);
                    return Ok(message);
                }
                _ => return Ok(message),
            }
        }
    }

    /// Run one simple-query exchange, returning one result per command.
    pub fn simple_query(&mut self, sql: &str) -> Result<Vec<PgQueryResult>> {
        let request = string_message(b'Q', sql)?;
        if self.status.take().is_none() {
            return Err(protocol("PostgreSQL connection is not ready"));
        }
        self.socket.get_mut().write_all(&request)?;
        self.notices.clear();
        let mut results = Vec::new();
        let mut current = PgQueryResult::default();
        loop {
            match self.receive(&current.columns)? {
                Message::RowDescription(columns) => current.columns = columns,
                Message::DataRow(row) => current.rows.push(row),
                Message::CommandComplete(tag) => {
                    current.command_tag = tag;
                    results.push(std::mem::take(&mut current));
                }
                Message::EmptyQuery => results.push(PgQueryResult::default()),
                Message::Ready(_) => return Ok(results),
                Message::Error(e) => {
                    // A simple query error aborts the remaining commands. Consume
                    // the final ReadyForQuery so the caller can issue ROLLBACK.
                    let _ = self.receive(&[]);
                    return Err(e);
                }
                _ => return Err(protocol("unexpected PostgreSQL query response")),
            }
        }
    }

    fn terminate(&mut self) -> Result<()> {
        if self.status.take().is_some() {
            self.socket.get_mut().write_all(b"X\0\0\0\x04")?;
        }
        Ok(())
    }

    pub fn close(mut self) -> Result<()> {
        self.terminate()
    }
}

impl Drop for PgWireClient {
    fn drop(&mut self) {
        let _ = self.terminate();
    }
}

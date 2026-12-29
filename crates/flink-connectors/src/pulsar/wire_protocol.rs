//! Synchronous, direct-to-broker Pulsar binary protocol for unbatched messages.
//! Field numbers follow pulsar-common/src/main/proto/PulsarApi.proto at v3.3.2.

use super::{PulsarMessage, PulsarMessageId, SubscriptionType};
use crate::common::invalid;
pub(super) use crate::kafka::wire_protocol::crc32c;
use flink_filesystems::crypto::base64;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    io::{Read, Write},
    net::{Shutdown, TcpStream, ToSocketAddrs},
    sync::{mpsc, Arc, Mutex},
    thread::{self, JoinHandle},
    time::Duration,
};

const MAX_FRAME: usize = 64 << 20;
const MAGIC: u16 = 0x0e01;
const TIMEOUT: Duration = Duration::from_secs(15);
const VERSION: u64 = 17; // Includes CommandAckResponse.

const CONNECT: u32 = 2;
const CONNECTED: u32 = 3;
const SUBSCRIBE: u32 = 4;
const PRODUCER: u32 = 5;
const SEND: u32 = 6;
const SEND_RECEIPT: u32 = 7;
const SEND_ERROR: u32 = 8;
const MESSAGE: u32 = 9;
const ACK: u32 = 10;
const FLOW: u32 = 11;
const UNSUBSCRIBE: u32 = 12;
const SUCCESS: u32 = 13;
const ERROR: u32 = 14;
const CLOSE_PRODUCER: u32 = 15;
const CLOSE_CONSUMER: u32 = 16;
const PRODUCER_SUCCESS: u32 = 17;
const PING: u32 = 18;
const PONG: u32 = 19;
const LOOKUP: u32 = 23;
const LOOKUP_RESPONSE: u32 = 24;
const SEEK: u32 = 28;
const GET_LAST_MESSAGE_ID: u32 = 29;
const GET_LAST_MESSAGE_ID_RESPONSE: u32 = 30;
const ACTIVE_CONSUMER_CHANGE: u32 = 31;
const ACK_RESPONSE: u32 = 38;

fn malformed(detail: &str) -> RhError {
    RhError::new(ErrorCode::Serialization, format!("Pulsar: {detail}"))
}

fn protocol(detail: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Rpc, detail)
}

// Protobuf uint64/int64 and int32 use ordinary varints, including sign extension
// to ten bytes for negative values. Lengths in protobuf are also varints.
#[derive(Default)]
pub(super) struct Proto(pub Vec<u8>);

impl Proto {
    fn varint(&mut self, mut n: u64) {
        while n >= 128 {
            self.0.push(n as u8 | 0x80);
            n >>= 7;
        }
        self.0.push(n as u8);
    }

    pub fn uint(mut self, tag: u32, n: u64) -> Self {
        self.varint(u64::from(tag) << 3);
        self.varint(n);
        self
    }

    pub fn bytes(mut self, tag: u32, bytes: &[u8]) -> Self {
        self.varint((u64::from(tag) << 3) | 2);
        self.varint(bytes.len() as u64);
        self.0.extend_from_slice(bytes);
        self
    }
}

fn take<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    let (value, tail) = input
        .split_at_checked(len)
        .ok_or_else(|| malformed("truncated field"))?;
    *input = tail;
    Ok(value)
}

fn varint(input: &mut &[u8]) -> Result<u64> {
    let mut n = 0;
    for shift in (0..64).step_by(7) {
        let byte = take(input, 1)?[0];
        if shift == 63 && byte > 1 {
            return Err(malformed("varint overflow"));
        }
        n |= u64::from(byte & 0x7f) << shift;
        if byte < 128 {
            return Ok(n);
        }
    }
    Err(malformed("unterminated varint"))
}

#[derive(Clone, Copy)]
enum Value<'a> {
    Int(u64),
    Bytes(&'a [u8]),
    Fixed,
}

// Only retain singular fields used by this client. Unknown fields are skipped
// without allocating based on untrusted field numbers or repeated field counts.
pub(super) struct Fields<'a>([Option<Value<'a>>; ACK_RESPONSE as usize + 1]);

impl<'a> Fields<'a> {
    pub fn parse(mut bytes: &'a [u8]) -> Result<Self> {
        let mut fields = Self([None; ACK_RESPONSE as usize + 1]);
        while !bytes.is_empty() {
            let tag = varint(&mut bytes)?;
            if !(8..=u64::from(u32::MAX)).contains(&tag) {
                return Err(malformed("invalid protobuf tag"));
            }
            let value = match tag & 7 {
                0 => Value::Int(varint(&mut bytes)?),
                2 => {
                    let len = usize::try_from(varint(&mut bytes)?)
                        .map_err(|_| malformed("protobuf length overflow"))?;
                    Value::Bytes(take(&mut bytes, len)?)
                }
                1 | 5 => {
                    take(&mut bytes, if tag & 7 == 1 { 8 } else { 4 })?;
                    Value::Fixed
                }
                _ => return Err(malformed("invalid protobuf wire type")),
            };
            if let Some(slot) = fields.0.get_mut((tag >> 3) as usize) {
                *slot = Some(value);
            }
        }
        Ok(fields)
    }

    fn optional_uint(&self, tag: usize) -> Result<Option<u64>> {
        match self.0[tag] {
            Some(Value::Int(n)) => Ok(Some(n)),
            None => Ok(None),
            _ => Err(malformed("expected varint")),
        }
    }

    pub fn uint(&self, tag: usize) -> Result<u64> {
        self.optional_uint(tag)?
            .ok_or_else(|| malformed("missing required integer"))
    }

    pub fn bytes(&self, tag: usize) -> Result<&'a [u8]> {
        match self.0[tag] {
            Some(Value::Bytes(bytes)) => Ok(bytes),
            _ => Err(malformed("missing or invalid length-delimited field")),
        }
    }

    pub fn text(&self, tag: usize) -> Result<&'a str> {
        std::str::from_utf8(self.bytes(tag)?).map_err(|_| malformed("invalid UTF-8"))
    }

    fn check(&self, tag: usize, expected: u64) -> Result<()> {
        let actual = self.uint(tag)?;
        if actual != expected {
            return Err(protocol(format!(
                "Pulsar response field {tag} expected {expected}, got {actual}"
            )));
        }
        Ok(())
    }
}

pub(super) fn encode_id(id: PulsarMessageId) -> Vec<u8> {
    let mut p = Proto::default().uint(1, id.ledger_id).uint(2, id.entry_id);
    if id.partition != -1 {
        p = p.uint(3, id.partition as u64);
    }
    p.0
}

pub(super) fn decode_id(data: &[u8]) -> Result<PulsarMessageId> {
    let p = Fields::parse(data)?;
    let partition = p.optional_uint(3)?.map_or(-1, |n| n as i32);
    if partition < -1 {
        return Err(malformed("invalid message partition"));
    }
    Ok(PulsarMessageId::new(p.uint(1)?, p.uint(2)?, partition))
}

fn decode_key(encoded: &str) -> Result<Vec<u8>> {
    let digits = encoded.trim_end_matches('=');
    let bad = || malformed("invalid base64 partition key");
    if encoded.len() % 4 != 0 || encoded.len() - digits.len() > 2 {
        return Err(bad());
    }
    let mut out = Vec::with_capacity(encoded.len() / 4 * 3);
    let mut bits = 0;
    let mut pending = 0u16;
    for byte in digits.bytes() {
        let value = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return Err(bad()),
        };
        pending = (pending << 6) | u16::from(value);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((pending >> bits) as u8);
            pending &= (1 << bits) - 1;
        }
    }
    if pending != 0 {
        return Err(bad());
    }
    Ok(out)
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct MessageMetadata {
    pub producer_name: String,
    pub sequence_id: u64,
    pub publish_time: i64,
    pub key: Option<Vec<u8>>,
    pub event_time: Option<i64>,
}

impl MessageMetadata {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let millis = |t| u64::try_from(t).map_err(|_| invalid("negative Pulsar timestamp"));
        let mut p = Proto::default()
            .bytes(1, self.producer_name.as_bytes())
            .uint(2, self.sequence_id)
            .uint(3, millis(self.publish_time)?);
        if let Some(key) = &self.key {
            // partition_key is a protobuf string. Pulsar uses field 17 to
            // distinguish binary keys from literal UTF-8 strings.
            p = if std::str::from_utf8(key).is_ok() {
                p.bytes(6, key)
            } else {
                p.bytes(6, base64(key).as_bytes()).uint(17, 1)
            };
        }
        if let Some(t) = self.event_time {
            p = p.uint(12, millis(t)?);
        }
        Ok(p.0)
    }

    pub fn decode(data: &[u8]) -> Result<Self> {
        let p = Fields::parse(data)?;
        if p.optional_uint(8)?.unwrap_or(0) != 0
            || p.0[11].is_some()
            || p.0[13].is_some()
            || p.0[27].is_some()
        {
            return Err(malformed(
                "compressed, batched, encrypted or chunked messages are unsupported",
            ));
        }
        let key = if p.0[6].is_none() || p.optional_uint(30)? == Some(1) {
            None
        } else if p.optional_uint(17)? == Some(1) {
            Some(decode_key(p.text(6)?)?)
        } else {
            Some(p.text(6)?.as_bytes().to_vec())
        };
        let millis = |t| i64::try_from(t).map_err(|_| malformed("Pulsar timestamp overflow"));
        Ok(Self {
            producer_name: p.text(1)?.into(),
            sequence_id: p.uint(2)?,
            publish_time: millis(p.uint(3)?)?,
            key,
            event_time: p.optional_uint(12)?.map(millis).transpose()?,
        })
    }
}

pub(super) struct Frame {
    pub kind: u32,
    pub body: Vec<u8>,
    pub message: Option<(MessageMetadata, Vec<u8>)>,
}

pub(super) fn encode_frame(
    kind: u32,
    body: &[u8],
    message: Option<(&[u8], &[u8])>,
) -> Result<Vec<u8>> {
    if matches!(kind, SEND | MESSAGE) != message.is_some() {
        return Err(malformed("command and message body disagree"));
    }
    let command = Proto::default()
        .uint(1, u64::from(kind))
        .bytes(kind, body)
        .0;
    let total = 4 + command.len() + message.map_or(0, |(m, p)| 10 + m.len() + p.len());
    if total > MAX_FRAME {
        return Err(malformed("frame too large"));
    }
    let mut frame = Vec::with_capacity(4 + total);
    frame.extend_from_slice(&(total as u32).to_be_bytes());
    frame.extend_from_slice(&(command.len() as u32).to_be_bytes());
    frame.extend_from_slice(&command);
    if let Some((metadata, payload)) = message {
        frame.extend_from_slice(&MAGIC.to_be_bytes());
        let offset = frame.len();
        frame.extend_from_slice(&[0; 4]);
        frame.extend_from_slice(&(metadata.len() as u32).to_be_bytes());
        frame.extend_from_slice(metadata);
        frame.extend_from_slice(payload);
        let crc = crc32c(&frame[offset + 4..]);
        frame[offset..offset + 4].copy_from_slice(&crc.to_be_bytes());
    }
    Ok(frame)
}

fn read_u32(data: &mut &[u8]) -> Result<u32> {
    Ok(u32::from_be_bytes(take(data, 4)?.try_into().unwrap()))
}

pub(super) fn read_frame(reader: &mut impl Read) -> Result<Frame> {
    let mut header = [0; 4];
    reader.read_exact(&mut header)?;
    let total = u32::from_be_bytes(header) as usize;
    if !(8..=MAX_FRAME).contains(&total) {
        return Err(malformed("invalid frame size"));
    }
    let mut frame = vec![0; total];
    reader.read_exact(&mut frame)?;
    let mut data = frame.as_slice();
    let len = read_u32(&mut data)? as usize;
    let base = Fields::parse(take(&mut data, len)?)?;
    let kind = u32::try_from(base.uint(1)?).map_err(|_| malformed("invalid command type"))?;
    if !(CONNECT..=ACK_RESPONSE).contains(&kind) {
        return Err(malformed("unsupported command type"));
    }
    let body = base.bytes(kind as usize)?;
    Fields::parse(body)?;
    let message = if matches!(kind, SEND | MESSAGE) {
        if take(&mut data, 2)? != MAGIC.to_be_bytes() {
            return Err(malformed("invalid checksum magic"));
        }
        let crc = read_u32(&mut data)?;
        if crc32c(data) != crc {
            return Err(malformed("CRC32C mismatch"));
        }
        let size = read_u32(&mut data)? as usize;
        let metadata = MessageMetadata::decode(take(&mut data, size)?)?;
        Some((metadata, data.to_vec()))
    } else if data.is_empty() {
        None
    } else {
        return Err(malformed("unexpected payload"));
    };
    Ok(Frame {
        kind,
        body: body.to_vec(),
        message,
    })
}

pub(super) fn authority(url: &str) -> Result<&str> {
    let bad = || invalid("expected pulsar://host:port");
    let address = url.strip_prefix("pulsar://").ok_or_else(bad)?;
    let (host, port) = address.rsplit_once(':').ok_or_else(bad)?;
    if host.is_empty()
        || host.contains(['/', '#', '?', '@'])
        || host.contains(char::is_whitespace)
        || (host.contains(':') && address.parse::<std::net::SocketAddr>().is_err())
        || port.parse::<u16>().unwrap_or(0) == 0
    {
        return Err(bad());
    }
    Ok(address)
}

type Writer = Arc<Mutex<TcpStream>>;

fn write_frame(writer: &Writer, bytes: &[u8]) -> Result<()> {
    writer.lock().unwrap().write_all(bytes)?;
    Ok(())
}

// The reader is scoped to this socket. It services heartbeats even when a
// Flink reader is idle, and never abandons a partially received frame on poll
// timeout. One outstanding FLOW credit bounds the number of queued messages.
struct Connection {
    writer: Writer,
    frames: mpsc::Receiver<Result<Frame>>,
    worker: Option<JoinHandle<()>>,
}

impl Connection {
    fn open(url: &str) -> Result<Self> {
        let mut last_error = None;
        for addr in authority(url)?.to_socket_addrs()? {
            match TcpStream::connect_timeout(&addr, TIMEOUT) {
                Ok(stream) => return Self::start(stream),
                Err(e) => last_error = Some(e),
            }
        }
        Err(last_error
            .map(RhError::from)
            .unwrap_or_else(|| invalid("no Pulsar broker address")))
    }

    fn start(mut stream: TcpStream) -> Result<Self> {
        stream.set_nodelay(true)?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        let writer = Arc::new(Mutex::new(stream.try_clone()?));
        let reply = writer.clone();
        let pong = encode_frame(PONG, &[], None)?;
        let (tx, frames) = mpsc::sync_channel(4);
        let worker = thread::Builder::new()
            .name("pulsar-reader".into())
            .spawn(move || loop {
                let result = match read_frame(&mut stream) {
                    Ok(frame) if frame.kind == PING => match write_frame(&reply, &pong) {
                        Ok(()) => continue,
                        Err(error) => Err(error),
                    },
                    Ok(frame) if matches!(frame.kind, PONG | ACTIVE_CONSUMER_CHANGE) => continue,
                    result => result,
                };
                let failed = result.is_err();
                if tx.try_send(result).is_err() || failed {
                    break;
                }
            })?;
        Ok(Self {
            writer,
            frames,
            worker: Some(worker),
        })
    }

    fn send(&self, kind: u32, command: Proto) -> Result<()> {
        write_frame(&self.writer, &encode_frame(kind, &command.0, None)?)
    }

    fn next(&self, timeout: Duration) -> Result<Option<Frame>> {
        let frame = match self.frames.recv_timeout(timeout) {
            Ok(frame) => frame?,
            Err(mpsc::RecvTimeoutError::Timeout) => return Ok(None),
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                return Err(protocol("Pulsar connection closed"));
            }
        };
        match frame.kind {
            ERROR => {
                let p = Fields::parse(&frame.body)?;
                Err(protocol(format!(
                    "Pulsar request {} failed ({}): {}",
                    p.uint(1)?,
                    p.uint(2)?,
                    p.text(3)?
                )))
            }
            SEND_ERROR => {
                let p = Fields::parse(&frame.body)?;
                Err(protocol(format!(
                    "Pulsar producer {} sequence {} failed ({}): {}",
                    p.uint(1)?,
                    p.uint(2)?,
                    p.uint(3)?,
                    p.text(4)?
                )))
            }
            _ => Ok(Some(frame)),
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        let _ = self.writer.lock().unwrap().shutdown(Shutdown::Both);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PulsarInitialPosition {
    Latest = 0,
    Earliest = 1,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PulsarAckType {
    Individual = 0,
    Cumulative = 1,
}

struct Producer {
    id: u64,
    topic: String,
    name: String,
    sequence: u64,
}

struct Consumer {
    id: u64,
    topic: String,
    subscription: String,
    kind: SubscriptionType,
    position: PulsarInitialPosition,
    credit: bool,
}

/// One plain TCP connection to a standalone Pulsar broker. Use one client per
/// active producer or consumer. The handshake completes before connect returns.
pub struct PulsarBinaryClient {
    connection: Connection,
    server_version: String,
    protocol_version: u32,
    request_id: u64,
    producer: Option<Producer>,
    consumer: Option<Consumer>,
    pending: Option<Frame>,
}

impl PulsarBinaryClient {
    pub fn connect(service_url: &str) -> Result<Self> {
        let connection = Connection::open(service_url)?;
        let connect = Proto::default()
            .bytes(
                1,
                concat!("rust-flink/", env!("CARGO_PKG_VERSION")).as_bytes(),
            )
            .uint(4, VERSION);
        connection.send(CONNECT, connect)?;
        let mut client = Self {
            connection,
            server_version: String::new(),
            protocol_version: 0,
            request_id: 0,
            producer: None,
            consumer: None,
            pending: None,
        };
        let response = client.expect(CONNECTED)?;
        let p = Fields::parse(&response)?;
        client.server_version = p.text(1)?.into();
        client.protocol_version =
            u32::try_from(p.uint(2)?).map_err(|_| malformed("invalid protocol version"))?;
        if client.protocol_version < VERSION as u32 {
            return Err(protocol("Pulsar broker does not support ACK receipts"));
        }
        Ok(client)
    }

    pub fn server_version(&self) -> &str {
        &self.server_version
    }

    pub fn protocol_version(&self) -> u32 {
        self.protocol_version
    }

    fn request(&mut self) -> u64 {
        self.request_id += 1;
        self.request_id
    }

    fn response(&mut self) -> Result<Frame> {
        loop {
            let frame = self
                .connection
                .next(TIMEOUT)?
                .ok_or_else(|| protocol("Pulsar command timed out"))?;
            if frame.kind != MESSAGE {
                return Ok(frame);
            }
            // An earlier poll may have timed out with a permit outstanding.
            // Keep that delivery across ACK requests, never discard it.
            if self.pending.is_some() || !self.consumer.as_ref().is_some_and(|c| c.credit) {
                return Err(protocol("unexpected Pulsar delivery"));
            }
            self.pending = Some(frame);
        }
    }

    fn expect(&mut self, kind: u32) -> Result<Vec<u8>> {
        let frame = self.response()?;
        if frame.kind != kind {
            return Err(protocol(format!(
                "expected Pulsar command {kind}, received {}",
                frame.kind
            )));
        }
        Ok(frame.body)
    }

    fn success(&mut self, request: u64) -> Result<()> {
        Fields::parse(&self.expect(SUCCESS)?)?.check(1, request)
    }

    // A lookup assigns the namespace bundle before the first producer or
    // consumer is opened. A standalone broker can redirect to itself.
    fn lookup(&mut self, topic: &str) -> Result<()> {
        if self.consumer.is_some() || self.producer.is_some() || topic.trim().is_empty() {
            return Err(invalid("expected an idle Pulsar client and a topic"));
        }
        for authoritative in [false, true] {
            let request = self.request();
            let body = Proto::default()
                .bytes(1, topic.as_bytes())
                .uint(2, request)
                .uint(3, u64::from(authoritative));
            self.connection.send(LOOKUP, body)?;
            let response = self.expect(LOOKUP_RESPONSE)?;
            let p = Fields::parse(&response)?;
            p.check(4, request)?;
            match p.uint(3)? {
                1 => return Ok(()),
                0 if !authoritative => continue,
                0 => return Err(protocol("Pulsar lookup requires a different broker")),
                _ => {
                    return Err(protocol(format!(
                        "Pulsar lookup failed: {}",
                        p.text(7).unwrap_or("unknown error")
                    )))
                }
            }
        }
        Err(protocol("unresolved Pulsar topic"))
    }

    /// Omitting the name lets the broker allocate a unique producer name.
    pub fn create_producer(&mut self, topic: &str, name: Option<&str>) -> Result<()> {
        self.lookup(topic)?;
        let id = self.request();
        let mut body = Proto::default()
            .bytes(1, topic.as_bytes())
            .uint(2, id)
            .uint(3, id);
        if let Some(name) = name {
            body = body.bytes(4, name.as_bytes());
        }
        self.connection.send(PRODUCER, body)?;
        let response = self.expect(PRODUCER_SUCCESS)?;
        let p = Fields::parse(&response)?;
        p.check(1, id)?;
        let last = p.optional_uint(3)?.unwrap_or(u64::MAX) as i64;
        self.producer = Some(Producer {
            id,
            topic: topic.into(),
            name: p.text(2)?.into(),
            sequence: last
                .checked_add(1)
                .and_then(|n| n.try_into().ok())
                .ok_or_else(|| malformed("invalid producer sequence"))?,
        });
        Ok(())
    }

    /// Wait for the matching SEND_RECEIPT and return its actual ledger position.
    pub fn send(&mut self, message: &PulsarMessage) -> Result<PulsarMessageId> {
        let producer = self
            .producer
            .as_mut()
            .filter(|p| p.topic == message.topic)
            .ok_or_else(|| invalid("no producer for this Pulsar topic"))?;
        let id = producer.id;
        let sequence = producer.sequence;
        let metadata = MessageMetadata {
            producer_name: producer.name.clone(),
            sequence_id: sequence,
            publish_time: message.publish_time,
            key: message.key.clone(),
            event_time: message.event_time,
        }
        .encode()?;
        let body = Proto::default().uint(1, id).uint(2, sequence).uint(3, 1);
        let frame = encode_frame(SEND, &body.0, Some((&metadata, &message.payload)))?;
        producer.sequence += 1;
        write_frame(&self.connection.writer, &frame)?;
        let response = self.expect(SEND_RECEIPT)?;
        let p = Fields::parse(&response)?;
        p.check(1, id)?;
        p.check(2, sequence)?;
        decode_id(p.bytes(3)?)
    }

    pub fn close_producer(&mut self) -> Result<()> {
        if let Some(producer) = &self.producer {
            let id = producer.id;
            let request = self.request();
            self.connection.send(CLOSE_PRODUCER, ids(id, request))?;
            self.success(request)?;
            self.producer = None;
        }
        Ok(())
    }

    pub fn subscribe(
        &mut self,
        topic: &str,
        subscription: &str,
        kind: SubscriptionType,
        position: PulsarInitialPosition,
    ) -> Result<()> {
        if subscription.trim().is_empty() {
            return Err(invalid("empty Pulsar subscription"));
        }
        self.lookup(topic)?;
        self.open_consumer(Consumer {
            id: 0,
            topic: topic.into(),
            subscription: subscription.into(),
            kind,
            position,
            credit: false,
        })
    }

    fn open_consumer(&mut self, mut consumer: Consumer) -> Result<()> {
        let id = self.request();
        let kind = match consumer.kind {
            SubscriptionType::Exclusive => 0,
            SubscriptionType::Shared => 1,
            SubscriptionType::Failover => 2,
            SubscriptionType::KeyShared => 3,
        };
        let command = Proto::default()
            .bytes(1, consumer.topic.as_bytes())
            .bytes(2, consumer.subscription.as_bytes())
            .uint(3, kind)
            .uint(4, id)
            .uint(5, id)
            .bytes(6, format!("rust-flink-{id}").as_bytes())
            .uint(13, consumer.position as u64);
        self.connection.send(SUBSCRIBE, command)?;
        self.success(id)?;
        consumer.id = id;
        consumer.credit = false;
        self.consumer = Some(consumer);
        Ok(())
    }

    fn consumer_id(&self) -> Result<u64> {
        self.consumer
            .as_ref()
            .map(|c| c.id)
            .ok_or_else(|| invalid("no active Pulsar consumer"))
    }

    /// Last published entry and the durable subscription's mark-delete position.
    pub(super) fn positions(&mut self) -> Result<(PulsarMessageId, Option<PulsarMessageId>)> {
        let id = self.consumer_id()?;
        let request = self.request();
        self.connection
            .send(GET_LAST_MESSAGE_ID, ids(id, request))?;
        let response = self.expect(GET_LAST_MESSAGE_ID_RESPONSE)?;
        let p = Fields::parse(&response)?;
        p.check(2, request)?;
        let mark = p.0[3].map(|_| decode_id(p.bytes(3)?)).transpose()?;
        Ok((decode_id(p.bytes(1)?)?, mark))
    }

    /// Request one message. A timed-out poll retains its single FLOW permit.
    pub fn receive(&mut self, timeout: Duration) -> Result<Option<PulsarMessage>> {
        let id = self.consumer_id()?;
        let consumer = self.consumer.as_mut().unwrap();
        if !consumer.credit {
            self.connection
                .send(FLOW, Proto::default().uint(1, id).uint(2, 1))?;
            consumer.credit = true;
        }
        let frame = match self.pending.take() {
            Some(frame) => frame,
            None => match self.connection.next(timeout)? {
                Some(frame) => frame,
                None => return Ok(None),
            },
        };
        if frame.kind != MESSAGE {
            return Err(protocol(format!(
                "expected MESSAGE, received {}",
                frame.kind
            )));
        }
        consumer.credit = false;
        let p = Fields::parse(&frame.body)?;
        p.check(1, id)?;
        let (metadata, payload) = frame.message.ok_or_else(|| malformed("missing message"))?;
        Ok(Some(PulsarMessage {
            topic: consumer.topic.clone(),
            message_id: decode_id(p.bytes(2)?)?,
            key: metadata.key,
            payload,
            publish_time: metadata.publish_time,
            event_time: metadata.event_time,
        }))
    }

    /// Wait for the broker's ACK_RESPONSE before exposing a checkpoint.
    pub fn ack(&mut self, message_id: PulsarMessageId, kind: PulsarAckType) -> Result<()> {
        let id = self.consumer_id()?;
        let request = self.request();
        let command = Proto::default()
            .uint(1, id)
            .uint(2, kind as u64)
            .bytes(3, &encode_id(message_id))
            .uint(8, request);
        self.connection.send(ACK, command)?;
        let response = self.expect(ACK_RESPONSE)?;
        let p = Fields::parse(&response)?;
        p.check(1, id)?;
        p.check(6, request)?;
        if let Some(error) = p.optional_uint(4)? {
            return Err(protocol(format!(
                "Pulsar ACK failed ({error}): {}",
                p.text(5).unwrap_or("unknown error")
            )));
        }
        Ok(())
    }

    /// Reset the durable subscription to this inclusive position. Pulsar 3.3
    /// disconnects the consumer during reset and then sends SUCCESS. Rejoin
    /// with a fresh consumer ID before granting any more delivery permits.
    pub fn seek(&mut self, message_id: PulsarMessageId) -> Result<()> {
        let id = self.consumer_id()?;
        let request = self.request();
        let command = ids(id, request).bytes(3, &encode_id(message_id));
        self.connection.send(SEEK, command)?;
        let response = self.response()?;
        match response.kind {
            CLOSE_CONSUMER => {
                Fields::parse(&response.body)?.check(1, id)?;
                let consumer = self.consumer.take().unwrap();
                self.success(request)?;
                self.pending = None;
                self.open_consumer(consumer)
            }
            SUCCESS => {
                Fields::parse(&response.body)?.check(1, request)?;
                self.pending = None;
                self.consumer.as_mut().unwrap().credit = false;
                Ok(())
            }
            _ => Err(protocol("unexpected Pulsar SEEK response")),
        }
    }

    /// Close the consumer and retain its durable subscription.
    pub fn close_consumer(&mut self) -> Result<()> {
        if self.consumer.is_some() {
            self.finish_consumer(CLOSE_CONSUMER)?;
        }
        Ok(())
    }

    /// Remove the subscription from the broker.
    pub fn unsubscribe(&mut self) -> Result<()> {
        self.finish_consumer(UNSUBSCRIBE)
    }

    fn finish_consumer(&mut self, kind: u32) -> Result<()> {
        let id = self.consumer_id()?;
        let request = self.request();
        self.connection.send(kind, ids(id, request))?;
        self.success(request)?;
        self.consumer = None;
        self.pending = None;
        Ok(())
    }
}

fn ids(resource: u64, request: u64) -> Proto {
    Proto::default().uint(1, resource).uint(2, request)
}

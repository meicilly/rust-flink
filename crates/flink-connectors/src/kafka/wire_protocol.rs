//! Pure-Rust synchronous Apache Kafka Binary Wire Protocol client (RecordBatch v2 + 2PC).

use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::BTreeSet,
    io::{ErrorKind, Read, Write},
    net::{TcpStream, ToSocketAddrs},
    time::Duration,
};

pub const API_KEY_PRODUCE: i16 = 0;
pub const API_KEY_FETCH: i16 = 1;
pub const API_KEY_LIST_OFFSETS: i16 = 2;
pub const API_KEY_METADATA: i16 = 3;
pub const API_KEY_FIND_COORDINATOR: i16 = 10;
pub const API_KEY_API_VERSIONS: i16 = 18;
pub const API_KEY_CREATE_TOPICS: i16 = 19;
pub const API_KEY_INIT_PRODUCER_ID: i16 = 22;
pub const API_KEY_ADD_PARTITIONS_TO_TXN: i16 = 24;
pub const API_KEY_END_TXN: i16 = 26;

pub const RECORD_BATCH_MAGIC_V2: i8 = 2;
pub const RECORD_BATCH_HEADER_LEN: usize = 61;
pub const ATTR_COMPRESSION_MASK: i16 = 0x0007;
pub const ATTR_TRANSACTIONAL: i16 = 0x0010;
pub const ATTR_CONTROL_BATCH: i16 = 0x0020;

pub const ISOLATION_READ_UNCOMMITTED: i8 = 0;
pub const ISOLATION_READ_COMMITTED: i8 = 1;

pub const COORDINATOR_KEY_GROUP: i8 = 0;
pub const COORDINATOR_KEY_TRANSACTION: i8 = 1;

pub const OFFSET_TIMESTAMP_LATEST: i64 = -1;
pub const OFFSET_TIMESTAMP_EARLIEST: i64 = -2;

pub const CONTROL_RECORD_ABORT: i16 = 0;
pub const CONTROL_RECORD_COMMIT: i16 = 1;

pub const ERR_NONE: i16 = 0;
pub const ERR_UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
pub const ERR_LEADER_NOT_AVAILABLE: i16 = 5;
pub const ERR_NOT_LEADER_OR_FOLLOWER: i16 = 6;
pub const ERR_REQUEST_TIMED_OUT: i16 = 7;
pub const ERR_COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
pub const ERR_COORDINATOR_NOT_AVAILABLE: i16 = 15;
pub const ERR_NOT_COORDINATOR: i16 = 16;
pub const ERR_TOPIC_ALREADY_EXISTS: i16 = 36;
pub const ERR_CONCURRENT_TRANSACTIONS: i16 = 51;

const MAX_FRAME_SIZE: i32 = 128 * 1024 * 1024;
const DEFAULT_SOCKET_TIMEOUT: Duration = Duration::from_secs(15);

pub fn wire_err(msg: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Internal, msg.into())
}

pub fn kafka_code_err(op: &str, code: i16, detail: Option<&str>) -> RhError {
    match detail {
        Some(d) if !d.is_empty() => wire_err(format!("{op} failed with Kafka error {code}: {d}")),
        _ => wire_err(format!("{op} failed with Kafka error {code}")),
    }
}

pub fn is_retriable_metadata_error(code: i16) -> bool {
    matches!(
        code,
        ERR_UNKNOWN_TOPIC_OR_PARTITION
            | ERR_LEADER_NOT_AVAILABLE
            | ERR_NOT_LEADER_OR_FOLLOWER
            | ERR_REQUEST_TIMED_OUT
    )
}

pub fn is_retriable_coordinator_error(code: i16) -> bool {
    matches!(
        code,
        ERR_REQUEST_TIMED_OUT
            | ERR_COORDINATOR_LOAD_IN_PROGRESS
            | ERR_COORDINATOR_NOT_AVAILABLE
            | ERR_NOT_COORDINATOR
            | ERR_CONCURRENT_TRANSACTIONS
    )
}

const fn build_crc32c_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            if (crc & 1) != 0 {
                crc = (crc >> 1) ^ 0x82F6_3B78;
            } else {
                crc >>= 1;
            }
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

const CRC32C_TABLE: [u32; 256] = build_crc32c_table();

/// Pure-Rust CRC32C (Castagnoli, reflected polynomial 0x82F63B78).
pub fn crc32c(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        let idx = ((crc as u8) ^ b) as usize;
        crc = CRC32C_TABLE[idx] ^ (crc >> 8);
    }
    !crc
}

/// Encode a signed 32-bit integer using Kafka's ZigZag varint encoding.
pub fn encode_varint(v: i32, out: &mut Vec<u8>) {
    let mut u = ((v as u32) << 1) ^ ((v >> 31) as u32);
    while u >= 0x80 {
        out.push(((u as u8) & 0x7F) | 0x80);
        u >>= 7;
    }
    out.push(u as u8);
}

/// Decode a signed 32-bit integer using Kafka's ZigZag varint encoding.
pub fn decode_varint(buf: &[u8], pos: &mut usize) -> Result<i32> {
    let u = decode_unsigned_varint(buf, pos)?;
    Ok(((u >> 1) as i32) ^ -((u & 1) as i32))
}

fn decode_unsigned_varint(buf: &[u8], pos: &mut usize) -> Result<u32> {
    let mut u = 0u32;
    let mut shift = 0u32;
    for i in 0..5 {
        let b = *buf
            .get(*pos)
            .ok_or_else(|| wire_err("truncated varint in Kafka wire buffer"))?;
        *pos += 1;
        if i == 4 && (b & 0xF0) != 0 {
            return Err(wire_err("varint overflow in Kafka wire buffer"));
        }
        u |= ((b & 0x7F) as u32) << shift;
        if (b & 0x80) == 0 {
            return Ok(u);
        }
        shift += 7;
    }
    Err(wire_err("unterminated varint in Kafka wire buffer"))
}

/// Encode a signed 64-bit integer using Kafka's ZigZag varlong encoding.
pub fn encode_varlong(v: i64, out: &mut Vec<u8>) {
    let mut u = ((v as u64) << 1) ^ ((v >> 63) as u64);
    while u >= 0x80 {
        out.push(((u as u8) & 0x7F) | 0x80);
        u >>= 7;
    }
    out.push(u as u8);
}

/// Decode a signed 64-bit integer using Kafka's ZigZag varlong encoding.
pub fn decode_varlong(buf: &[u8], pos: &mut usize) -> Result<i64> {
    let mut u = 0u64;
    let mut shift = 0u32;
    for i in 0..10 {
        let b = *buf
            .get(*pos)
            .ok_or_else(|| wire_err("truncated varlong in Kafka wire buffer"))?;
        *pos += 1;
        if i == 9 && (b & 0xFE) != 0 {
            return Err(wire_err("varlong overflow in Kafka wire buffer"));
        }
        u |= ((b & 0x7F) as u64) << shift;
        if (b & 0x80) == 0 {
            let signed = ((u >> 1) as i64) ^ (-((u & 1) as i64));
            return Ok(signed);
        }
        shift += 7;
    }
    Err(wire_err("unterminated varlong in Kafka wire buffer"))
}

#[derive(Default)]
pub struct WireWriter {
    buf: Vec<u8>,
}

impl WireWriter {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap),
        }
    }

    pub fn into_inner(self) -> Vec<u8> {
        self.buf
    }

    pub fn put_i8(&mut self, v: i8) {
        self.buf.push(v as u8);
    }

    pub fn put_bool(&mut self, v: bool) {
        self.put_i8(i8::from(v));
    }

    pub fn put_i16(&mut self, v: i16) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn put_i32(&mut self, v: i32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn put_u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn put_i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn put_raw(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    pub fn put_string(&mut self, s: &str) -> Result<()> {
        let len = i16::try_from(s.len())
            .map_err(|_| wire_err("Kafka wire string exceeds i16::MAX bytes"))?;
        self.put_i16(len);
        self.put_raw(s.as_bytes());
        Ok(())
    }

    pub fn put_nullable_string(&mut self, s: Option<&str>) -> Result<()> {
        match s {
            Some(val) => self.put_string(val),
            None => {
                self.put_i16(-1);
                Ok(())
            }
        }
    }

    pub fn put_nullable_bytes(&mut self, bytes: Option<&[u8]>) -> Result<()> {
        match bytes {
            Some(b) => {
                let len = i32::try_from(b.len())
                    .map_err(|_| wire_err("Kafka wire byte array exceeds i32::MAX bytes"))?;
                self.put_i32(len);
                self.put_raw(b);
                Ok(())
            }
            None => {
                self.put_i32(-1);
                Ok(())
            }
        }
    }
}

pub struct WireReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> WireReader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|&e| e <= self.buf.len())
            .ok_or_else(|| wire_err("unexpected EOF in Kafka wire response"))?;
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    pub fn read_i8(&mut self) -> Result<i8> {
        Ok(self.take(1)?[0] as i8)
    }

    pub fn read_bool(&mut self) -> Result<bool> {
        Ok(self.read_i8()? != 0)
    }

    pub fn read_i16(&mut self) -> Result<i16> {
        let b = self.take(2)?;
        Ok(i16::from_be_bytes([b[0], b[1]]))
    }

    pub fn read_i32(&mut self) -> Result<i32> {
        let b = self.take(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub fn read_u32(&mut self) -> Result<u32> {
        let b = self.take(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub fn read_i64(&mut self) -> Result<i64> {
        let b = self.take(8)?;
        Ok(i64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    // Bound allocations by the actual frame, even for malformed array counts.
    fn array_len(&mut self, min_bytes: usize) -> Result<usize> {
        let n = self.read_i32()?;
        if n < 0 || n as usize > self.remaining() / min_bytes {
            return Err(wire_err("invalid array length in Kafka response"));
        }
        Ok(n as usize)
    }

    pub fn read_string(&mut self) -> Result<String> {
        self.read_str().map(str::to_owned)
    }

    fn read_str(&mut self) -> Result<&'a str> {
        let len = self.read_i16()?;
        if len < 0 {
            return Err(wire_err("unexpected null string in non-nullable field"));
        }
        let bytes = self.take(len as usize)?;
        std::str::from_utf8(bytes).map_err(|e| wire_err(format!("invalid UTF-8 string: {e}")))
    }

    pub fn read_nullable_string(&mut self) -> Result<Option<String>> {
        let len = self.read_i16()?;
        if len == -1 {
            return Ok(None);
        }
        if len < -1 {
            return Err(wire_err("invalid nullable field length"));
        }
        let bytes = self.take(len as usize)?;
        let s = String::from_utf8(bytes.to_vec())
            .map_err(|e| wire_err(format!("invalid UTF-8 nullable string: {e}")))?;
        Ok(Some(s))
    }

    pub fn read_nullable_bytes(&mut self) -> Result<Option<&'a [u8]>> {
        let len = self.read_i32()?;
        if len == -1 {
            return Ok(None);
        }
        if len < -1 {
            return Err(wire_err("invalid nullable field length"));
        }
        Ok(Some(self.take(len as usize)?))
    }
}

/// Encode a classic RequestHeader v0 (api_key, api_version, correlation_id) + body with 4-byte BE length.
pub fn encode_request_frame_v0(
    api_key: i16,
    api_version: i16,
    correlation_id: i32,
    body: &[u8],
) -> Result<Vec<u8>> {
    let payload_len = 8usize
        .checked_add(body.len())
        .and_then(|n| i32::try_from(n).ok())
        .ok_or_else(|| wire_err("Kafka request frame too large"))?;
    let mut w = WireWriter::with_capacity(4 + payload_len as usize);
    w.put_i32(payload_len);
    w.put_i16(api_key);
    w.put_i16(api_version);
    w.put_i32(correlation_id);
    w.put_raw(body);
    Ok(w.into_inner())
}

/// Encode a classic RequestHeader v1 (api_key, api_version, correlation_id, client_id) + body with 4-byte BE length.
pub fn encode_request_frame_v1(
    api_key: i16,
    api_version: i16,
    correlation_id: i32,
    client_id: Option<&str>,
    body: &[u8],
) -> Result<Vec<u8>> {
    let payload_len = i32::try_from(10 + client_id.map_or(0, str::len) + body.len())
        .map_err(|_| wire_err("Kafka request frame exceeds i32::MAX"))?;
    let mut frame = WireWriter::with_capacity(4 + payload_len as usize);
    frame.put_i32(payload_len);
    frame.put_i16(api_key);
    frame.put_i16(api_version);
    frame.put_i32(correlation_id);
    frame.put_nullable_string(client_id)?;
    frame.put_raw(body);
    Ok(frame.into_inner())
}

/// Decode classic ResponseHeader v0 (correlation_id) and return `(correlation_id, body_slice)`.
pub fn decode_response_header_v0(payload: &[u8]) -> Result<(i32, &[u8])> {
    let mut r = WireReader::new(payload);
    let corr_id = r.read_i32()?;
    let rest = r.take(r.remaining())?;
    Ok((corr_id, rest))
}

/// Response v1 adds a tagged field section. All RPC versions used below
/// have response header v0, so only callers explicitly selecting v1 skip it.
pub fn decode_response_header_v1(payload: &[u8]) -> Result<(i32, &[u8])> {
    let (correlation, fields) = decode_response_header_v0(payload)?;
    let mut pos = 0;
    let count = decode_unsigned_varint(fields, &mut pos)?;
    for _ in 0..count {
        let _tag = decode_unsigned_varint(fields, &mut pos)?;
        let len = decode_unsigned_varint(fields, &mut pos)? as usize;
        pos = pos
            .checked_add(len)
            .filter(|&end| end <= fields.len())
            .ok_or_else(|| wire_err("truncated response header tag"))?;
    }
    Ok((correlation, &fields[pos..]))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawRecordInput {
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub timestamp: i64,
    pub headers: Vec<(String, Option<Vec<u8>>)>,
}

impl RawRecordInput {
    pub fn new(key: Option<Vec<u8>>, value: Option<Vec<u8>>, timestamp: i64) -> Self {
        Self {
            key,
            value,
            timestamp,
            headers: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordBatchEncodeOptions {
    pub base_offset: i64,
    pub partition_leader_epoch: i32,
    pub attributes: i16,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
}

impl RecordBatchEncodeOptions {
    pub fn non_transactional() -> Self {
        Self {
            base_offset: 0,
            partition_leader_epoch: -1,
            attributes: 0,
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
        }
    }

    pub fn transactional(producer_id: i64, producer_epoch: i16, base_sequence: i32) -> Self {
        Self {
            base_offset: 0,
            partition_leader_epoch: -1,
            attributes: ATTR_TRANSACTIONAL,
            producer_id,
            producer_epoch,
            base_sequence,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordBatchHeader {
    pub base_offset: i64,
    pub batch_length: i32,
    pub partition_leader_epoch: i32,
    pub magic: i8,
    pub crc32c: u32,
    pub attributes: i16,
    pub last_offset_delta: i32,
    pub base_timestamp: i64,
    pub max_timestamp: i64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub records_count: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedRecord {
    pub offset: i64,
    pub timestamp: i64,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedRecordBatch {
    pub header: RecordBatchHeader,
    pub is_transactional: bool,
    pub is_control: bool,
    pub control_type: Option<i16>,
    pub next_offset: i64,
    pub records: Vec<DecodedRecord>,
}

/// Encode a slice of records into a Kafka RecordBatch v2 (magic = 2).
pub fn encode_record_batch_v2(
    records: &[RawRecordInput],
    opts: &RecordBatchEncodeOptions,
) -> Result<Vec<u8>> {
    if records.is_empty() {
        return Err(wire_err("cannot encode empty Kafka RecordBatch v2"));
    }
    if opts.attributes & ATTR_COMPRESSION_MASK != 0 {
        return Err(wire_err("compressed record batches are unsupported"));
    }
    let records_count = i32::try_from(records.len())
        .map_err(|_| wire_err("too many records in a single RecordBatch"))?;
    let last_offset_delta = records_count - 1;
    let base_timestamp = records[0].timestamp;
    let max_timestamp = records
        .iter()
        .map(|r| r.timestamp)
        .max()
        .unwrap_or(base_timestamp);

    let mut records_buf = Vec::new();
    let mut single_body = Vec::new();
    for (idx, rec) in records.iter().enumerate() {
        single_body.clear();
        // Record attributes (int8, always 0 in v2)
        single_body.push(0u8);
        // timestampDelta (varlong)
        let delta = rec
            .timestamp
            .checked_sub(base_timestamp)
            .ok_or_else(|| wire_err("timestamp delta overflow"))?;
        encode_varlong(delta, &mut single_body);
        // offsetDelta (varint)
        encode_varint(idx as i32, &mut single_body);
        // keyLength + key
        match &rec.key {
            Some(k) => {
                let klen =
                    i32::try_from(k.len()).map_err(|_| wire_err("record key exceeds i32::MAX"))?;
                encode_varint(klen, &mut single_body);
                single_body.extend_from_slice(k);
            }
            None => encode_varint(-1, &mut single_body),
        }
        // valueLen + value
        match &rec.value {
            Some(v) => {
                let vlen = i32::try_from(v.len())
                    .map_err(|_| wire_err("record value exceeds i32::MAX"))?;
                encode_varint(vlen, &mut single_body);
                single_body.extend_from_slice(v);
            }
            None => encode_varint(-1, &mut single_body),
        }
        // headersCount + headers
        let hcount = i32::try_from(rec.headers.len())
            .map_err(|_| wire_err("record headers exceed i32::MAX"))?;
        encode_varint(hcount, &mut single_body);
        for (hk, hv) in &rec.headers {
            let hk_len = i32::try_from(hk.len())
                .map_err(|_| wire_err("record header key exceeds i32::MAX"))?;
            encode_varint(hk_len, &mut single_body);
            single_body.extend_from_slice(hk.as_bytes());
            match hv {
                Some(val) => {
                    let hv_len = i32::try_from(val.len())
                        .map_err(|_| wire_err("record header value exceeds i32::MAX"))?;
                    encode_varint(hv_len, &mut single_body);
                    single_body.extend_from_slice(val);
                }
                None => encode_varint(-1, &mut single_body),
            }
        }

        let rec_len = i32::try_from(single_body.len())
            .map_err(|_| wire_err("encoded Kafka record exceeds i32::MAX"))?;
        encode_varint(rec_len, &mut records_buf);
        records_buf.extend_from_slice(&single_body);
    }

    // Build post-CRC payload (40-byte attributes..recordsCount header + records_buf)
    let mut post_crc = WireWriter::with_capacity(40 + records_buf.len());
    post_crc.put_i16(opts.attributes);
    post_crc.put_i32(last_offset_delta);
    post_crc.put_i64(base_timestamp);
    post_crc.put_i64(max_timestamp);
    post_crc.put_i64(opts.producer_id);
    post_crc.put_i16(opts.producer_epoch);
    post_crc.put_i32(opts.base_sequence);
    post_crc.put_i32(records_count);
    post_crc.put_raw(&records_buf);
    let post_crc_bytes = post_crc.into_inner();

    let crc = crc32c(&post_crc_bytes);
    // batchLength covers partitionLeaderEpoch (4) + magic (1) + crc (4) + post_crc_bytes
    let batch_length = i32::try_from(9 + post_crc_bytes.len())
        .map_err(|_| wire_err("encoded RecordBatch exceeds i32::MAX"))?;

    let mut batch = WireWriter::with_capacity(12 + batch_length as usize);
    batch.put_i64(opts.base_offset);
    batch.put_i32(batch_length);
    batch.put_i32(opts.partition_leader_epoch);
    batch.put_i8(RECORD_BATCH_MAGIC_V2);
    batch.put_u32(crc);
    batch.put_raw(&post_crc_bytes);
    Ok(batch.into_inner())
}

/// Encode a synthetic transactional control RecordBatch v2 (COMMIT or ABORT marker) for testing/inspection.
pub fn encode_control_batch_v2(
    base_offset: i64,
    timestamp: i64,
    producer_id: i64,
    producer_epoch: i16,
    committed: bool,
) -> Result<Vec<u8>> {
    let control_type = if committed {
        CONTROL_RECORD_COMMIT
    } else {
        CONTROL_RECORD_ABORT
    };
    let mut key = Vec::with_capacity(4);
    key.extend_from_slice(&0i16.to_be_bytes()); // control record schema version = 0
    key.extend_from_slice(&control_type.to_be_bytes());
    let mut value = Vec::with_capacity(6);
    value.extend_from_slice(&0i16.to_be_bytes()); // version = 0
    value.extend_from_slice(&0i32.to_be_bytes()); // coordinator_epoch = 0
    let opts = RecordBatchEncodeOptions {
        base_offset,
        partition_leader_epoch: 0,
        attributes: ATTR_TRANSACTIONAL | ATTR_CONTROL_BATCH,
        producer_id,
        producer_epoch,
        base_sequence: -1,
    };
    encode_record_batch_v2(
        &[RawRecordInput::new(Some(key), Some(value), timestamp)],
        &opts,
    )
}

/// Decode concatenated Kafka RecordBatch v2 frames from a Fetch payload.
/// Control batches (`attributes & 0x0020 != 0`) are decoded for offset advancement & control marker
/// type (`ABORT = 0`, `COMMIT = 1`), while skipping their internal marker payloads from `records`.
pub fn decode_record_batches_v2(buf: &[u8]) -> Result<Vec<DecodedRecordBatch>> {
    let mut batches = Vec::new();
    let mut pos = 0usize;
    while pos < buf.len() {
        // Fetch responses may end with a truncated trailing batch cut at max_bytes.
        if buf.len() - pos < 12 {
            if !batches.is_empty() {
                break;
            }
            return Err(wire_err("truncated RecordBatch prefix (< 12 bytes)"));
        }
        let base_offset = i64::from_be_bytes(buf[pos..pos + 8].try_into().unwrap());
        let batch_length = i32::from_be_bytes(buf[pos + 8..pos + 12].try_into().unwrap());
        if batch_length < 49 {
            return Err(wire_err(format!(
                "invalid RecordBatch v2 batch_length {batch_length} (< 49)"
            )));
        }
        let total_len = 12usize + (batch_length as usize);
        if pos + total_len > buf.len() {
            if !batches.is_empty() {
                break;
            }
            return Err(wire_err(
                "truncated first RecordBatch in buffer (partition_max_bytes too small)",
            ));
        }

        let frame = &buf[pos..pos + total_len];
        pos += total_len;

        let mut hr = WireReader::new(&frame[12..RECORD_BATCH_HEADER_LEN]);
        let partition_leader_epoch = hr.read_i32()?;
        let magic = hr.read_i8()?;
        if magic != RECORD_BATCH_MAGIC_V2 {
            return Err(wire_err(format!(
                "unsupported Kafka RecordBatch magic {magic} (expected v2)"
            )));
        }
        let expected_crc = hr.read_u32()?;
        let actual_crc = crc32c(&frame[21..]);
        if actual_crc != expected_crc {
            return Err(wire_err(format!(
                "RecordBatch v2 CRC32C mismatch: expected {expected_crc:#010x}, got {actual_crc:#010x}"
            )));
        }
        let attributes = hr.read_i16()?;
        if (attributes & ATTR_COMPRESSION_MASK) != 0 {
            return Err(wire_err(format!(
                "compressed RecordBatch (codec={}) is not supported without external codecs",
                attributes & ATTR_COMPRESSION_MASK
            )));
        }
        let last_offset_delta = hr.read_i32()?;
        let base_timestamp = hr.read_i64()?;
        let max_timestamp = hr.read_i64()?;
        let producer_id = hr.read_i64()?;
        let producer_epoch = hr.read_i16()?;
        let base_sequence = hr.read_i32()?;
        let records_count = hr.read_i32()?;
        // Even the smallest v2 record has a length prefix and six body fields.
        if records_count < 0 || records_count as usize > (frame.len() - RECORD_BATCH_HEADER_LEN) / 7
        {
            return Err(wire_err("invalid records_count in RecordBatch v2"));
        }
        if base_offset < 0 || last_offset_delta < 0 {
            return Err(wire_err("negative batch offset or last offset delta"));
        }

        let is_transactional = (attributes & ATTR_TRANSACTIONAL) != 0;
        let is_control = (attributes & ATTR_CONTROL_BATCH) != 0;
        let next_offset = base_offset
            .checked_add(i64::from(last_offset_delta) + 1)
            .ok_or_else(|| wire_err("batch offset overflow"))?;

        let records_slice = &frame[RECORD_BATCH_HEADER_LEN..];
        let mut rpos = 0usize;
        let mut user_records = Vec::with_capacity(if is_control {
            0
        } else {
            records_count as usize
        });
        let mut control_type = None;

        for _ in 0..records_count {
            let rec_len = decode_varint(records_slice, &mut rpos)?;
            if rec_len < 0 {
                return Err(wire_err("negative Record length in RecordBatch v2"));
            }
            let rec_end = rpos
                .checked_add(rec_len as usize)
                .filter(|&e| e <= records_slice.len())
                .ok_or_else(|| wire_err("truncated Record inside RecordBatch v2"))?;
            let rec_body = &records_slice[rpos..rec_end];
            rpos = rec_end;

            let mut bpos = 0usize;
            if bpos >= rec_body.len() {
                return Err(wire_err("empty Record body in RecordBatch v2"));
            }
            let _rec_attributes = rec_body[bpos] as i8;
            bpos += 1;
            let timestamp_delta = decode_varlong(rec_body, &mut bpos)?;
            let offset_delta = decode_varint(rec_body, &mut bpos)?;

            if !(0..=last_offset_delta).contains(&offset_delta) {
                return Err(wire_err("record offset outside batch"));
            }
            let key_len = decode_varint(rec_body, &mut bpos)?;
            if key_len < -1 {
                return Err(wire_err("invalid record key length"));
            }
            let key = if key_len < 0 {
                None
            } else {
                let kend = bpos
                    .checked_add(key_len as usize)
                    .filter(|&e| e <= rec_body.len())
                    .ok_or_else(|| wire_err("truncated Record key in RecordBatch v2"))?;
                let k = rec_body[bpos..kend].to_vec();
                bpos = kend;
                Some(k)
            };

            let val_len = decode_varint(rec_body, &mut bpos)?;
            if val_len < -1 {
                return Err(wire_err("invalid record value length"));
            }
            let value = if val_len < 0 {
                None
            } else {
                let vend = bpos
                    .checked_add(val_len as usize)
                    .filter(|&e| e <= rec_body.len())
                    .ok_or_else(|| wire_err("truncated Record value in RecordBatch v2"))?;
                let v = rec_body[bpos..vend].to_vec();
                bpos = vend;
                Some(v)
            };

            let headers_count = decode_varint(rec_body, &mut bpos)?;
            if headers_count < 0 {
                return Err(wire_err("negative headersCount in Record v2"));
            }
            for _ in 0..headers_count {
                let hk_len = decode_varint(rec_body, &mut bpos)?;
                if hk_len < 0 {
                    return Err(wire_err("negative header key length in Record v2"));
                }
                bpos = bpos
                    .checked_add(hk_len as usize)
                    .filter(|&e| e <= rec_body.len())
                    .ok_or_else(|| wire_err("truncated header key in Record v2"))?;
                let hv_len = decode_varint(rec_body, &mut bpos)?;
                if hv_len < -1 {
                    return Err(wire_err("invalid record header value length"));
                }
                if hv_len >= 0 {
                    bpos = bpos
                        .checked_add(hv_len as usize)
                        .filter(|&e| e <= rec_body.len())
                        .ok_or_else(|| wire_err("truncated header value in Record v2"))?;
                }
            }

            if bpos != rec_body.len() {
                return Err(wire_err("trailing bytes in Kafka record"));
            }
            if is_control {
                if control_type.is_none() {
                    if let Some(k) = &key {
                        if k.len() >= 4 {
                            control_type = Some(i16::from_be_bytes([k[2], k[3]]));
                        }
                    }
                }
            } else {
                user_records.push(DecodedRecord {
                    offset: base_offset + i64::from(offset_delta),
                    timestamp: if attributes & 0x08 != 0 {
                        max_timestamp // LogAppendTime applies to the entire batch.
                    } else {
                        base_timestamp
                            .checked_add(timestamp_delta)
                            .ok_or_else(|| wire_err("record timestamp overflow"))?
                    },
                    key,
                    value,
                });
            }
        }

        if rpos != records_slice.len() {
            return Err(wire_err("trailing bytes in Kafka RecordBatch"));
        }
        batches.push(DecodedRecordBatch {
            header: RecordBatchHeader {
                base_offset,
                batch_length,
                partition_leader_epoch,
                magic,
                crc32c: expected_crc,
                attributes,
                last_offset_delta,
                base_timestamp,
                max_timestamp,
                producer_id,
                producer_epoch,
                base_sequence,
                records_count,
            },
            is_transactional,
            is_control,
            control_type,
            next_offset,
            records: user_records,
        });
    }
    Ok(batches)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AbortedTxn {
    pub producer_id: i64,
    pub first_offset: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FilteredFetchRecords {
    pub records: Vec<DecodedRecord>,
    pub next_fetch_offset: i64,
}

/// Filter decoded RecordBatch v2 frames according to `fetch_offset`, `isolation_level`,
/// `aborted_transactions` (from Fetch v4+ response), and control-batch markers.
pub fn filter_fetch_batches(
    batches: &[DecodedRecordBatch],
    fetch_offset: i64,
    isolation_level: i8,
    aborted_transactions: &[AbortedTxn],
) -> FilteredFetchRecords {
    let mut sorted_aborted = aborted_transactions.to_vec();
    sorted_aborted.sort_by_key(|t| t.first_offset);

    let mut aborted_idx = 0usize;
    let mut active_aborted_pids = BTreeSet::new();
    let mut next_fetch_offset = fetch_offset;
    let mut records = Vec::new();

    for batch in batches {
        if batch.next_offset > next_fetch_offset {
            next_fetch_offset = batch.next_offset;
        }
        if isolation_level == ISOLATION_READ_COMMITTED {
            while aborted_idx < sorted_aborted.len()
                && sorted_aborted[aborted_idx].first_offset < batch.next_offset
            {
                active_aborted_pids.insert(sorted_aborted[aborted_idx].producer_id);
                aborted_idx += 1;
            }
        }
        if batch.is_control {
            if isolation_level == ISOLATION_READ_COMMITTED
                && (batch.control_type == Some(CONTROL_RECORD_ABORT)
                    || batch.control_type.is_none())
            {
                active_aborted_pids.remove(&batch.header.producer_id);
            }
            continue;
        }
        if isolation_level == ISOLATION_READ_COMMITTED
            && batch.is_transactional
            && active_aborted_pids.contains(&batch.header.producer_id)
        {
            continue;
        }
        for rec in &batch.records {
            if rec.offset >= fetch_offset {
                records.push(rec.clone());
            }
        }
    }

    FilteredFetchRecords {
        records,
        next_fetch_offset,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApiVersionRange {
    pub api_key: i16,
    pub min_version: i16,
    pub max_version: i16,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrokerNode {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionMetadata {
    pub error_code: i16,
    pub partition_index: i32,
    pub leader_id: i32,
    pub replica_nodes: Vec<i32>,
    pub isr_nodes: Vec<i32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicMetadata {
    pub error_code: i16,
    pub name: String,
    pub is_internal: bool,
    pub partitions: Vec<PartitionMetadata>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetadataResponse {
    pub brokers: Vec<BrokerNode>,
    pub controller_id: i32,
    pub topics: Vec<TopicMetadata>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionOffsetInfo {
    pub partition_index: i32,
    pub error_code: i16,
    pub timestamp: i64,
    pub offset: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProducePartitionResult {
    pub topic: String,
    pub partition_index: i32,
    pub error_code: i16,
    pub base_offset: i64,
    pub log_append_time_ms: i64,
    pub log_start_offset: i64,
}

#[derive(Clone, Debug)]
pub struct FetchPartitionRequest {
    pub topic: String,
    pub partition: i32,
    pub fetch_offset: i64,
    pub max_wait_ms: i32,
    pub partition_max_bytes: i32,
    pub isolation_level: i8,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchPartitionResult {
    pub partition_index: i32,
    pub error_code: i16,
    pub high_watermark: i64,
    pub last_stable_offset: i64,
    pub aborted_transactions: Vec<AbortedTxn>,
    pub records: Vec<DecodedRecord>,
    pub next_fetch_offset: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoordinatorNode {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProducerIdentity {
    pub producer_id: i64,
    pub producer_epoch: i16,
}

/// A topic and its partition-indexed encoded record batches.
pub type TopicBatches = (String, Vec<(i32, Vec<u8>)>);

/// Synchronous Apache Kafka Binary Wire Protocol client backed by `std::net::TcpStream`.
pub struct KafkaWireClient {
    bootstrap_servers: String,
    client_id: String,
    correlation_id: i32,
    stream: Option<TcpStream>,
    timeout: Duration,
}

impl KafkaWireClient {
    pub fn connect(bootstrap_servers: impl Into<String>) -> Result<Self> {
        let bootstrap_servers = bootstrap_servers.into();
        let stream = Self::open_stream(&bootstrap_servers, DEFAULT_SOCKET_TIMEOUT)?;
        Ok(Self {
            bootstrap_servers,
            client_id: "rust-flink-m14".into(),
            correlation_id: 0,
            stream: Some(stream),
            timeout: DEFAULT_SOCKET_TIMEOUT,
        })
    }

    fn open_stream(servers: &str, timeout: Duration) -> Result<TcpStream> {
        let mut last_err = None;
        for candidate in servers.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let addrs = match candidate.to_socket_addrs() {
                Ok(a) => a,
                Err(e) => {
                    last_err = Some(e.to_string());
                    continue;
                }
            };
            for sock_addr in addrs {
                match TcpStream::connect_timeout(&sock_addr, timeout) {
                    Ok(stream) => {
                        let _ = stream.set_nodelay(true);
                        stream
                            .set_read_timeout(Some(timeout))
                            .map_err(|e| wire_err(format!("set_read_timeout failed: {e}")))?;
                        stream
                            .set_write_timeout(Some(timeout))
                            .map_err(|e| wire_err(format!("set_write_timeout failed: {e}")))?;
                        return Ok(stream);
                    }
                    Err(e) => last_err = Some(e.to_string()),
                }
            }
        }
        Err(wire_err(format!(
            "failed to connect to Kafka broker '{}': {}",
            servers,
            last_err.unwrap_or_else(|| "empty bootstrap address".into())
        )))
    }

    fn next_correlation_id(&mut self) -> i32 {
        self.correlation_id = self.correlation_id.wrapping_add(1);
        if self.correlation_id <= 0 {
            self.correlation_id = 1;
        }
        self.correlation_id
    }

    fn exchange_once(stream: &mut TcpStream, frame: &[u8]) -> std::io::Result<Vec<u8>> {
        stream.write_all(frame)?;
        stream.flush()?;
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf)?;
        let resp_len = i32::from_be_bytes(len_buf);
        if !(4..=MAX_FRAME_SIZE).contains(&resp_len) {
            return Err(std::io::Error::new(
                ErrorKind::InvalidData,
                format!("invalid Kafka response frame size {resp_len}"),
            ));
        }
        let mut payload = vec![0u8; resp_len as usize];
        stream.read_exact(&mut payload)?;
        Ok(payload)
    }

    pub fn send_request(&mut self, api_key: i16, api_version: i16, body: &[u8]) -> Result<Vec<u8>> {
        let corr_id = self.next_correlation_id();
        let frame =
            encode_request_frame_v1(api_key, api_version, corr_id, Some(&self.client_id), body)?;

        for attempt in 0..2 {
            if self.stream.is_none() {
                self.stream = Some(Self::open_stream(&self.bootstrap_servers, self.timeout)?);
            }
            let stream = self.stream.as_mut().unwrap();
            match Self::exchange_once(stream, &frame) {
                Ok(payload) => {
                    let (resp_corr_id, resp_body) = decode_response_header_v0(&payload)?;
                    if resp_corr_id != corr_id {
                        self.stream = None;
                        return Err(wire_err(format!(
                            "Kafka correlation_id mismatch: expected {corr_id}, got {resp_corr_id}"
                        )));
                    }
                    return Ok(resp_body.to_vec());
                }
                Err(e)
                    if attempt == 0
                        // A lost response does not tell us whether the write took effect.
                        && matches!(api_key, API_KEY_METADATA | API_KEY_FETCH | API_KEY_LIST_OFFSETS | API_KEY_API_VERSIONS | API_KEY_FIND_COORDINATOR)
                        && matches!(
                            e.kind(),
                            ErrorKind::UnexpectedEof
                                | ErrorKind::BrokenPipe
                                | ErrorKind::ConnectionReset
                                | ErrorKind::ConnectionAborted
                        ) =>
                {
                    self.stream = None;
                }
                Err(e) => {
                    self.stream = None;
                    return Err(wire_err(format!(
                        "Kafka RPC (api_key={api_key}, v={api_version}) I/O error: {e}"
                    )));
                }
            }
        }
        Err(wire_err("Kafka RPC failed after reconnect retry"))
    }

    /// ApiVersions (API key 18, v2).
    pub fn api_versions(&mut self) -> Result<Vec<ApiVersionRange>> {
        self.api_versions_with_version(2)
    }

    pub fn api_versions_with_version(&mut self, version: i16) -> Result<Vec<ApiVersionRange>> {
        if !(0..=2).contains(&version) {
            return Err(wire_err("expected a classic ApiVersions version (0..=2)"));
        }
        let resp = self.send_request(API_KEY_API_VERSIONS, version, &[])?;
        let mut r = WireReader::new(&resp);
        let error_code = r.read_i16()?;
        if error_code != ERR_NONE {
            return Err(kafka_code_err("ApiVersions", error_code, None));
        }
        let count = r.array_len(6)?;
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            out.push(ApiVersionRange {
                api_key: r.read_i16()?,
                min_version: r.read_i16()?,
                max_version: r.read_i16()?,
            });
        }
        if version > 0 {
            let _throttle_time_ms = r.read_i32()?;
        }
        Ok(out)
    }

    /// Metadata (API key 3, v1). Pass `None` to fetch all topics, `Some(&[])` for brokers only.
    pub fn metadata(&mut self, topics: Option<&[String]>) -> Result<MetadataResponse> {
        let mut w = WireWriter::default();
        match topics {
            None => w.put_i32(-1),
            Some(list) => {
                let len = i32::try_from(list.len())
                    .map_err(|_| wire_err("too many topics in Metadata request"))?;
                w.put_i32(len);
                for t in list {
                    w.put_string(t)?;
                }
            }
        }
        let resp = self.send_request(API_KEY_METADATA, 1, &w.into_inner())?;
        let mut r = WireReader::new(&resp);

        let broker_count = r.array_len(12)?;
        let mut brokers = Vec::with_capacity(broker_count);
        for _ in 0..broker_count {
            brokers.push(BrokerNode {
                node_id: r.read_i32()?,
                host: r.read_string()?,
                port: r.read_i32()?,
                rack: r.read_nullable_string()?,
            });
        }

        let controller_id = r.read_i32()?;

        let topic_count = r.array_len(9)?;
        let mut topic_metas = Vec::with_capacity(topic_count);
        for _ in 0..topic_count {
            let error_code = r.read_i16()?;
            let name = r.read_string()?;
            let is_internal = r.read_bool()?;
            let part_count = r.array_len(18)?;
            let mut partitions = Vec::with_capacity(part_count);
            for _ in 0..part_count {
                let p_err = r.read_i16()?;
                let partition_index = r.read_i32()?;
                let leader_id = r.read_i32()?;
                let rep_count = r.array_len(4)?;
                let mut replica_nodes = Vec::with_capacity(rep_count);
                for _ in 0..rep_count {
                    replica_nodes.push(r.read_i32()?);
                }
                let isr_count = r.array_len(4)?;
                let mut isr_nodes = Vec::with_capacity(isr_count);
                for _ in 0..isr_count {
                    isr_nodes.push(r.read_i32()?);
                }
                partitions.push(PartitionMetadata {
                    error_code: p_err,
                    partition_index,
                    leader_id,
                    replica_nodes,
                    isr_nodes,
                });
            }
            topic_metas.push(TopicMetadata {
                error_code,
                name,
                is_internal,
                partitions,
            });
        }

        Ok(MetadataResponse {
            brokers,
            controller_id,
            topics: topic_metas,
        })
    }

    /// CreateTopics (API key 19, v1). Gracefully treats `TOPIC_ALREADY_EXISTS` (36) as `Ok(())`.
    pub fn create_topics(
        &mut self,
        topic: &str,
        num_partitions: i32,
        replication_factor: i16,
        timeout_ms: i32,
    ) -> Result<()> {
        let mut w = WireWriter::default();
        w.put_i32(1); // topics array len = 1
        w.put_string(topic)?;
        w.put_i32(num_partitions);
        w.put_i16(replication_factor);
        w.put_i32(0); // replica_assignment array len = 0
        w.put_i32(0); // config_entries array len = 0
        w.put_i32(timeout_ms);
        w.put_bool(false); // validate_only = false (v1)

        let resp = self.send_request(API_KEY_CREATE_TOPICS, 1, &w.into_inner())?;
        let mut r = WireReader::new(&resp);
        if r.read_i32()? != 1 || r.read_string()? != topic {
            return Err(wire_err("unexpected topic in CreateTopics response"));
        }
        let error_code = r.read_i16()?;
        let error_msg = r.read_nullable_string()?;
        if error_code != ERR_NONE && error_code != ERR_TOPIC_ALREADY_EXISTS {
            return Err(kafka_code_err(
                "CreateTopics",
                error_code,
                error_msg.as_deref(),
            ));
        }
        Ok(())
    }

    /// ListOffsets (API key 2, v1) — supports timestamp `-1` (latest) and `-2` (earliest).
    pub fn list_offsets(
        &mut self,
        topic: &str,
        partitions: &[(i32, i64)],
    ) -> Result<Vec<PartitionOffsetInfo>> {
        self.list_offsets_with_version(topic, partitions, 1, ISOLATION_READ_UNCOMMITTED)
    }

    /// ListOffsets supporting `isolation_level` (uses v1 for READ_UNCOMMITTED, v2 for READ_COMMITTED).
    pub fn list_offsets_isolated(
        &mut self,
        topic: &str,
        partitions: &[(i32, i64)],
        isolation_level: i8,
    ) -> Result<Vec<PartitionOffsetInfo>> {
        let version = if isolation_level == ISOLATION_READ_COMMITTED {
            2
        } else {
            1
        };
        self.list_offsets_with_version(topic, partitions, version, isolation_level)
    }

    fn list_offsets_with_version(
        &mut self,
        topic: &str,
        partitions: &[(i32, i64)],
        api_version: i16,
        isolation_level: i8,
    ) -> Result<Vec<PartitionOffsetInfo>> {
        let mut w = WireWriter::default();
        w.put_i32(-1); // replica_id = -1 (consumer client)
        if api_version >= 2 {
            w.put_i8(isolation_level);
        }
        w.put_i32(1); // topics count = 1
        w.put_string(topic)?;
        let plen = i32::try_from(partitions.len())
            .map_err(|_| wire_err("too many partitions in ListOffsets"))?;
        w.put_i32(plen);
        for &(part_idx, ts) in partitions {
            w.put_i32(part_idx);
            w.put_i64(ts);
        }

        let resp = self.send_request(API_KEY_LIST_OFFSETS, api_version, &w.into_inner())?;
        let mut r = WireReader::new(&resp);
        if api_version >= 2 {
            let _throttle_time_ms = r.read_i32()?;
        }
        let tcount = r.array_len(6)?;
        let mut out = Vec::with_capacity(partitions.len());
        for _ in 0..tcount {
            if r.read_string()? != topic {
                return Err(wire_err("wrong topic in ListOffsets response"));
            }
            let pcount = r.array_len(22)?;
            for _ in 0..pcount {
                out.push(PartitionOffsetInfo {
                    partition_index: r.read_i32()?,
                    error_code: r.read_i16()?,
                    timestamp: r.read_i64()?,
                    offset: r.read_i64()?,
                });
            }
        }
        Ok(out)
    }

    /// Produce (API key 0, v7) — supports both non-transactional (`transactional_id = None`)
    /// and transactional (`transactional_id = Some(...)`) RecordBatch v2 payloads.
    pub fn produce(
        &mut self,
        transactional_id: Option<&str>,
        topic_batches: &[TopicBatches],
        timeout_ms: i32,
    ) -> Result<Vec<ProducePartitionResult>> {
        let mut w = WireWriter::default();
        w.put_nullable_string(transactional_id)?;
        w.put_i16(-1); // acks = -1 (all ISR; required for transactional/idempotent produce)
        w.put_i32(timeout_ms);
        let tlen = i32::try_from(topic_batches.len())
            .map_err(|_| wire_err("too many topics in Produce request"))?;
        w.put_i32(tlen);
        for (topic, part_batches) in topic_batches {
            w.put_string(topic)?;
            let plen = i32::try_from(part_batches.len())
                .map_err(|_| wire_err("too many partitions in Produce request"))?;
            w.put_i32(plen);
            for (part_idx, raw_batch) in part_batches {
                w.put_i32(*part_idx);
                w.put_nullable_bytes(Some(raw_batch))?;
            }
        }

        let resp = self.send_request(API_KEY_PRODUCE, 7, &w.into_inner())?;
        let mut r = WireReader::new(&resp);
        let tcount = r.array_len(6)?;
        let mut results = Vec::new();
        for _ in 0..tcount {
            let topic_name = r.read_string()?;
            let pcount = r.array_len(30)?;
            for _ in 0..pcount {
                results.push(ProducePartitionResult {
                    topic: topic_name.clone(),
                    partition_index: r.read_i32()?,
                    error_code: r.read_i16()?,
                    base_offset: r.read_i64()?,
                    log_append_time_ms: r.read_i64()?,
                    log_start_offset: r.read_i64()?,
                });
            }
        }
        let _throttle_time_ms = r.read_i32()?;
        Ok(results)
    }

    /// Fetch (API key 1, v4) — supports `READ_COMMITTED` (1) and `READ_UNCOMMITTED` (0),
    /// decodes RecordBatch v2, skips control batches and aborted transactions, and computes `next_fetch_offset`.
    pub fn fetch(&mut self, req: &FetchPartitionRequest) -> Result<FetchPartitionResult> {
        if !matches!(
            req.isolation_level,
            ISOLATION_READ_COMMITTED | ISOLATION_READ_UNCOMMITTED
        ) || req.fetch_offset < 0
        {
            return Err(wire_err("invalid Fetch isolation level or offset"));
        }
        let mut w = WireWriter::default();
        w.put_i32(-1); // replica_id = -1
        w.put_i32(req.max_wait_ms);
        w.put_i32(1); // min_bytes = 1
        w.put_i32(req.partition_max_bytes); // max_bytes
        w.put_i8(req.isolation_level);
        w.put_i32(1); // topics count = 1
        w.put_string(&req.topic)?;
        w.put_i32(1); // partitions count = 1
        w.put_i32(req.partition);
        w.put_i64(req.fetch_offset);
        w.put_i32(req.partition_max_bytes);

        let resp = self.send_request(API_KEY_FETCH, 4, &w.into_inner())?;
        let mut r = WireReader::new(&resp);
        let _throttle_time_ms = r.read_i32()?;
        if r.read_i32()? != 1 || r.read_string()? != req.topic || r.read_i32()? != 1 {
            return Err(wire_err("unexpected Fetch response topics or partitions"));
        }
        let partition_index = r.read_i32()?;
        if partition_index != req.partition {
            return Err(wire_err("wrong partition in Fetch response"));
        }
        let error_code = r.read_i16()?;
        let high_watermark = r.read_i64()?;
        let last_stable_offset = r.read_i64()?;
        let aborted_len = r.read_i32()?; // nullable array
        if aborted_len < -1 || aborted_len > (r.remaining() / 16) as i32 {
            return Err(wire_err("invalid Fetch aborted transaction count"));
        }
        let mut aborted_transactions = Vec::new();
        for _ in 0..aborted_len {
            aborted_transactions.push(AbortedTxn {
                producer_id: r.read_i64()?,
                first_offset: r.read_i64()?,
            });
        }
        let raw_records = r.read_nullable_bytes()?.unwrap_or_default();
        let mut result = FetchPartitionResult {
            partition_index,
            error_code,
            high_watermark,
            last_stable_offset,
            aborted_transactions,
            records: Vec::new(),
            next_fetch_offset: req.fetch_offset,
        };
        if error_code == ERR_NONE {
            let end = if req.isolation_level == ISOLATION_READ_COMMITTED {
                last_stable_offset
            } else {
                high_watermark
            };
            if end < 0 {
                return Err(wire_err("negative Kafka visibility boundary"));
            }
            let batches = decode_record_batches_v2(raw_records)?;
            let filtered = filter_fetch_batches(
                &batches,
                req.fetch_offset,
                req.isolation_level,
                &result.aborted_transactions,
            );
            result.records = filtered.records;
            result.records.retain(|record| record.offset < end);
            result.next_fetch_offset = filtered.next_fetch_offset.min(end).max(req.fetch_offset);
        }
        Ok(result)
    }

    /// FindCoordinator (API key 10, v1). Pass `key_type = 1` (`COORDINATOR_KEY_TRANSACTION`) for 2PC.
    pub fn find_coordinator(&mut self, key: &str, key_type: i8) -> Result<CoordinatorNode> {
        let mut payload = WireWriter::default();
        payload.put_string(key)?;
        payload.put_i8(key_type);
        let req_bytes = payload.into_inner();

        let mut last_code = ERR_NONE;
        let mut last_msg = None;
        for attempt in 0..50 {
            let resp = self.send_request(API_KEY_FIND_COORDINATOR, 1, &req_bytes)?;
            let mut r = WireReader::new(&resp);
            let _throttle_time_ms = r.read_i32()?;
            let error_code = r.read_i16()?;
            let error_msg = r.read_nullable_string()?;
            let node_id = r.read_i32()?;
            let host = r.read_string()?;
            let port = r.read_i32()?;
            if error_code == ERR_NONE {
                return Ok(CoordinatorNode {
                    node_id,
                    host,
                    port,
                });
            }
            last_code = error_code;
            last_msg = error_msg;
            if !is_retriable_coordinator_error(error_code) || attempt == 49 {
                break;
            }
            std::thread::sleep(Duration::from_millis(40));
        }
        Err(kafka_code_err(
            "FindCoordinator",
            last_code,
            last_msg.as_deref(),
        ))
    }

    /// InitProducerId (API key 22, v0).
    pub fn init_producer_id(
        &mut self,
        transactional_id: Option<&str>,
        transaction_timeout_ms: i32,
    ) -> Result<ProducerIdentity> {
        let mut payload = WireWriter::default();
        payload.put_nullable_string(transactional_id)?;
        payload.put_i32(transaction_timeout_ms);
        let req_bytes = payload.into_inner();

        let mut last_code = ERR_NONE;
        for attempt in 0..50 {
            let resp = self.send_request(API_KEY_INIT_PRODUCER_ID, 0, &req_bytes)?;
            let mut r = WireReader::new(&resp);
            let _throttle_time_ms = r.read_i32()?;
            let error_code = r.read_i16()?;
            let producer_id = r.read_i64()?;
            let producer_epoch = r.read_i16()?;
            if error_code == ERR_NONE {
                return Ok(ProducerIdentity {
                    producer_id,
                    producer_epoch,
                });
            }
            last_code = error_code;
            if !is_retriable_coordinator_error(error_code) || attempt == 49 {
                break;
            }
            std::thread::sleep(Duration::from_millis(40));
        }
        Err(kafka_code_err("InitProducerId", last_code, None))
    }

    /// AddPartitionsToTxn (API key 24, v0).
    pub fn add_partitions_to_txn(
        &mut self,
        transactional_id: &str,
        producer_id: i64,
        producer_epoch: i16,
        topics: &[(String, Vec<i32>)],
    ) -> Result<()> {
        let mut payload = WireWriter::default();
        payload.put_string(transactional_id)?;
        payload.put_i64(producer_id);
        payload.put_i16(producer_epoch);
        let tlen = i32::try_from(topics.len())
            .map_err(|_| wire_err("too many topics in AddPartitionsToTxn"))?;
        payload.put_i32(tlen);
        for (topic, partitions) in topics {
            payload.put_string(topic)?;
            let plen = i32::try_from(partitions.len())
                .map_err(|_| wire_err("too many partitions in AddPartitionsToTxn"))?;
            payload.put_i32(plen);
            for &p in partitions {
                payload.put_i32(p);
            }
        }
        let req_bytes = payload.into_inner();

        let mut last_err = (ERR_NONE, String::new());
        for attempt in 0..50 {
            let resp = self.send_request(API_KEY_ADD_PARTITIONS_TO_TXN, 0, &req_bytes)?;
            let mut r = WireReader::new(&resp);
            let _throttle_time_ms = r.read_i32()?;
            let tcount = r.array_len(6)?;
            let mut remaining: BTreeSet<_> = topics
                .iter()
                .flat_map(|(name, partitions)| {
                    partitions
                        .iter()
                        .map(move |&partition| (name.as_str(), partition))
                })
                .collect();
            let mut failed = None;
            let mut all_retriable = true;
            for _ in 0..tcount {
                let tname = r.read_str()?;
                let pcount = r.array_len(6)?;
                for _ in 0..pcount {
                    let p_idx = r.read_i32()?;
                    if !remaining.remove(&(tname, p_idx)) {
                        return Err(wire_err("unexpected AddPartitionsToTxn partition"));
                    }
                    let error_code = r.read_i16()?;
                    if error_code != ERR_NONE {
                        if !is_retriable_coordinator_error(error_code)
                            && !is_retriable_metadata_error(error_code)
                        {
                            all_retriable = false;
                        }
                        if failed.is_none() {
                            failed = Some((error_code, format!("topic={tname} partition={p_idx}")));
                        }
                    }
                }
            }
            match failed {
                None if !remaining.is_empty() => {
                    return Err(wire_err("incomplete AddPartitionsToTxn response"));
                }
                None => return Ok(()),
                Some(err) => {
                    last_err = err;
                    if !all_retriable || attempt == 49 {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(40));
                }
            }
        }
        Err(kafka_code_err(
            "AddPartitionsToTxn",
            last_err.0,
            Some(&last_err.1),
        ))
    }

    /// EndTxn (API key 26, v0).
    pub fn end_txn(
        &mut self,
        transactional_id: &str,
        producer_id: i64,
        producer_epoch: i16,
        committed: bool,
    ) -> Result<()> {
        let mut payload = WireWriter::default();
        payload.put_string(transactional_id)?;
        payload.put_i64(producer_id);
        payload.put_i16(producer_epoch);
        payload.put_bool(committed);
        let req_bytes = payload.into_inner();

        let mut last_code = ERR_NONE;
        for attempt in 0..50 {
            let resp = self.send_request(API_KEY_END_TXN, 0, &req_bytes)?;
            let mut r = WireReader::new(&resp);
            let _throttle_time_ms = r.read_i32()?;
            let error_code = r.read_i16()?;
            if error_code == ERR_NONE {
                return Ok(());
            }
            last_code = error_code;
            if !is_retriable_coordinator_error(error_code) || attempt == 49 {
                break;
            }
            std::thread::sleep(Duration::from_millis(40));
        }
        Err(kafka_code_err("EndTxn", last_code, None))
    }
}

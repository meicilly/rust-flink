//! Wire format shared with WorkerProtocol.java. Java reads lengths as signed
//! ints, flags as single bytes, and all integer fields in network byte order.
use super::JvmOperatorMetadata;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::io::{self, Write};

const INIT_OPERATOR: u8 = 0x01;
const INIT_ACK: u8 = 0x02;
const PROCESS_BATCH: u8 = 0x03;
const BATCH_RESULT: u8 = 0x04;
const STATE_GET: u8 = 0x05;
const STATE_VALUE: u8 = 0x06;
const STATE_PUT: u8 = 0x07;
const STATE_CLEAR: u8 = 0x08;
const STATE_ACK: u8 = 0x09;
const CHECKPOINT_BARRIER: u8 = 0x0a;
const CHECKPOINT_ACK: u8 = 0x0b;
const RESTORE_CHECKPOINT: u8 = 0x0c;
const RESTORE_ACK: u8 = 0x0d;
const SHUTDOWN: u8 = 0x0e;
const SHUTDOWN_ACK: u8 = 0x0f;
const ADVANCE_TIME: u8 = 0x10;
const PROCESS_BROADCAST_BATCH: u8 = 0x11;
const TAGGED_BATCH_RESULT: u8 = 0x12;
const ERROR: u8 = 0xff;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JvmRecord {
    pub key: Option<Vec<u8>>,
    pub value: Vec<u8>,
    pub timestamp: i64,
    /// Local to one producer. The matching edge consumes the tag.
    pub output_tag: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JvmInitAck {
    pub ok: bool,
    pub operator_class: String,
    pub has_state: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JvmWorkerError {
    pub code: String,
    pub message: String,
    pub recoverable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JvmFrame {
    InitOperator(JvmOperatorMetadata),
    InitAck(JvmInitAck),
    ProcessBatch(Vec<JvmRecord>),
    ProcessBroadcastBatch(Vec<JvmRecord>),
    AdvanceTime {
        current_watermark: i64,
        current_processing_time: i64,
    },
    /// Both plain and tagged replies use this variant, in collect order.
    BatchResult(Vec<JvmRecord>),
    StateGet {
        state_name: String,
        key: Vec<u8>,
    },
    StateValue(Option<Vec<u8>>),
    StatePut {
        state_name: String,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    StateClear {
        state_name: String,
        key: Vec<u8>,
    },
    StateAck,
    CheckpointBarrier {
        checkpoint_id: i64,
        timestamp: i64,
    },
    CheckpointAck {
        checkpoint_id: i64,
        state_bytes: Vec<u8>,
    },
    RestoreCheckpoint {
        checkpoint_id: i64,
        state_bytes: Vec<u8>,
    },
    RestoreAck {
        checkpoint_id: i64,
    },
    Shutdown,
    ShutdownAck,
    Error(JvmWorkerError),
}

fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Serialization, message)
}

pub(super) fn checked_len(len: u32, max_frame_bytes: usize) -> Result<usize> {
    let len = len as usize;
    if len == 0 || len > max_frame_bytes || len > i32::MAX as usize {
        return Err(invalid(format!(
            "invalid JVM frame length {len} (limit {max_frame_bytes})"
        )));
    }
    Ok(len)
}

/// A single bounded buffer, including space for the length and message type.
/// Both JSON and binary writes enforce the limit before copying the field.
struct Encoder {
    bytes: Vec<u8>,
    limit: usize,
}

impl Encoder {
    fn new(limit: usize) -> Result<Self> {
        checked_len(1, limit)?;
        Ok(Self {
            bytes: vec![0; 5],
            limit: limit.min(i32::MAX as usize) + 4,
        })
    }

    fn put(&mut self, bytes: &[u8]) -> Result<()> {
        if bytes.len() > self.limit - self.bytes.len() {
            return Err(invalid("JVM frame exceeds size limit"));
        }
        self.bytes
            .try_reserve(bytes.len())
            .map_err(|e| invalid(e.to_string()))?;
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    fn len(&mut self, n: usize) -> Result<()> {
        let len = i32::try_from(n).map_err(|_| invalid("JVM length exceeds Integer.MAX_VALUE"))?;
        self.put(&len.to_be_bytes())
    }

    fn blob(&mut self, bytes: &[u8]) -> Result<()> {
        self.len(bytes.len())?;
        self.put(bytes)
    }

    fn optional(&mut self, value: Option<&[u8]>) -> Result<()> {
        self.put(&[u8::from(value.is_some())])?;
        if let Some(bytes) = value {
            self.blob(bytes)?;
        }
        Ok(())
    }

    fn json(&mut self, object: &impl Serialize) -> Result<()> {
        serde_json::to_writer(self, object).map_err(|e| invalid(e.to_string()))
    }

    fn finish(mut self, tag: u8) -> Vec<u8> {
        let len = (self.bytes.len() - 4) as u32;
        self.bytes[..4].copy_from_slice(&len.to_be_bytes());
        self.bytes[4] = tag;
        self.bytes
    }

    fn batch(mut self, tag: u8, records: &[JvmRecord]) -> Result<Vec<u8>> {
        self.len(records.len())?;
        let mut tags = 0;
        for record in records {
            self.optional(record.key.as_deref())?;
            self.blob(&record.value)?;
            self.put(&record.timestamp.to_be_bytes())?;
            tags += usize::from(record.output_tag.is_some());
        }
        if tags != 0 {
            if tag != BATCH_RESULT {
                return Err(invalid("output tag on JVM input record"));
            }
            self.len(tags)?;
            for (index, record) in records.iter().enumerate() {
                if let Some(id) = &record.output_tag {
                    self.len(index)?;
                    self.blob(id.as_bytes())?;
                }
            }
            return Ok(self.finish(TAGGED_BATCH_RESULT));
        }
        Ok(self.finish(tag))
    }

    fn snapshot(mut self, tag: u8, id: i64, state: &[u8]) -> Result<Vec<u8>> {
        self.put(&id.to_be_bytes())?;
        self.blob(state)?;
        Ok(self.finish(tag))
    }
}

impl Write for Encoder {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.put(data).map_err(io::Error::other)?;
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// The operator can send borrowed inputs without first cloning every record or snapshot.
pub(super) fn encode_batch(batch: &[JvmRecord], broadcast: bool, limit: usize) -> Result<Vec<u8>> {
    let tag = if broadcast {
        PROCESS_BROADCAST_BATCH
    } else {
        PROCESS_BATCH
    };
    Encoder::new(limit)?.batch(tag, batch)
}

pub(super) fn encode_restore(id: i64, state: &[u8], limit: usize) -> Result<Vec<u8>> {
    Encoder::new(limit)?.snapshot(RESTORE_CHECKPOINT, id, state)
}

impl JvmFrame {
    /// Encode a complete length-prefixed frame.
    pub fn encode(&self, max_frame_bytes: usize) -> Result<Vec<u8>> {
        let mut out = Encoder::new(max_frame_bytes)?;
        let tag = match self {
            Self::InitOperator(init) => {
                out.json(init)?;
                INIT_OPERATOR
            }
            Self::InitAck(ack) => {
                out.json(ack)?;
                INIT_ACK
            }
            Self::ProcessBatch(records) => return out.batch(PROCESS_BATCH, records),
            Self::ProcessBroadcastBatch(records) => {
                return out.batch(PROCESS_BROADCAST_BATCH, records)
            }
            Self::AdvanceTime {
                current_watermark,
                current_processing_time,
            } => {
                out.put(&current_watermark.to_be_bytes())?;
                out.put(&current_processing_time.to_be_bytes())?;
                ADVANCE_TIME
            }
            Self::BatchResult(records) => return out.batch(BATCH_RESULT, records),
            Self::StateGet { state_name, key } => {
                out.blob(state_name.as_bytes())?;
                out.blob(key)?;
                STATE_GET
            }
            Self::StateValue(value) => {
                out.optional(value.as_deref())?;
                STATE_VALUE
            }
            Self::StatePut {
                state_name,
                key,
                value,
            } => {
                out.blob(state_name.as_bytes())?;
                out.blob(key)?;
                out.blob(value)?;
                STATE_PUT
            }
            Self::StateClear { state_name, key } => {
                out.blob(state_name.as_bytes())?;
                out.blob(key)?;
                STATE_CLEAR
            }
            Self::StateAck => STATE_ACK,
            Self::CheckpointBarrier {
                checkpoint_id,
                timestamp,
            } => {
                out.put(&checkpoint_id.to_be_bytes())?;
                out.put(&timestamp.to_be_bytes())?;
                CHECKPOINT_BARRIER
            }
            Self::CheckpointAck {
                checkpoint_id,
                state_bytes,
            } => {
                return out.snapshot(CHECKPOINT_ACK, *checkpoint_id, state_bytes);
            }
            Self::RestoreCheckpoint {
                checkpoint_id,
                state_bytes,
            } => {
                return out.snapshot(RESTORE_CHECKPOINT, *checkpoint_id, state_bytes);
            }
            Self::RestoreAck { checkpoint_id } => {
                out.put(&checkpoint_id.to_be_bytes())?;
                RESTORE_ACK
            }
            Self::Shutdown => SHUTDOWN,
            Self::ShutdownAck => SHUTDOWN_ACK,
            Self::Error(error) => {
                out.json(error)?;
                ERROR
            }
        };
        Ok(out.finish(tag))
    }

    /// Decode exactly one frame, rejecting trailing bytes both inside and outside it.
    pub fn decode(bytes: &[u8], max_frame_bytes: usize) -> Result<Self> {
        let mut input = Decoder(bytes);
        let len = checked_len(u32::from_be_bytes(input.fixed()?), max_frame_bytes)?;
        if input.0.len() != len {
            return Err(invalid("JVM frame does not match its length prefix"));
        }
        Self::decode_body(input.0)
    }

    pub(super) fn decode_body(body: &[u8]) -> Result<Self> {
        let mut data = Decoder(body);
        let [tag] = data.fixed()?;
        let frame = match tag {
            INIT_OPERATOR => Self::InitOperator(data.json()?),
            INIT_ACK => Self::InitAck(data.json()?),
            PROCESS_BATCH => Self::ProcessBatch(data.batch()?),
            PROCESS_BROADCAST_BATCH => Self::ProcessBroadcastBatch(data.batch()?),
            ADVANCE_TIME => Self::AdvanceTime {
                current_watermark: data.long()?,
                current_processing_time: data.long()?,
            },
            BATCH_RESULT => Self::BatchResult(data.batch()?),
            TAGGED_BATCH_RESULT => {
                let mut records = data.batch()?;
                data.tags(&mut records)?;
                Self::BatchResult(records)
            }
            STATE_GET => Self::StateGet {
                state_name: data.name()?,
                key: data.blob()?,
            },
            STATE_VALUE => Self::StateValue(data.optional()?),
            STATE_PUT => Self::StatePut {
                state_name: data.name()?,
                key: data.blob()?,
                value: data.blob()?,
            },
            STATE_CLEAR => Self::StateClear {
                state_name: data.name()?,
                key: data.blob()?,
            },
            STATE_ACK => Self::StateAck,
            CHECKPOINT_BARRIER => Self::CheckpointBarrier {
                checkpoint_id: data.long()?,
                timestamp: data.long()?,
            },
            CHECKPOINT_ACK => Self::CheckpointAck {
                checkpoint_id: data.long()?,
                state_bytes: data.blob()?,
            },
            RESTORE_CHECKPOINT => Self::RestoreCheckpoint {
                checkpoint_id: data.long()?,
                state_bytes: data.blob()?,
            },
            RESTORE_ACK => Self::RestoreAck {
                checkpoint_id: data.long()?,
            },
            SHUTDOWN => Self::Shutdown,
            SHUTDOWN_ACK => Self::ShutdownAck,
            ERROR => Self::Error(data.json()?),
            _ => return Err(invalid(format!("unknown JVM message type 0x{tag:02x}"))),
        };
        if !data.0.is_empty() {
            return Err(invalid("trailing bytes in JVM payload"));
        }
        Ok(frame)
    }
}

struct Decoder<'a>(&'a [u8]);

impl Decoder<'_> {
    fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        let (bytes, tail) = self
            .0
            .split_first_chunk()
            .ok_or_else(|| invalid("truncated JVM payload"))?;
        self.0 = tail;
        Ok(*bytes)
    }

    fn long(&mut self) -> Result<i64> {
        Ok(i64::from_be_bytes(self.fixed()?))
    }

    fn len(&mut self) -> Result<usize> {
        usize::try_from(i32::from_be_bytes(self.fixed()?))
            .map_err(|_| invalid("negative JVM length"))
    }

    fn blob(&mut self) -> Result<Vec<u8>> {
        let len = self.len()?;
        let (value, tail) = self
            .0
            .split_at_checked(len)
            .ok_or_else(|| invalid("invalid JVM byte string length"))?;
        self.0 = tail;
        Ok(value.to_vec())
    }

    fn name(&mut self) -> Result<String> {
        String::from_utf8(self.blob()?).map_err(|_| invalid("JVM name is not UTF-8"))
    }

    fn optional(&mut self) -> Result<Option<Vec<u8>>> {
        match self.fixed()? {
            [0] => Ok(None),
            [1] => Ok(Some(self.blob()?)),
            _ => Err(invalid("expected a 0 or 1 JVM flag")),
        }
    }

    fn batch(&mut self) -> Result<Vec<JvmRecord>> {
        let count = self.len()?;
        // Even a null key and an empty value require a flag, a length and a timestamp.
        if count > self.0.len() / (1 + 4 + 8) {
            return Err(invalid("invalid JVM batch count"));
        }
        let mut records = Vec::new();
        records
            .try_reserve_exact(count)
            .map_err(|e| invalid(e.to_string()))?;
        for _ in 0..count {
            records.push(JvmRecord {
                key: self.optional()?,
                value: self.blob()?,
                timestamp: self.long()?,
                output_tag: None,
            });
        }
        Ok(records)
    }

    fn tags(&mut self, records: &mut [JvmRecord]) -> Result<()> {
        let count = self.len()?;
        if count == 0 || count > records.len() {
            return Err(invalid("invalid JVM tag count"));
        }
        let mut next = 0;
        for _ in 0..count {
            let index = self.len()?;
            if index < next || index >= records.len() {
                return Err(invalid("invalid or unordered JVM tag index"));
            }
            records[index].output_tag = Some(self.name()?);
            next = index + 1;
        }
        Ok(())
    }

    fn json<T: DeserializeOwned>(&mut self) -> Result<T> {
        let bytes = std::mem::take(&mut self.0);
        if bytes.trim_ascii_start().first() != Some(&b'{') {
            return Err(invalid("expected a JVM JSON object"));
        }
        serde_json::from_slice(bytes).map_err(|e| invalid(e.to_string()))
    }
}

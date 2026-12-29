//! Every frame starts with a big-endian u32 payload length, u8 magic/version,
//! u8 kind and u32 instruction or bundle ID. All integers are big endian.
//!
//! | Kind | Payload |
//! | --- | --- |
//! | 1, request | u8 opcode (1 + descriptor JSON, 2 start, 3 finish, 4 shutdown) |
//! | 2, response | u8 opcode (1 ack, 2 finished, 3 + u32 error code + UTF-8 message) |
//! | 3, data | u32 transform ID byte length, UTF-8 ID, u8 final flag, raw record |
//! | 4, timer | i64 timestamp in milliseconds, raw key |

mod batch;
pub use batch::*;

use crate::{invalid, PythonUdfDescriptor};
use bytes::BufMut;
use rh_common_error::Result;
use std::io;

pub const FRAME_HEADER_LEN: usize = 10;
pub const MAGIC_VERSION: u8 = 0xf1;

const REQUEST: u8 = 1;
const RESPONSE: u8 = 2;
const DATA: u8 = 3;
const TIMER: u8 = 4;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlRequest {
    RegisterUdf(PythonUdfDescriptor),
    StartBundle,
    FinishBundle,
    Shutdown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlResponse {
    Ack,
    BundleFinished,
    Error { code: u32, message: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    ControlRequest {
        instruction_id: u32,
        request: ControlRequest,
    },
    ControlResponse {
        instruction_id: u32,
        response: ControlResponse,
    },
    DataElement {
        bundle_id: u32,
        transform_id: String,
        payload: Vec<u8>,
        is_last_in_bundle: bool,
    },
    TimerElement {
        bundle_id: u32,
        timestamp_ms: i64,
        key: Vec<u8>,
    },
}

impl Frame {
    pub fn id(&self) -> u32 {
        match self {
            Self::ControlRequest { instruction_id, .. }
            | Self::ControlResponse { instruction_id, .. } => *instruction_id,
            Self::DataElement { bundle_id, .. } | Self::TimerElement { bundle_id, .. } => {
                *bundle_id
            }
        }
    }
}

fn length(n: usize) -> Result<u32> {
    n.try_into().map_err(|_| invalid("wire length exceeds u32"))
}

fn put_blob(out: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
    out.put_u32(length(bytes.len())?);
    out.extend_from_slice(bytes);
    Ok(())
}

fn check_size(size: usize, limit: usize) -> Result<()> {
    if size > limit {
        return Err(invalid(format!("frame size {size} exceeds limit {limit}")));
    }
    Ok(())
}

// Bound the JSON writer too. A small wire limit must not require first
// materializing the entire serialized function as a JSON byte array.
struct FrameWriter {
    bytes: Vec<u8>,
    limit: usize,
}

impl FrameWriter {
    fn append(&mut self, bytes: &[u8]) -> Result<()> {
        check_size(self.bytes.len().saturating_add(bytes.len()), self.limit)?;
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }
}

impl io::Write for FrameWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.append(bytes).map_err(io::Error::other)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub fn encode_frame(frame: &Frame, max_frame_bytes: usize) -> Result<Vec<u8>> {
    let kind = match frame {
        Frame::ControlRequest { .. } => REQUEST,
        Frame::ControlResponse { .. } => RESPONSE,
        Frame::DataElement { .. } => DATA,
        Frame::TimerElement { .. } => TIMER,
    };
    let mut out = FrameWriter {
        bytes: vec![0, 0, 0, 0, MAGIC_VERSION, kind],
        limit: max_frame_bytes,
    };
    out.bytes.put_u32(frame.id());
    match frame {
        Frame::ControlRequest { request, .. } => match request {
            ControlRequest::RegisterUdf(udf) => {
                out.bytes.put_u8(1);
                udf.write_to(&mut out)?;
            }
            ControlRequest::StartBundle => out.bytes.put_u8(2),
            ControlRequest::FinishBundle => out.bytes.put_u8(3),
            ControlRequest::Shutdown => out.bytes.put_u8(4),
        },
        Frame::ControlResponse { response, .. } => match response {
            ControlResponse::Ack => out.bytes.put_u8(1),
            ControlResponse::BundleFinished => out.bytes.put_u8(2),
            ControlResponse::Error { code, message } => {
                out.bytes.put_u8(3);
                out.bytes.put_u32(*code);
                out.append(message.as_bytes())?;
            }
        },
        Frame::DataElement {
            transform_id,
            payload,
            is_last_in_bundle,
            ..
        } => {
            if transform_id.trim().is_empty() {
                return Err(invalid("empty transform ID"));
            }
            out.bytes.put_u32(length(transform_id.len())?);
            out.append(transform_id.as_bytes())?;
            out.bytes.put_u8(u8::from(*is_last_in_bundle));
            out.append(payload)?;
        }
        Frame::TimerElement {
            timestamp_ms, key, ..
        } => {
            out.bytes.put_i64(*timestamp_ms);
            out.append(key)?;
        }
    }
    let size = out.bytes.len();
    check_size(size, max_frame_bytes)?;
    out.bytes[..4].copy_from_slice(&length(size - FRAME_HEADER_LEN)?.to_be_bytes());
    Ok(out.bytes)
}

// Check the prefix before buffering any variable-length payload. Validate
// the other header bytes as soon as they become available on the stream.
fn frame_size(bytes: &[u8], limit: usize) -> Result<usize> {
    let prefix = bytes
        .first_chunk()
        .ok_or_else(|| invalid("truncated frame length"))?;
    let size = FRAME_HEADER_LEN
        .checked_add(u32::from_be_bytes(*prefix) as usize)
        .ok_or_else(|| invalid("frame size overflow"))?;
    check_size(size, limit)?;
    if bytes.get(4).is_some_and(|&b| b != MAGIC_VERSION) {
        return Err(invalid("invalid frame magic/version"));
    }
    if bytes
        .get(5)
        .is_some_and(|&b| !matches!(b, REQUEST | RESPONSE | DATA | TIMER))
    {
        return Err(invalid("unknown frame kind"));
    }
    Ok(size)
}

/// Decode exactly one frame. Use FrameDecoder for a stream of frames.
pub fn decode_frame(bytes: &[u8], max_frame_bytes: usize) -> Result<Frame> {
    let size = frame_size(bytes, max_frame_bytes)?;
    if bytes.len() < size {
        return Err(invalid("truncated frame"));
    }
    if bytes.len() > size {
        return Err(invalid("trailing bytes after frame"));
    }
    let mut input = Input(&bytes[6..]);
    let id = input.u32()?;
    Ok(match bytes[5] {
        REQUEST => Frame::ControlRequest {
            instruction_id: id,
            request: match input.byte()? {
                1 => ControlRequest::RegisterUdf(PythonUdfDescriptor::from_bytes(input.0)?),
                2 => input.complete(ControlRequest::StartBundle)?,
                3 => input.complete(ControlRequest::FinishBundle)?,
                4 => input.complete(ControlRequest::Shutdown)?,
                _ => return Err(invalid("unknown request opcode")),
            },
        },
        RESPONSE => Frame::ControlResponse {
            instruction_id: id,
            response: match input.byte()? {
                1 => input.complete(ControlResponse::Ack)?,
                2 => input.complete(ControlResponse::BundleFinished)?,
                3 => ControlResponse::Error {
                    code: input.u32()?,
                    message: utf8(input.0)?,
                },
                _ => return Err(invalid("unknown response opcode")),
            },
        },
        DATA => {
            let transform_id = utf8(input.blob()?)?;
            if transform_id.trim().is_empty() {
                return Err(invalid("empty transform ID"));
            }
            Frame::DataElement {
                bundle_id: id,
                transform_id,
                is_last_in_bundle: input.boolean()?,
                payload: input.0.to_vec(),
            }
        }
        TIMER => Frame::TimerElement {
            bundle_id: id,
            timestamp_ms: i64::from_be_bytes(input.read()?),
            key: input.0.to_vec(),
        },
        _ => return Err(invalid("unknown frame kind")),
    })
}

/// Incremental, bounded decoder. Only an incomplete frame is retained between
/// calls. A protocol error is terminal for the stream.
#[derive(Debug)]
pub struct FrameDecoder {
    max_frame_bytes: usize,
    pending: Vec<u8>,
}

impl FrameDecoder {
    pub fn new(max_frame_bytes: usize) -> Self {
        Self {
            max_frame_bytes,
            pending: Vec::new(),
        }
    }

    pub fn push(&mut self, mut bytes: &[u8]) -> Result<Vec<Frame>> {
        let mut frames = Vec::new();
        while !bytes.is_empty() {
            if self.pending.len() < FRAME_HEADER_LEN {
                let n = (FRAME_HEADER_LEN - self.pending.len()).min(bytes.len());
                self.pending.extend_from_slice(&bytes[..n]);
                bytes = &bytes[n..];
                if self.pending.len() < 4 {
                    break;
                }
            }
            let size = frame_size(&self.pending, self.max_frame_bytes)?;
            let n = (size - self.pending.len()).min(bytes.len());
            self.pending.extend_from_slice(&bytes[..n]);
            bytes = &bytes[n..];
            if self.pending.len() == size {
                frames.push(decode_frame(&self.pending, self.max_frame_bytes)?);
                self.pending.clear();
            }
        }
        Ok(frames)
    }

    /// Report a truncated header or payload when the peer reaches EOF.
    pub fn finish(&self) -> Result<()> {
        if self.pending.is_empty() {
            Ok(())
        } else {
            Err(invalid("truncated frame at EOF"))
        }
    }
}

struct Input<'a>(&'a [u8]);

impl<'a> Input<'a> {
    fn read<const N: usize>(&mut self) -> Result<[u8; N]> {
        let (head, rest) = self
            .0
            .split_first_chunk()
            .ok_or_else(|| invalid("truncated wire value"))?;
        self.0 = rest;
        Ok(*head)
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.read::<1>()?[0])
    }

    fn boolean(&mut self) -> Result<bool> {
        match self.byte()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(invalid("invalid boolean byte")),
        }
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.read()?))
    }

    fn blob(&mut self) -> Result<&'a [u8]> {
        let n = self.u32()? as usize;
        let (bytes, rest) = self
            .0
            .split_at_checked(n)
            .ok_or_else(|| invalid("truncated byte string"))?;
        self.0 = rest;
        Ok(bytes)
    }

    fn complete<T>(self, value: T) -> Result<T> {
        if self.0.is_empty() {
            Ok(value)
        } else {
            Err(invalid("trailing wire bytes"))
        }
    }
}

fn utf8(bytes: &[u8]) -> Result<String> {
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|_| invalid("invalid UTF-8"))
}

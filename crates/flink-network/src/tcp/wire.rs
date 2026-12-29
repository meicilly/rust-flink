//! A big-endian u32 counts the bytes after the prefix. The body starts
//! with a one-byte tag. Payloads and UTF-8 errors occupy the rest of it.
//! A compressed response sets the high bit of both the response and data
//! type tags. Its payload is codec, LE compressed and original lengths,
//! compressed block, then a BE CRC32 over the entire preceding body.
use crate::buffer::is_data;
use crate::codec::invalid;
use crate::pipeline::network_error;
use crate::{BufferCompressor, BufferDecompressor, InputChannelInfo};
use bytes::{Buf, BufMut, Bytes};
pub use flink_core::DataType as BufferDataType;
use flink_core::{
    AttemptNumber, ExecutionAttemptID, ExecutionGraphID, ExecutionVertexID, IntermediateDataSetID,
    IntermediateResultPartitionID, JobVertexID, ResultPartitionID, SubtaskIndex,
};
use rh_common_error::Result;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Maximum frame body size, including the tag and metadata.
pub const MAX_FRAME_SIZE: usize = 8 * 1024 * 1024;

const PARTITION_REQUEST: u8 = 1;
const BUFFER_RESPONSE: u8 = 2;
const COMPRESSED: u8 = 0x80;
const COMPRESSED_RESPONSE: u8 = BUFFER_RESPONSE | COMPRESSED;
const ADD_CREDIT: u8 = 3;
const ERROR_RESPONSE: u8 = 4;
const RESUME_CONSUMPTION: u8 = 5;
const PROMOTE_EVENT: u8 = 6;

// Stable wire tags, independent of the Rust enum's discriminants.
const DATA_TYPES: &[BufferDataType] = &[
    BufferDataType::DataBuffer,
    BufferDataType::EventBuffer,
    BufferDataType::PrioritizedEventBuffer,
    BufferDataType::AlignedCheckpointBarrier,
    BufferDataType::TimeoutableAlignedCheckpointBarrier,
    BufferDataType::RecoveryCompletion,
    BufferDataType::EndOfSegment,
    BufferDataType::DataBufferWithClearEnd,
    BufferDataType::EndOfData,
    BufferDataType::EndOfPartition,
    BufferDataType::RecoveryMetadata,
    BufferDataType::AlignedWatermarkEvent,
    BufferDataType::UnalignedWatermarkEvent,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionRequest {
    pub partition_id: ResultPartitionID,
    pub subpartition_index: u32,
    pub receiver_id: InputChannelInfo,
    pub credit: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BufferResponse {
    pub receiver_id: InputChannelInfo,
    pub sequence_number: i32,
    pub backlog: i32,
    pub data_type: BufferDataType,
    pub payload: Bytes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AddCredit {
    pub receiver_id: InputChannelInfo,
    pub credit: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TcpFrame {
    PartitionRequest(PartitionRequest),
    BufferResponse(BufferResponse),
    AddCredit(AddCredit),
    ErrorResponse {
        message: String,
    },
    ResumeConsumption {
        receiver_id: InputChannelInfo,
    },
    PromoteEvent {
        receiver_id: InputChannelInfo,
        sequence_number: i32,
    },
}

pub(crate) fn data_type_tag(data_type: BufferDataType) -> Result<u8> {
    DATA_TYPES
        .iter()
        .position(|&kind| kind == data_type)
        .map(|tag| tag as u8)
        .ok_or_else(|| invalid("unknown buffer data type"))
}

pub(crate) fn buffer_data_type(tag: u8) -> Result<BufferDataType> {
    DATA_TYPES
        .get(tag as usize)
        .copied()
        .ok_or_else(|| invalid("unknown buffer data type"))
}

fn check_size(size: usize) -> Result<()> {
    if !(1..=MAX_FRAME_SIZE).contains(&size) {
        return Err(invalid("invalid TCP frame length"));
    }
    Ok(())
}

fn put_receiver(out: &mut Vec<u8>, id: InputChannelInfo) {
    out.put_u32(id.gate_index);
    out.put_u32(id.channel_index);
}

fn receiver(input: &mut &[u8]) -> InputChannelInfo {
    InputChannelInfo {
        gate_index: input.get_u32(),
        channel_index: input.get_u32(),
    }
}

// Field sizes following the tag. A partition ID includes three 16-byte
// IDs and three u32s (partition, subtask, and execution attempt numbers).
const REQUEST_SIZE: usize = 3 * 16 + 3 * 4 + 4 + 8 + 4;
const RESPONSE_HEADER: usize = 8 + 4 + 4 + 1;
pub(super) const RESPONSE_OVERHEAD: usize = 4 + 1 + RESPONSE_HEADER;
pub(super) const MAX_BUFFER_SIZE: usize = MAX_FRAME_SIZE - 1 - RESPONSE_HEADER;

impl TcpFrame {
    fn validate(&self) -> Result<()> {
        match self {
            Self::PartitionRequest(request) if request.credit < 0 => {
                Err(invalid("negative initial credit"))
            }
            Self::AddCredit(add) if add.credit <= 0 => {
                Err(invalid("credit increment must be positive"))
            }
            Self::BufferResponse(response) if response.backlog < 0 => {
                Err(invalid("negative backlog"))
            }
            _ => Ok(()),
        }
    }

    pub fn encode(&self) -> Result<Bytes> {
        self.encode_with(None)
    }

    pub(crate) fn encode_with(&self, compressor: Option<&BufferCompressor>) -> Result<Bytes> {
        self.validate()?;
        let mut compressed = None;
        let size = 1 + match self {
            Self::PartitionRequest(_) => REQUEST_SIZE,
            Self::BufferResponse(response) => {
                // A compressed buffer must also fit a normal receive segment.
                check_size(1 + RESPONSE_HEADER + response.payload.len())?;
                if let Some(compressor) = compressor.filter(|_| is_data(response.data_type)) {
                    compressed = compressor.try_compress(&response.payload)?;
                }
                RESPONSE_HEADER
                    + compressed
                        .as_ref()
                        .map_or(response.payload.len(), |block| block.encoded_len())
            }
            Self::AddCredit(_) | Self::PromoteEvent { .. } => 8 + 4,
            Self::ErrorResponse { message } => message.len(),
            Self::ResumeConsumption { .. } => 8,
        };
        check_size(size)?;
        let mut out = Vec::with_capacity(4 + size);
        out.put_u32(size as u32);
        match self {
            Self::PartitionRequest(request) => {
                let partition = request.partition_id.partition_id;
                let producer = request.partition_id.producer_id;
                let vertex = producer.execution_vertex_id;
                out.push(PARTITION_REQUEST);
                out.extend_from_slice(partition.intermediate_data_set_id.as_bytes());
                out.put_u32(partition.partition_number);
                out.extend_from_slice(producer.execution_graph_id.as_bytes());
                out.extend_from_slice(vertex.job_vertex_id.as_bytes());
                out.put_u32(vertex.subtask_index.0);
                out.put_u32(producer.attempt_number.0);
                out.put_u32(request.subpartition_index);
                put_receiver(&mut out, request.receiver_id);
                out.put_i32(request.credit);
            }
            Self::BufferResponse(response) => {
                let flag = if compressed.is_some() { COMPRESSED } else { 0 };
                out.push(BUFFER_RESPONSE | flag);
                put_receiver(&mut out, response.receiver_id);
                out.put_i32(response.sequence_number);
                out.put_i32(response.backlog);
                out.push(data_type_tag(response.data_type)? | flag);
                if let Some(block) = compressed {
                    block.append_to(&mut out, 4);
                } else {
                    out.extend_from_slice(&response.payload);
                }
            }
            Self::AddCredit(add) => {
                out.push(ADD_CREDIT);
                put_receiver(&mut out, add.receiver_id);
                out.put_i32(add.credit);
            }
            Self::ErrorResponse { message } => {
                out.push(ERROR_RESPONSE);
                out.extend_from_slice(message.as_bytes());
            }
            Self::ResumeConsumption { receiver_id } => {
                out.push(RESUME_CONSUMPTION);
                put_receiver(&mut out, *receiver_id);
            }
            Self::PromoteEvent {
                receiver_id,
                sequence_number,
            } => {
                out.push(PROMOTE_EVENT);
                put_receiver(&mut out, *receiver_id);
                out.put_i32(*sequence_number);
            }
        }
        Ok(out.into())
    }

    /// Decode exactly one frame, including its length prefix.
    pub fn decode(input: &[u8]) -> Result<Self> {
        let (prefix, body) = input
            .split_first_chunk()
            .ok_or_else(|| invalid("missing TCP frame length"))?;
        let size = u32::from_be_bytes(*prefix) as usize;
        if body.first() == Some(&COMPRESSED_RESPONSE)
            && (size != body.len() || size > MAX_FRAME_SIZE)
        {
            return Err(network_error("invalid compressed TCP frame length"));
        }
        check_size(size)?;
        if size != body.len() {
            return Err(invalid("TCP frame length mismatch"));
        }
        Self::decode_body(Bytes::copy_from_slice(body), MAX_BUFFER_SIZE)
    }

    // Callers check the size before allocating. Check each header
    // before using Buf's fixed-width, big-endian getters.
    pub(super) fn decode_body(bytes: Bytes, limit: usize) -> Result<Self> {
        let (&tag, mut body) = bytes
            .split_first()
            .ok_or_else(|| invalid("empty TCP frame"))?;
        let frame = match tag {
            PARTITION_REQUEST if body.len() == REQUEST_SIZE => {
                let partition_id = IntermediateResultPartitionID {
                    intermediate_data_set_id: IntermediateDataSetID::from_bytes(
                        body.get_u128().to_be_bytes(),
                    ),
                    partition_number: body.get_u32(),
                };
                let producer_id = ExecutionAttemptID {
                    execution_graph_id: ExecutionGraphID::from_bytes(body.get_u128().to_be_bytes()),
                    execution_vertex_id: ExecutionVertexID {
                        job_vertex_id: JobVertexID::from_bytes(body.get_u128().to_be_bytes()),
                        subtask_index: SubtaskIndex(body.get_u32()),
                    },
                    attempt_number: AttemptNumber(body.get_u32()),
                };
                Self::PartitionRequest(PartitionRequest {
                    partition_id: ResultPartitionID {
                        partition_id,
                        producer_id,
                    },
                    subpartition_index: body.get_u32(),
                    receiver_id: receiver(&mut body),
                    credit: body.get_i32(),
                })
            }
            BUFFER_RESPONSE | COMPRESSED_RESPONSE if body.len() >= RESPONSE_HEADER => {
                let receiver_id = receiver(&mut body);
                let sequence_number = body.get_i32();
                let backlog = body.get_i32();
                let kind = body.get_u8();
                // A damaged response tag must never turn compressed bytes
                // into ordinary record data.
                if kind & COMPRESSED != tag & COMPRESSED {
                    return Err(network_error("inconsistent TCP compression flags"));
                }
                let (data_type, payload) = if tag == COMPRESSED_RESPONSE {
                    let data_type = buffer_data_type(kind & !COMPRESSED)
                        .map_err(|_| network_error("invalid compressed buffer type"))?;
                    if !is_data(data_type) || backlog < 0 || limit == 0 {
                        return Err(network_error("invalid compressed response header"));
                    }
                    let data = BufferDecompressor::decode_payload(
                        &bytes,
                        1 + RESPONSE_HEADER,
                        limit.min(MAX_BUFFER_SIZE),
                    )?;
                    (data_type, Bytes::from(data))
                } else {
                    (buffer_data_type(kind)?, bytes.slice(1 + RESPONSE_HEADER..))
                };
                Self::BufferResponse(BufferResponse {
                    receiver_id,
                    sequence_number,
                    backlog,
                    data_type,
                    payload,
                })
            }
            COMPRESSED_RESPONSE => return Err(network_error("truncated compressed response")),
            _ if tag & COMPRESSED != 0
                && body
                    .get(RESPONSE_HEADER - 1)
                    .is_some_and(|kind| kind & COMPRESSED != 0) =>
            {
                return Err(network_error("invalid compressed frame tag"));
            }
            ADD_CREDIT if body.len() == 12 => Self::AddCredit(AddCredit {
                receiver_id: receiver(&mut body),
                credit: body.get_i32(),
            }),
            ERROR_RESPONSE => Self::ErrorResponse {
                message: String::from_utf8(body.into())
                    .map_err(|_| invalid("invalid UTF-8 error response"))?,
            },
            RESUME_CONSUMPTION if body.len() == 8 => Self::ResumeConsumption {
                receiver_id: receiver(&mut body),
            },
            PROMOTE_EVENT if body.len() == 12 => Self::PromoteEvent {
                receiver_id: receiver(&mut body),
                sequence_number: body.get_i32(),
            },
            _ => return Err(invalid("unknown TCP frame tag or invalid header size")),
        };
        frame.validate()?;
        Ok(frame)
    }

    pub async fn read_from(reader: &mut (impl AsyncRead + Unpin)) -> Result<Self> {
        Self::decode_body(Self::read_body(reader).await?, MAX_BUFFER_SIZE)
    }

    // A partition server only expects requests and control traffic. Never
    // allocate decompression output on that side of the connection.
    pub(super) async fn read_control(reader: &mut (impl AsyncRead + Unpin)) -> Result<Self> {
        Self::decode_body(Self::read_body(reader).await?, 0)
    }

    pub(super) async fn read_body(reader: &mut (impl AsyncRead + Unpin)) -> Result<Bytes> {
        let size = reader.read_u32().await? as usize;
        check_size(size)?;
        let mut body = vec![0; size];
        if let Err(error) = reader.read_exact(&mut body).await {
            if body.first() == Some(&COMPRESSED_RESPONSE)
                && error.kind() == std::io::ErrorKind::UnexpectedEof
            {
                return Err(network_error("truncated compressed TCP frame"));
            }
            return Err(error.into());
        }
        Ok(body.into())
    }

    pub async fn write_to(&self, writer: &mut (impl AsyncWrite + Unpin)) -> Result<()> {
        writer.write_all(&self.encode()?).await?;
        Ok(())
    }
}

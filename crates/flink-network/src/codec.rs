//! Flink 2.0 StreamElementSerializer and EventSerializer wire formats.
//! A stream element does not include RecordWriter's outer i32 frame length.
use crate::buffer::is_data;
use crate::{BarrierOptions, CheckpointBarrier, NetworkEvent};
use bytes::Bytes;
use flink_core::{
    Buffer, DataType, IntSerializer, LatencyMarker, LongSerializer, MemorySegment, OperatorID,
    StreamRecord, SubtaskIndex, TypeSerializer, Watermark, WatermarkStatus,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::sync::Arc;

pub(crate) fn invalid(message: &str) -> RhError {
    RhError::new(ErrorCode::Serialization, message)
}

pub(crate) fn read<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    let (value, rest) = input
        .split_first_chunk()
        .ok_or_else(|| invalid("truncated wire value"))?;
    *input = rest;
    Ok(*value)
}

pub(crate) fn complete<T>(value: T, remaining: &[u8]) -> Result<T> {
    if remaining.is_empty() {
        Ok(value)
    } else {
        Err(invalid("trailing bytes"))
    }
}

// IEEE CRC32 shared by in-flight snapshots and compressed network frames.
pub(crate) fn crc32(bytes: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0; 256];
        let mut i = 0;
        while i < table.len() {
            let mut crc = i as u32;
            let mut bit = 0;
            while bit < 8 {
                crc = (crc >> 1) ^ if crc & 1 == 1 { 0xEDB8_8320 } else { 0 };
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

pub(crate) fn owned_buffer(bytes: Vec<u8>, data_type: DataType) -> Buffer {
    let mut buffer = Buffer::new(MemorySegment::from_vec(bytes), Arc::new(drop));
    buffer.data_type = data_type;
    buffer
}

/// Keep the original lease, including the recycler for the entire segment.
pub(crate) fn write_buffer(buffer: &mut Buffer, bytes: &[u8], data_type: DataType) -> Result<()> {
    let target = buffer
        .try_as_mut_slice()
        .ok_or_else(|| invalid("shared buffer"))?;
    target
        .get_mut(..bytes.len())
        .ok_or_else(|| invalid("buffer too small"))?
        .copy_from_slice(bytes);
    *buffer = buffer.slice(0..bytes.len())?;
    buffer.data_type = data_type;
    buffer.compressed = false;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamElement<T> {
    Record(StreamRecord<T>),
    Watermark(Watermark),
    WatermarkStatus(WatermarkStatus),
    LatencyMarker(LatencyMarker),
}

#[derive(Debug, Clone, Copy)]
pub struct StreamElementSerializer<S> {
    pub value_serializer: S,
}

pub use StreamElementSerializer as StreamElementCodec;

impl<S> StreamElementSerializer<S> {
    pub fn new(value_serializer: S) -> Self {
        Self { value_serializer }
    }

    pub fn encode<T>(&self, element: &StreamElement<T>) -> Result<Vec<u8>>
    where
        S: TypeSerializer<T>,
    {
        let mut out = Vec::new();
        self.serialize(element, &mut out)?;
        Ok(out)
    }

    pub fn decode<T>(&self, mut input: &[u8]) -> Result<StreamElement<T>>
    where
        S: TypeSerializer<T>,
    {
        complete(self.deserialize(&mut input)?, input)
    }

    pub fn to_buffer<T>(&self, element: &StreamElement<T>) -> Result<Buffer>
    where
        S: TypeSerializer<T>,
    {
        Ok(owned_buffer(self.encode(element)?, DataType::DataBuffer))
    }

    pub fn write_to_buffer<T>(&self, element: &StreamElement<T>, buffer: &mut Buffer) -> Result<()>
    where
        S: TypeSerializer<T>,
    {
        write_buffer(buffer, &self.encode(element)?, DataType::DataBuffer)
    }

    pub fn from_buffer<T>(&self, buffer: &Buffer) -> Result<StreamElement<T>>
    where
        S: TypeSerializer<T>,
    {
        if buffer.compressed || !is_data(buffer.data_type) {
            return Err(invalid("expected uncompressed data buffer"));
        }
        self.decode(buffer.as_slice())
    }
}

impl<T, S: TypeSerializer<T>> TypeSerializer<StreamElement<T>> for StreamElementSerializer<S> {
    fn serialize(&self, value: &StreamElement<T>, out: &mut Vec<u8>) -> Result<()> {
        match value {
            StreamElement::Record(record) => {
                if let Some(timestamp) = record.timestamp {
                    out.push(0);
                    out.extend_from_slice(&timestamp.to_be_bytes());
                } else {
                    out.push(1);
                }
                self.value_serializer.serialize(&record.value, out)?;
            }
            StreamElement::Watermark(Watermark(time)) => {
                out.push(2);
                out.extend_from_slice(&time.to_be_bytes());
            }
            StreamElement::LatencyMarker(marker) => {
                out.push(3);
                out.extend_from_slice(&marker.marked_time.to_be_bytes());
                out.extend_from_slice(marker.operator_id.as_bytes());
                out.extend_from_slice(&marker.subtask_index.0.to_be_bytes());
            }
            StreamElement::WatermarkStatus(status) => {
                out.push(4);
                out.extend_from_slice(&(*status as i32).to_be_bytes());
            }
        }
        Ok(())
    }

    fn deserialize(&self, input: &mut &[u8]) -> Result<StreamElement<T>> {
        Ok(match read::<1>(input)?[0] {
            tag @ (0 | 1) => {
                let timestamp = if tag == 0 {
                    Some(LongSerializer.deserialize(input)?)
                } else {
                    None
                };
                StreamElement::Record(StreamRecord {
                    timestamp,
                    value: self.value_serializer.deserialize(input)?,
                })
            }
            2 => StreamElement::Watermark(Watermark(LongSerializer.deserialize(input)?)),
            3 => StreamElement::LatencyMarker(LatencyMarker {
                marked_time: LongSerializer.deserialize(input)?,
                operator_id: OperatorID::from_bytes(read(input)?),
                subtask_index: SubtaskIndex(u32::from_be_bytes(read(input)?)),
            }),
            4 => StreamElement::WatermarkStatus(match IntSerializer.deserialize(input)? {
                -1 => WatermarkStatus::Idle,
                0 => WatermarkStatus::Active,
                _ => return Err(invalid("invalid watermark status")),
            }),
            _ => return Err(invalid("unknown stream element tag")),
        })
    }
}

const END_OF_PARTITION: i32 = 0;
const BARRIER: i32 = 1;
const OTHER: i32 = 3;
const CANCEL: i32 = 4;
const ANNOUNCEMENT: i32 = 6;
const END_OF_DATA: i32 = 8;

fn encode_barrier(barrier: &CheckpointBarrier, out: &mut Vec<u8>) {
    out.extend_from_slice(&BARRIER.to_be_bytes());
    out.extend_from_slice(&barrier.id.to_be_bytes());
    out.extend_from_slice(&barrier.timestamp.to_be_bytes());
    out.push(0); // CheckpointType.CHECKPOINT
    out.extend_from_slice(&(-1_i32).to_be_bytes()); // default storage location
    out.push(match barrier.options {
        BarrierOptions::Aligned => 1,
        BarrierOptions::Unaligned => 2,
    });
    out.extend_from_slice(&i64::MAX.to_be_bytes()); // NO_ALIGNED_CHECKPOINT_TIME_OUT
}

fn decode_barrier(input: &mut &[u8]) -> Result<CheckpointBarrier> {
    let id = u64::from_be_bytes(read(input)?);
    let timestamp = LongSerializer.deserialize(input)?;
    if read::<1>(input)? != [0] || IntSerializer.deserialize(input)? != -1 {
        return Err(invalid("expected regular checkpoint at default location"));
    }
    let options = match read::<1>(input)?[0] {
        1 => BarrierOptions::Aligned,
        2 => BarrierOptions::Unaligned,
        _ => return Err(invalid("unsupported checkpoint alignment")),
    };
    if LongSerializer.deserialize(input)? != i64::MAX {
        return Err(invalid("checkpoint timeout cannot be represented"));
    }
    // Java toBufferConsumer can expose the unused tail of the 38-byte
    // allocation. toSerializedEvent and toBuffer expose only 34 bytes.
    if *input == [0; 4] {
        *input = &[];
    }
    Ok(CheckpointBarrier {
        id,
        timestamp,
        options,
    })
}

pub struct EventSerializer;

impl EventSerializer {
    // Priority is a scheduling decision. Keep the explicit serializer flag
    // and wire format intact, including for peers sending ordinary events.
    pub(crate) fn prioritize_unaligned(buffer: &mut Buffer) {
        if buffer.data_type == DataType::EventBuffer
            && buffer.as_slice().starts_with(&BARRIER.to_be_bytes())
            && matches!(Self::from_buffer(buffer), Ok(NetworkEvent::Barrier(b)) if b.options == BarrierOptions::Unaligned)
        {
            buffer.data_type = DataType::PrioritizedEventBuffer;
        }
    }

    pub fn data_type(event: &NetworkEvent, priority: bool) -> DataType {
        if priority {
            return DataType::PrioritizedEventBuffer;
        }
        match event {
            NetworkEvent::Barrier(b) if b.options == BarrierOptions::Aligned => {
                DataType::AlignedCheckpointBarrier
            }
            NetworkEvent::EndOfData => DataType::EndOfData,
            NetworkEvent::EndOfPartition => DataType::EndOfPartition,
            _ => DataType::EventBuffer,
        }
    }

    /// A Task holds the opaque OTHER_EVENT body (writeUTF class name followed
    /// by event.write). This also allows forwarding classes unknown to Rust.
    /// Construct Java-compatible task bytes with this helper.
    pub fn java_task(class_name: &str, payload: &[u8]) -> Result<NetworkEvent> {
        if class_name.is_empty() {
            return Err(invalid("missing task class"));
        }
        let mut body = vec![0, 0];
        // DataOutput.writeUTF encodes UTF-16 code units in modified UTF-8.
        for c in class_name.encode_utf16() {
            if (1..=127).contains(&c) {
                body.push(c as u8);
            } else if c <= 0x7ff {
                body.extend([0xc0 | (c >> 6) as u8, 0x80 | (c & 63) as u8]);
            } else {
                body.extend([
                    0xe0 | (c >> 12) as u8,
                    0x80 | ((c >> 6) & 63) as u8,
                    0x80 | (c & 63) as u8,
                ]);
            }
        }
        let len = u16::try_from(body.len() - 2).map_err(|_| invalid("task class too long"))?;
        body[..2].copy_from_slice(&len.to_be_bytes());
        body.extend_from_slice(payload);
        Ok(NetworkEvent::Task(body.into()))
    }

    pub fn encode(event: &NetworkEvent) -> Vec<u8> {
        let mut out = Vec::new();
        match event {
            NetworkEvent::EndOfPartition => out.extend_from_slice(&END_OF_PARTITION.to_be_bytes()),
            NetworkEvent::EndOfData => {
                out.extend_from_slice(&END_OF_DATA.to_be_bytes());
                out.push(0); // StopMode.DRAIN
            }
            NetworkEvent::Barrier(barrier) => encode_barrier(barrier, &mut out),
            NetworkEvent::BarrierAnnouncement {
                barrier,
                sequence_number,
            } => {
                out.extend_from_slice(&ANNOUNCEMENT.to_be_bytes());
                out.extend_from_slice(&sequence_number.to_be_bytes());
                encode_barrier(barrier, &mut out);
            }
            NetworkEvent::CancelCheckpoint(id) => {
                out.extend_from_slice(&CANCEL.to_be_bytes());
                out.extend_from_slice(&id.to_be_bytes());
            }
            NetworkEvent::Task(bytes) => {
                out.extend_from_slice(&OTHER.to_be_bytes());
                out.extend_from_slice(bytes);
            }
        }
        out
    }

    pub fn decode(mut input: &[u8]) -> Result<NetworkEvent> {
        let event = match IntSerializer.deserialize(&mut input)? {
            END_OF_PARTITION => NetworkEvent::EndOfPartition,
            BARRIER => NetworkEvent::Barrier(decode_barrier(&mut input)?),
            OTHER => return Ok(NetworkEvent::Task(Bytes::copy_from_slice(input))),
            CANCEL => NetworkEvent::CancelCheckpoint(u64::from_be_bytes(read(&mut input)?)),
            ANNOUNCEMENT => {
                let sequence_number = IntSerializer.deserialize(&mut input)?;
                if IntSerializer.deserialize(&mut input)? != BARRIER {
                    return Err(invalid("announcement must contain a barrier"));
                }
                NetworkEvent::BarrierAnnouncement {
                    barrier: decode_barrier(&mut input)?,
                    sequence_number,
                }
            }
            END_OF_DATA => {
                if read::<1>(&mut input)?[0] > 1 {
                    return Err(invalid("invalid stop mode"));
                }
                NetworkEvent::EndOfData
            }
            _ => return Err(invalid("unknown network event tag")),
        };
        complete(event, input)
    }

    pub fn to_buffer(event: &NetworkEvent, priority: bool) -> Buffer {
        owned_buffer(Self::encode(event), Self::data_type(event, priority))
    }

    pub fn write_to_buffer(
        event: &NetworkEvent,
        priority: bool,
        buffer: &mut Buffer,
    ) -> Result<()> {
        write_buffer(
            buffer,
            &Self::encode(event),
            Self::data_type(event, priority),
        )
    }

    pub fn from_buffer(buffer: &Buffer) -> Result<NetworkEvent> {
        if buffer.compressed || is_data(buffer.data_type) {
            return Err(invalid("expected uncompressed event buffer"));
        }
        Self::decode(buffer.as_slice())
    }
}

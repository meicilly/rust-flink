//! Version 1 uses big-endian integers and u32 counts for every collection.
//! Outputs are grouped by result partition, with explicit subpartition
//! indices for sparse snapshots. Inputs carry a full logical channel ID.
//! A FIFO entry is a TCP data tag, a compression byte, a u32 size and bytes.
use super::wire::{buffer_data_type, data_type_tag, MAX_BUFFER_SIZE};
use super::{TcpChannelId, TcpInflightBuffers};
use crate::buffer::is_data;
use crate::codec::{complete, crc32, invalid, owned_buffer, read};
use bytes::BufMut;
use flink_core::{Buffer, IntermediateDataSetID, IntermediateResultPartitionID};
use rh_common_error::Result;
use std::collections::HashMap;

const MAGIC: [u8; 4] = *b"FLIB";
const VERSION: u16 = 1;
// TcpChannelId retains only ResultPartitionID.partition_id across retries.
// In the TCP ResultPartitionID layout, canonicalize the producer's graph,
// vertex, subtask and attempt fields to zero.
const NO_PRODUCER: [u8; 40] = [0; 40];
// Bound metadata even for many tiny or empty buffers. Payloads are also
// limited individually to the largest buffer the TCP transport can send.
const MAX_ENTRIES: usize = 1 << 20;

fn count(remaining: &mut usize, n: usize) -> Result<u32> {
    *remaining = remaining
        .checked_sub(n)
        .ok_or_else(|| invalid("too many in-flight snapshot entries"))?;
    Ok(n as u32)
}

fn read_count(input: &mut &[u8], remaining: &mut usize) -> Result<u32> {
    count(remaining, u32::from_be_bytes(read(input)?) as usize)
}

fn check_size(len: usize) -> Result<()> {
    if len > MAX_BUFFER_SIZE {
        return Err(invalid("oversized in-flight buffer"));
    }
    Ok(())
}

fn write_fifo(out: &mut Vec<u8>, buffers: &[Buffer], remaining: &mut usize) -> Result<()> {
    out.put_u32(count(remaining, buffers.len())?);
    for buffer in buffers {
        if !is_data(buffer.data_type) {
            return Err(invalid("expected in-flight data buffer"));
        }
        let payload = buffer.as_slice();
        check_size(payload.len())?;
        out.push(data_type_tag(buffer.data_type)?);
        out.push(u8::from(buffer.compressed));
        out.put_u32(payload.len() as u32);
        out.extend_from_slice(payload);
    }
    Ok(())
}

fn read_fifo(input: &mut &[u8], remaining: &mut usize) -> Result<Vec<Buffer>> {
    // Grow only as entries are validated, never allocate from a wire count.
    let mut buffers = Vec::new();
    for _ in 0..read_count(input, remaining)? {
        let [tag, compressed] = read(input)?;
        let kind = buffer_data_type(tag)?;
        if !is_data(kind) {
            return Err(invalid("expected in-flight data buffer"));
        }
        if compressed > 1 {
            return Err(invalid("invalid in-flight compression flag"));
        }
        let len = u32::from_be_bytes(read(input)?) as usize;
        check_size(len)?;
        let (payload, rest) = input
            .split_at_checked(len)
            .ok_or_else(|| invalid("truncated in-flight buffer"))?;
        *input = rest;
        let mut buffer = owned_buffer(payload.to_vec(), kind);
        buffer.compressed = compressed == 1;
        buffers.push(buffer);
    }
    Ok(buffers)
}

fn partition_key(id: IntermediateResultPartitionID) -> (IntermediateDataSetID, u32) {
    (id.intermediate_data_set_id, id.partition_number)
}

fn sorted(channels: &HashMap<TcpChannelId, Vec<Buffer>>) -> Vec<(TcpChannelId, &[Buffer])> {
    let mut entries: Vec<_> = channels
        .iter()
        .map(|(&id, fifo)| (id, fifo.as_slice()))
        .collect();
    entries.sort_unstable_by_key(|(id, _)| (partition_key(id.partition_id), id.subpartition_index));
    entries
}

fn write_partition(out: &mut Vec<u8>, id: IntermediateResultPartitionID) {
    out.extend_from_slice(id.intermediate_data_set_id.as_bytes());
    out.put_u32(id.partition_number);
}

fn read_partition(input: &mut &[u8]) -> Result<IntermediateResultPartitionID> {
    Ok(IntermediateResultPartitionID {
        intermediate_data_set_id: IntermediateDataSetID::from_bytes(read(input)?),
        partition_number: u32::from_be_bytes(read(input)?),
    })
}

fn ascending<T: Ord>(previous: &mut Option<T>, key: T) -> Result<()> {
    if previous.as_ref().is_some_and(|last| *last >= key) {
        return Err(invalid("duplicate or unordered in-flight snapshot key"));
    }
    *previous = Some(key);
    Ok(())
}

impl TcpInflightBuffers {
    /// Encode both sides in logical channel order, preserving FIFO order,
    /// buffer types, compression flags and the readable bytes of each view.
    ///
    /// Version 1 starts with `FLIB` and a big-endian u16 version. Outputs
    /// group subpartition FIFOs by result partition. The producer attempt
    /// in each partition ID is zero because [TcpChannelId] is stable across
    /// retries. Inputs use [TcpChannelId] directly. The final big-endian
    /// IEEE CRC32 covers all preceding bytes.
    ///
    /// The format allows up to 1,048,576 entries in total across output
    /// partitions, subpartitions, input channels and buffers. Each data
    /// buffer must fit in one TCP buffer response.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        out.extend_from_slice(&MAGIC);
        out.put_u16(VERSION);
        let mut remaining = MAX_ENTRIES;
        count(&mut remaining, self.outputs.len())?;
        let inputs = count(&mut remaining, self.inputs.len())?;
        let outputs = sorted(&self.outputs);
        let groups = || outputs.chunk_by(|a, b| a.0.partition_id == b.0.partition_id);
        out.put_u32(count(&mut remaining, groups().count())?);
        for group in groups() {
            write_partition(&mut out, group[0].0.partition_id);
            out.extend_from_slice(&NO_PRODUCER);
            out.put_u32(group.len() as u32);
            for (id, fifo) in group {
                out.put_u32(id.subpartition_index);
                write_fifo(&mut out, fifo, &mut remaining)?;
            }
        }
        out.put_u32(inputs);
        for (id, fifo) in sorted(&self.inputs) {
            write_partition(&mut out, id.partition_id);
            out.put_u32(id.subpartition_index);
            write_fifo(&mut out, fifo, &mut remaining)?;
        }
        out.put_u32(crc32(&out));
        Ok(out)
    }

    /// Verify and decode exactly one snapshot into detached buffers.
    /// Malformed, noncanonical or oversized snapshots return
    /// [`rh_common_error::ErrorCode::Serialization`].
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (body, checksum) = bytes
            .split_last_chunk()
            .ok_or_else(|| invalid("truncated in-flight snapshot"))?;
        let mut input = body;
        if read::<4>(&mut input)? != MAGIC {
            return Err(invalid("invalid in-flight snapshot magic"));
        }
        if u16::from_be_bytes(read(&mut input)?) != VERSION {
            return Err(invalid("unsupported in-flight snapshot version"));
        }
        if crc32(body) != u32::from_be_bytes(*checksum) {
            return Err(invalid("in-flight snapshot CRC32 mismatch"));
        }

        let mut snapshot = Self::default();
        let mut remaining = MAX_ENTRIES;
        let mut previous_partition = None;
        for _ in 0..read_count(&mut input, &mut remaining)? {
            let partition_id = read_partition(&mut input)?;
            ascending(&mut previous_partition, partition_key(partition_id))?;
            if read::<40>(&mut input)? != NO_PRODUCER {
                return Err(invalid("noncanonical snapshot producer attempt"));
            }
            let subpartitions = read_count(&mut input, &mut remaining)?;
            if subpartitions == 0 {
                return Err(invalid("empty snapshot output partition"));
            }
            let mut previous_index = None;
            for _ in 0..subpartitions {
                let subpartition_index = u32::from_be_bytes(read(&mut input)?);
                ascending(&mut previous_index, subpartition_index)?;
                let id = TcpChannelId {
                    partition_id,
                    subpartition_index,
                };
                snapshot
                    .outputs
                    .insert(id, read_fifo(&mut input, &mut remaining)?);
            }
        }
        let mut previous_input = None;
        for _ in 0..read_count(&mut input, &mut remaining)? {
            let partition_id = read_partition(&mut input)?;
            let subpartition_index = u32::from_be_bytes(read(&mut input)?);
            ascending(
                &mut previous_input,
                (partition_key(partition_id), subpartition_index),
            )?;
            let id = TcpChannelId {
                partition_id,
                subpartition_index,
            };
            snapshot
                .inputs
                .insert(id, read_fifo(&mut input, &mut remaining)?);
        }
        complete(snapshot, input)
    }
}

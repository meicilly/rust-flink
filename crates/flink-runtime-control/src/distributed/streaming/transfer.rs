//! Keep the keyed image binary. Each bounded RPC contains a JSON header line
//! and raw bytes. The sink result travels only with the final cut and is
//! removed before the coordinator publishes the operator state.
use super::{
    bounded, decode, encode, keyed::KeyedOutput, state_error, Source, StreamingSubtaskReport,
};
use flink_core::{ExecutionAttemptID, JobID};
use flink_rpc::TcpRpcGateway;
use rh_common_error::Result;
use serde::{Deserialize, Serialize};

const CHUNK_SIZE: usize = 1024 * 1024;

#[derive(Serialize, Deserialize)]
pub(super) struct Chunk {
    pub job: JobID,
    pub attempt: ExecutionAttemptID,
    pub checkpoint_id: u64,
    pub output_len: usize,
    pub offset: usize,
    pub last: bool,
}

fn split(data: &[u8]) -> Result<(&[u8], &[u8])> {
    let end = data
        .iter()
        .position(|&b| b == b'\n')
        .ok_or_else(|| state_error("missing stream state header"))?;
    Ok((&data[..end], &data[end + 1..]))
}

pub(super) fn unpack(data: &[u8]) -> Result<(StreamingSubtaskReport, &[u8])> {
    let (metrics, image) = split(data)?;
    Ok((decode(metrics)?, image))
}

impl Chunk {
    pub fn parse(bytes: &[u8]) -> Result<(Self, &[u8])> {
        let (header, data) = split(bytes)?;
        Ok((decode(header)?, data))
    }

    pub fn append(&self, destination: &mut Vec<u8>, data: &[u8]) -> Result<()> {
        if self.offset != destination.len() || data.len() > CHUNK_SIZE || data.is_empty() {
            return Err(state_error("invalid stream checkpoint chunk"));
        }
        destination.extend_from_slice(data);
        Ok(())
    }

    fn frames(mut self, data: &[u8]) -> impl Iterator<Item = Result<Vec<u8>>> + '_ {
        data.chunks(CHUNK_SIZE).map(move |part| {
            self.last = self.offset + part.len() == data.len();
            let mut frame = encode(&self)?;
            frame.push(b'\n');
            frame.extend_from_slice(part);
            self.offset += part.len();
            Ok(frame)
        })
    }
}

pub(in crate::distributed) async fn restore(
    gateway: &TcpRpcGateway,
    job: JobID,
    attempt: ExecutionAttemptID,
    data: &[u8],
) -> Result<()> {
    let header = Chunk {
        job,
        attempt,
        checkpoint_id: 0,
        offset: 0,
        last: false,
        output_len: 0,
    };
    for frame in header.frames(data) {
        bounded(gateway.call("restore_stream", frame?)).await?;
    }
    Ok(())
}

pub(super) async fn acknowledge(
    source: &Source,
    checkpoint_id: u64,
    image: Vec<u8>,
    output: Option<KeyedOutput>,
) -> Result<()> {
    let mut data = encode(&source.metrics)?;
    data.push(b'\n');
    data.extend_from_slice(&image);
    drop(image);
    let size = data.len();
    if let Some(output) = output {
        serde_json::to_writer(&mut data, &output).map_err(super::super::serialization)?;
    }
    let header = Chunk {
        job: source.spec.job_id,
        attempt: source.attempt,
        checkpoint_id,
        offset: 0,
        last: false,
        output_len: data.len() - size,
    };
    for frame in header.frames(&data) {
        bounded(source.master.0.call("stream_snapshot", frame?)).await?;
    }
    Ok(())
}

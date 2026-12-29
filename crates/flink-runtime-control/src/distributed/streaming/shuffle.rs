//! One persistent TCP stream per source/consumer pair. A channel has one
//! credit: the receiver returns it only after applying the entire batch.
//! A zero batch length introduces a barrier, even on an idle channel.
use super::{keyed::KeyedState, partition, state_error, Route};
use rh_common_error::{ErrorCode, Result, RhError};
use std::sync::{Arc, Mutex};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinSet,
};

const RECORD_BYTES: usize = 4 + 3 * 8;
const MAX_BATCH_BYTES: usize = 64 * 1024;

struct Channel {
    socket: TcpStream,
    remote: bool,
    buffer: Vec<u8>,
}

pub(super) struct Outputs {
    channels: Vec<Channel>,
    limit: usize,
}

pub(super) struct Inputs {
    channels: Vec<Channel>,
    index: u32,
}

fn invalid(message: &str) -> RhError {
    RhError::new(ErrorCode::Network, message)
}

pub(super) async fn connect(
    listener: TcpListener,
    routes: Vec<Route>,
    index: u32,
    buffer_bytes: usize,
) -> Result<(Outputs, Inputs)> {
    let local = routes
        .get(index as usize)
        .ok_or_else(|| state_error("missing local shuffle route"))?;
    let limit = buffer_bytes.min(MAX_BATCH_BYTES) / RECORD_BYTES * RECORD_BYTES;
    if limit == 0 {
        return Err(state_error("shuffle buffer cannot hold one record"));
    }
    let outgoing = async {
        let mut outputs = Vec::with_capacity(routes.len());
        for target in &routes {
            let mut socket = TcpStream::connect(target.address).await?;
            socket.set_nodelay(true)?;
            let mut hello = [0; 36];
            hello[..4].copy_from_slice(&index.to_be_bytes());
            hello[4..20].copy_from_slice(local.allocation.as_bytes());
            hello[20..].copy_from_slice(target.allocation.as_bytes());
            socket.write_all(&hello).await?;
            let mut buffer = Vec::with_capacity(4 + limit);
            buffer.extend_from_slice(&[0; 4]);
            outputs.push(Channel {
                socket,
                remote: target.taskmanager_id != local.taskmanager_id,
                buffer,
            });
        }
        Ok::<_, RhError>(Outputs {
            channels: outputs,
            limit,
        })
    };
    let incoming = async {
        let mut channels = Vec::with_capacity(routes.len());
        let mut seen = vec![false; routes.len()];
        while channels.len() < routes.len() {
            let (mut socket, _) = listener.accept().await?;
            socket.set_nodelay(true)?;
            let mut hello = [0; 36];
            socket.read_exact(&mut hello).await?;
            let source = u32::from_be_bytes(hello[..4].try_into().unwrap()) as usize;
            let peer = routes
                .get(source)
                .ok_or_else(|| invalid("unknown shuffle source"))?;
            if seen[source]
                || &hello[4..20] != peer.allocation.as_bytes()
                || &hello[20..] != local.allocation.as_bytes()
            {
                return Err(invalid("duplicate or stale shuffle connection"));
            }
            seen[source] = true;
            channels.push(Channel {
                socket,
                remote: peer.taskmanager_id != local.taskmanager_id,
                buffer: vec![0; limit],
            });
        }
        Ok(Inputs { channels, index })
    };
    tokio::try_join!(outgoing, incoming)
}

impl Channel {
    async fn flush(&mut self) -> Result<()> {
        let bytes = (self.buffer.len() - 4) as u32;
        if bytes != 0 {
            self.buffer[..4].copy_from_slice(&bytes.to_be_bytes());
            self.socket.write_all(&self.buffer).await?;
            if self.socket.read_u32().await? != bytes {
                return Err(invalid("invalid shuffle batch acknowledgement"));
            }
            self.buffer.truncate(4);
        }
        Ok(())
    }

    async fn read_until_barrier(
        &mut self,
        state: &Mutex<KeyedState>,
        index: u32,
        width: u32,
    ) -> Result<(u64, u64)> {
        let mut records = 0;
        loop {
            let bytes = self.socket.read_u32().await? as usize;
            if bytes == 0 {
                return Ok((self.socket.read_u64().await?, records));
            }
            if bytes > self.buffer.len() || bytes % RECORD_BYTES != 0 {
                return Err(invalid("invalid shuffle batch size"));
            }
            let batch = &mut self.buffer[..bytes];
            self.socket.read_exact(batch).await?;
            {
                let mut state = state
                    .lock()
                    .map_err(|_| state_error("keyed state poisoned"))?;
                for frame in batch.chunks_exact(RECORD_BYTES) {
                    let key = u64::from_be_bytes(frame[4..12].try_into().unwrap());
                    let seq = u64::from_be_bytes(frame[12..20].try_into().unwrap());
                    let count = u64::from_be_bytes(frame[20..].try_into().unwrap());
                    if frame[..4] != 24_u32.to_be_bytes()
                        || count != 1
                        || partition(key, width) != index
                    {
                        return Err(invalid("invalid or misrouted shuffle record"));
                    }
                    state.apply(key, seq, count)?;
                    records += 1;
                }
            }
            self.socket.write_u32(bytes as u32).await?;
        }
    }
}

impl Outputs {
    pub(super) async fn send(&mut self, target: u32, key: u64, seq: u64) -> Result<u64> {
        let channel = self
            .channels
            .get_mut(target as usize)
            .ok_or_else(|| state_error("unknown shuffle target"))?;
        channel.buffer.extend_from_slice(&24_u32.to_be_bytes());
        channel.buffer.extend_from_slice(&key.to_be_bytes());
        channel.buffer.extend_from_slice(&seq.to_be_bytes());
        channel.buffer.extend_from_slice(&1_u64.to_be_bytes());
        if channel.buffer.len() == self.limit + 4 {
            channel.flush().await?;
        }
        Ok(if channel.remote {
            RECORD_BYTES as u64
        } else {
            0
        })
    }

    pub(super) async fn barrier(&mut self, id: u64) -> Result<()> {
        let mut marker = [0; 12];
        marker[4..].copy_from_slice(&id.to_be_bytes());
        for channel in &mut self.channels {
            channel.flush().await?;
            channel.socket.write_all(&marker).await?;
        }
        Ok(())
    }
}

impl Inputs {
    pub(super) async fn receive(
        &mut self,
        state: Arc<Mutex<KeyedState>>,
    ) -> Result<(u64, u64, u64)> {
        // Drain all inputs concurrently: any source may be waiting for credit
        // from any consumer. Stop reading each channel at its own barrier.
        let mut readers = JoinSet::new();
        let width = self.channels.len() as u32;
        let index = self.index;
        for mut channel in self.channels.drain(..) {
            let state = state.clone();
            readers.spawn(async move {
                let (id, records) = channel.read_until_barrier(&state, index, width).await?;
                Ok::<_, RhError>((channel, id, records))
            });
        }
        let mut barrier = None;
        let mut records = 0;
        let mut bytes = 0;
        while let Some(result) = readers.join_next().await {
            let (channel, id, count) = result.map_err(|e| state_error(e.to_string()))??;
            if barrier.replace(id).is_some_and(|previous| previous != id) {
                return Err(invalid("inconsistent shuffle barriers"));
            }
            records += count;
            if channel.remote {
                bytes += count * RECORD_BYTES as u64;
            }
            self.channels.push(channel);
        }
        Ok((
            barrier.ok_or_else(|| state_error("no shuffle inputs"))?,
            records,
            bytes,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::time::timeout;

    #[tokio::test]
    async fn one_record_window_waits_for_credit_and_flushes_empty_barriers() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let route = Route {
            address: listener.local_addr()?,
            allocation: Default::default(),
            taskmanager_id: "tm".into(),
        };
        let (mut outputs, mut inputs) = connect(listener, vec![route], 0, RECORD_BYTES).await?;
        let socket = &mut inputs.channels[0].socket;
        {
            let send = outputs.send(0, 12, 42);
            tokio::pin!(send);
            let mut frame = [0; RECORD_BYTES + 4];
            tokio::select! {
                result = &mut send => panic!("sent before receiving credit: {result:?}"),
                result = socket.read_exact(&mut frame) => { result?; }
            }
            assert_eq!(frame[..4], (RECORD_BYTES as u32).to_be_bytes());
            assert_eq!(frame[4..8], 24_u32.to_be_bytes());
            assert_eq!(frame[8..16], 12_u64.to_be_bytes());
            assert_eq!(frame[16..24], 42_u64.to_be_bytes());
            assert_eq!(frame[24..], 1_u64.to_be_bytes());
            assert!(timeout(Duration::from_millis(5), &mut send).await.is_err());
            socket.write_u32(RECORD_BYTES as u32).await?;
            assert_eq!(send.await?, 0);
        }
        outputs.barrier(1).await?;
        outputs.barrier(2).await?;
        for id in [1, 2] {
            assert_eq!(socket.read_u32().await?, 0);
            assert_eq!(socket.read_u64().await?, id);
        }
        Ok(())
    }
}

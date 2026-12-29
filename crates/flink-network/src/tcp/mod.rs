//! Credit-based shuffle with one TCP connection per requested subpartition.
mod environment;
mod inflight;
mod wire;
pub use environment::{TcpChannelId, TcpInflightBuffers, TcpShuffleEnvironment, TcpShuffleMaster};
pub use wire::*;

use crate::buffer::is_data;
use crate::checkpoint::{prepare_replay, snapshot_data};
use crate::pipeline::{network_error, Injector};
use crate::wait::{wake_all, Waiter, Waiters};
use crate::{
    BufferAndBacklog, BufferCompressor, BufferPool, CheckpointBarrier, CompressionConfig,
    CompressionStats, EventSerializer, InputChannel, InputChannelInfo, NetworkAction, NetworkEvent,
    PipelinedResultPartition, PipelinedSubpartition, PipelinedSubpartitionView,
    ResultPartitionWriter, ResultSubpartitionView,
};
use bytes::Bytes;
use flink_core::{Buffer, BufferRecycler, MemorySegment, ResultPartitionID};
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::{poll_fn, Future};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use tokio::io::{self, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, ToSocketAddrs};
use tokio::runtime::Handle;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{sleep_until, Instant};

type Partitions = Arc<Mutex<HashMap<ResultPartitionID, Vec<PipelinedSubpartition>>>>;

/// Serves live subpartitions. The caller retains the partition writer.
pub struct TcpPartitionServer {
    address: SocketAddr,
    partitions: Partitions,
    compressor: Arc<BufferCompressor>,
    shutdown: watch::Sender<bool>,
}

impl TcpPartitionServer {
    pub async fn bind(address: impl ToSocketAddrs) -> Result<Self> {
        Self::bind_with_compression(address, CompressionConfig::default()).await
    }

    pub async fn bind_with_compression(
        address: impl ToSocketAddrs,
        config: CompressionConfig,
    ) -> Result<Self> {
        let compressor = Arc::new(BufferCompressor::new(config)?);
        let listener = TcpListener::bind(address).await?;
        let address = listener.local_addr()?;
        let partitions = Partitions::default();
        let (shutdown, stop) = watch::channel(false);
        tokio::spawn(accept_connections(
            listener,
            partitions.clone(),
            compressor.clone(),
            stop,
        ));
        Ok(Self {
            address,
            partitions,
            compressor,
            shutdown,
        })
    }

    /// Completed buffer responses across all connections, including framing.
    pub fn compression_stats(&self) -> CompressionStats {
        self.compressor.compression_stats()
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    pub fn port(&self) -> u16 {
        self.address.port()
    }

    pub fn register_partition(&self, partition: &PipelinedResultPartition) -> Result<()> {
        self.register_partitions(HashMap::from([(
            partition.partition_id(),
            partition.outputs().to_vec(),
        )]))
    }

    // Publish a deployment in one step, after all buffers have been reserved.
    fn register_partitions(
        &self,
        staged: HashMap<ResultPartitionID, Vec<PipelinedSubpartition>>,
    ) -> Result<()> {
        let mut partitions = self.partitions.lock().unwrap();
        if *self.shutdown.borrow() {
            return Err(network_error("partition server closed"));
        }
        if staged.keys().any(|id| partitions.contains_key(id)) {
            return Err(network_error("duplicate partition"));
        }
        partitions.extend(staged);
        Ok(())
    }

    /// Wait for the listener and all active connections, including ones
    /// blocked on a partial frame, an empty subpartition or zero credit.
    pub async fn close(&self) -> Result<()> {
        self.shutdown.send_replace(true);
        self.shutdown.closed().await;
        let partitions = std::mem::take(&mut *self.partitions.lock().unwrap());
        drop(partitions);
        Ok(())
    }
}

async fn accept_connections(
    listener: TcpListener,
    partitions: Partitions,
    compressor: Arc<BufferCompressor>,
    mut stop: watch::Receiver<bool>,
) {
    loop {
        let accepted = tokio::select! {
            biased;
            _ = stop.changed() => return,
            accepted = listener.accept() => accepted,
        };
        let Ok((socket, _)) = accepted else {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            continue;
        };
        let partitions = partitions.clone();
        let compressor = compressor.clone();
        let mut stop = stop.clone();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = stop.changed() => {}
                _ = handle_connection(socket, partitions, compressor) => {}
            }
        });
    }
}

async fn handle_connection(
    mut socket: TcpStream,
    partitions: Partitions,
    compressor: Arc<BufferCompressor>,
) {
    let mut outgoing = Bytes::new();
    if let Err(error) = serve(&mut socket, &partitions, &compressor, &mut outgoing).await {
        // A bad control frame can interrupt a write. Never splice an error
        // response into the middle of a buffer already on the wire.
        if error.code == ErrorCode::Io || !outgoing.is_empty() {
            return;
        }
        let frame = TcpFrame::ErrorResponse {
            message: error.message,
        };
        if frame.write_to(&mut socket).await.is_err() {
            return;
        }
    }
    // Credits can cross the final response in flight. Half-close first,
    // then drain until the receiver closes to avoid resetting its last read.
    if socket.shutdown().await.is_ok() {
        let _ = io::copy(&mut socket, &mut io::sink()).await;
    }
}

// Release queued leases even when shutdown cancels a pending socket write.
struct ActiveView(PipelinedSubpartitionView);

impl Drop for ActiveView {
    fn drop(&mut self) {
        let _ = self.0.release_all_resources();
    }
}

impl ActiveView {
    async fn next(&mut self, has_credit: bool) -> Result<BufferAndBacklog> {
        poll_fn(
            |cx| match self.0.next_with_credit(has_credit, Some(cx.waker())) {
                Ok(None) => Poll::Pending,
                Ok(Some(item)) => Poll::Ready(Ok(item)),
                Err(error) => Poll::Ready(Err(error)),
            },
        )
        .await
    }
}

// Borrow the producer's lease until encoding, including for sliced buffers.
struct Payload(Buffer);

impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        self.0.as_slice()
    }
}

fn grant(credit: &mut i32, increment: i32) -> Result<()> {
    *credit = credit
        .checked_add(increment)
        .ok_or_else(|| network_error("credit overflow"))?;
    Ok(())
}

async fn serve(
    socket: &mut TcpStream,
    partitions: &Partitions,
    compressor: &BufferCompressor,
    outgoing: &mut Bytes,
) -> Result<()> {
    socket.set_nodelay(true)?;
    let TcpFrame::PartitionRequest(request) = TcpFrame::read_control(socket).await? else {
        return Err(network_error("expected partition request"));
    };
    let output = partitions
        .lock()
        .unwrap()
        .get(&request.partition_id)
        .and_then(|outputs| outputs.get(request.subpartition_index as usize))
        .cloned()
        .ok_or_else(|| network_error("unknown partition or subpartition"))?;
    let mut view = ActiveView(output.create_view()?);
    let mut credit = request.credit;
    let receiver = request.receiver_id;
    let (mut reader, mut writer) = socket.split();
    let mut pending = None;
    loop {
        // Keep reading even at zero credit and during a stalled socket
        // write. A partial control frame stays pinned and write_all_buf
        // advances past any bytes sent before a control frame wins.
        let read = TcpFrame::read_control(&mut reader);
        tokio::pin!(read);
        let command = loop {
            let item = tokio::select! {
                command = &mut read => break command?,
                result = writer.write_all_buf(outgoing), if !outgoing.is_empty() => {
                    result?;
                    if let Some((original, sent, kind)) = pending.take() {
                        compressor.record(original, sent, is_data(kind));
                        if kind == BufferDataType::EndOfPartition {
                            return Ok(());
                        }
                    }
                    *outgoing = Bytes::new();
                    continue;
                }
                item = view.next(credit > 0), if outgoing.is_empty() => item?,
            };
            if item.buffer.compressed {
                return Err(network_error("expected uncompressed producer buffer"));
            }
            let data_type = item.buffer.data_type;
            if is_data(data_type) {
                credit -= 1;
            }
            let original = wire::RESPONSE_OVERHEAD + item.buffer.readable_bytes();
            *outgoing = TcpFrame::BufferResponse(BufferResponse {
                receiver_id: receiver,
                sequence_number: item.sequence_number,
                backlog: i32::try_from(item.backlog)
                    .map_err(|_| network_error("backlog overflow"))?,
                data_type,
                payload: Bytes::from_owner(Payload(item.buffer)),
            })
            .encode_with(Some(compressor))?;
            pending = Some((original, outgoing.len(), data_type));
        };
        match command {
            TcpFrame::AddCredit(add) if add.receiver_id == receiver => {
                grant(&mut credit, add.credit)?
            }
            TcpFrame::ResumeConsumption { receiver_id } if receiver_id == receiver => {
                view.0.resume_consumption()?;
            }
            TcpFrame::PromoteEvent {
                receiver_id,
                sequence_number,
            } if receiver_id == receiver => {
                view.0.promote_event(sequence_number)?;
            }
            _ => return Err(network_error("unexpected control frame or receiver")),
        }
    }
}

#[derive(Default)]
struct Inbox {
    // Replay has no wire sequence, pool lease or outstanding TCP credit.
    replay: VecDeque<Buffer>,
    buffers: VecDeque<BufferAndBacklog>,
    expected: i32,
    promotions: HashSet<i32>,
    failure: Option<RhError>,
    released: bool,
    reader: Option<Waker>,
    waiters: Waiters,
}

fn priority_barrier(buffer: &Buffer) -> Result<Buffer> {
    let NetworkEvent::Barrier(barrier) = EventSerializer::from_buffer(buffer)? else {
        return Err(network_error("only checkpoint barriers can be promoted"));
    };
    Ok(EventSerializer::to_buffer(
        &NetworkEvent::Barrier(barrier.as_unaligned()),
        true,
    ))
}

impl Inbox {
    fn check(&self) -> Result<()> {
        if let Some(error) = &self.failure {
            return Err(RhError::new(error.code, &error.message));
        }
        if self.released {
            return Err(network_error("input channel released"));
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<Vec<Buffer>> {
        self.check()?;
        Ok(snapshot_data(
            self.replay
                .iter()
                .chain(self.buffers.iter().map(|item| &item.buffer)),
        ))
    }

    fn restore(inbox: &Mutex<Self>, buffers: Vec<Buffer>) -> Result<()> {
        if buffers.is_empty() {
            return inbox.lock().unwrap().check();
        }
        Self::update(inbox, |inbox| {
            inbox.check()?;
            inbox.replay.extend(buffers);
            Ok(())
        })
    }

    fn enqueue(&mut self, item: BufferAndBacklog) {
        if item.buffer.data_type == BufferDataType::PrioritizedEventBuffer {
            let index = self
                .buffers
                .partition_point(|b| b.buffer.data_type == BufferDataType::PrioritizedEventBuffer);
            self.buffers.insert(index, item);
        } else {
            self.buffers.push_back(item);
        }
    }

    // Sequence checks follow wire order, before a priority event can
    // overtake regular buffers in the gate's ready queue.
    fn accept(&mut self, mut item: BufferAndBacklog, action: NetworkAction) -> Result<bool> {
        if item.sequence_number != self.expected {
            return Err(RhError::new(
                ErrorCode::Network,
                format!(
                    "expected buffer sequence {}, got {}",
                    self.expected, item.sequence_number
                ),
            ));
        }
        self.expected = self.expected.wrapping_add(1);
        let resume = self.promotions.remove(&item.sequence_number)
            && item.buffer.data_type == BufferDataType::AlignedCheckpointBarrier;
        if action == NetworkAction::Drop {
            return Ok(item.buffer.data_type == BufferDataType::AlignedCheckpointBarrier);
        }
        if resume {
            item.buffer = priority_barrier(&item.buffer)?;
        }
        EventSerializer::prioritize_unaligned(&mut item.buffer);
        if action == NetworkAction::Duplicate {
            self.enqueue(BufferAndBacklog {
                buffer: item.buffer.clone(),
                ..item
            });
        }
        self.enqueue(item);
        Ok(resume)
    }

    fn promote(
        &mut self,
        receiver_id: InputChannelInfo,
        sequence_number: i32,
    ) -> Result<Option<TcpFrame>> {
        if let Some(index) = self
            .buffers
            .iter()
            .position(|b| b.sequence_number == sequence_number)
        {
            let priority = priority_barrier(&self.buffers[index].buffer)?;
            let mut item = self.buffers.remove(index).unwrap();
            let aligned = item.buffer.data_type == BufferDataType::AlignedCheckpointBarrier;
            item.buffer = priority;
            self.enqueue(item);
            return Ok(aligned.then_some(TcpFrame::ResumeConsumption { receiver_id }));
        }
        // The producer may have already sent the barrier and blocked its
        // view. In that case accept() must promote it and resume the view.
        if sequence_number.wrapping_sub(self.expected) >= 0
            && self.promotions.insert(sequence_number)
        {
            return Ok(Some(TcpFrame::PromoteEvent {
                receiver_id,
                sequence_number,
            }));
        }
        Ok(None)
    }

    fn update<T>(inbox: &Mutex<Self>, change: impl FnOnce(&mut Self) -> T) -> T {
        let mut inbox = inbox.lock().unwrap();
        let result = change(&mut inbox);
        let reader = inbox.reader.take();
        let waiters = inbox.waiters.take();
        drop(inbox);
        wake_all(waiters);
        if let Some(reader) = reader {
            reader.wake();
        }
        result
    }

    fn disconnect(inbox: &Mutex<Self>, error: RhError) {
        // A gate blocked on alignment cannot drain data to discover EOF.
        // Publish the failure atomically, then recycle outside the lock.
        Self::update(inbox, |inbox| {
            inbox.failure = Some(error);
            (
                std::mem::take(&mut inbox.buffers),
                std::mem::take(&mut inbox.replay),
            )
        });
    }

    fn replay_ready(&self) -> bool {
        !self.replay.is_empty()
            && self
                .buffers
                .front()
                .is_none_or(|item| item.buffer.data_type != BufferDataType::PrioritizedEventBuffer)
    }

    fn next_kind(&self) -> Option<BufferDataType> {
        if self.replay_ready() {
            self.replay.front().map(|buffer| buffer.data_type)
        } else {
            self.buffers.front().map(|item| item.buffer.data_type)
        }
    }

    fn front(&self) -> Result<Option<BufferDataType>> {
        let kind = self.next_kind();
        if kind.is_none() {
            self.check()?;
        }
        Ok(kind)
    }

    fn pop(&mut self) -> Result<Option<BufferAndBacklog>> {
        let mut item = if self.replay_ready() {
            // Number the replay prefix -N..-1. The first live response keeps
            // its original wire number, even if it arrived before restore.
            let sequence_number = (self.replay.len() as i32).wrapping_neg();
            BufferAndBacklog {
                buffer: self.replay.pop_front().unwrap(),
                backlog: self.replay.len(),
                next_data_type: None,
                sequence_number,
            }
        } else if let Some(item) = self.buffers.pop_front() {
            item
        } else {
            self.check()?;
            return Ok(None);
        };
        item.next_data_type = self.next_kind();
        Ok(Some(item))
    }
}

struct Connection {
    inbox: Arc<Mutex<Inbox>>,
    commands: mpsc::UnboundedSender<TcpFrame>,
    worker: JoinHandle<()>,
    gate_managed: bool,
}

// Reserved at deployment, connected on request. No socket is opened if a
// later descriptor in the batch fails validation or buffer allocation.
struct GateRequest {
    inbox: Arc<Mutex<Inbox>>,
    address: SocketAddr,
    runtime: Handle,
    shutdown: watch::Sender<bool>,
    pool: Arc<dyn BufferPool>,
    max_decompressed_size: usize,
    injector: Injector,
}

impl Drop for Connection {
    fn drop(&mut self) {
        // Aborting is asynchronous. Exclude a released channel from
        // environment snapshots even while its worker still owns the inbox.
        self.inbox.lock().unwrap().released = true;
        self.worker.abort();
    }
}

impl Connection {
    fn spawn(
        request: PartitionRequest,
        socket: impl Future<Output = Result<TcpStream>> + Send + 'static,
        gate: Option<GateRequest>,
    ) -> Self {
        let runtime = gate
            .as_ref()
            .map_or_else(Handle::current, |g| g.runtime.clone());
        // Subscribe before spawning so shutdown also waits for workers
        // that have not yet been polled by the runtime.
        let mut stop = gate.as_ref().map(|g| g.shutdown.subscribe());
        let gate_managed = gate.is_some();
        let inbox = gate
            .as_ref()
            .map(|gate| gate.inbox.clone())
            .unwrap_or_default();
        let incoming = inbox.clone();
        let (commands, controls) = mpsc::unbounded_channel();
        let credits = commands.clone();
        let worker = runtime.spawn(async move {
            let transfer = async {
                receive(
                    socket.await?,
                    request,
                    controls,
                    credits,
                    &incoming,
                    gate.as_ref(),
                )
                .await
            };
            let result = if let Some(stop) = &mut stop {
                tokio::select! {
                    biased;
                    _ = stop.wait_for(|closed| *closed) => {
                        Inbox::disconnect(&incoming, network_error("shuffle environment closed"));
                        return;
                    }
                    result = transfer => result,
                }
            } else {
                transfer.await
            };
            if let Err(error) = result {
                if error.code == ErrorCode::Io {
                    Inbox::disconnect(
                        &incoming,
                        RhError::new(
                            ErrorCode::Network,
                            format!("upstream disconnected before EndOfPartition: {error}"),
                        ),
                    );
                } else {
                    Inbox::update(&incoming, |inbox| inbox.failure = Some(error));
                }
            }
        });
        Self {
            inbox,
            commands,
            worker,
            gate_managed,
        }
    }

    fn send(&self, command: TcpFrame) -> Result<()> {
        self.commands
            .send(command)
            .map_err(|_| network_error("partition connection closed"))
    }
}

/// A connected input channel. Its socket worker wakes the input gate as
/// buffers arrive. Each data lease returns one credit on its final drop.
pub struct RemoteInputChannel {
    request: PartitionRequest,
    pending: Option<GateRequest>,
    connection: Option<Connection>,
    checkpoint: Option<u64>,
}

impl RemoteInputChannel {
    /// Connect and send the request immediately, including any initial credit.
    pub async fn connect(address: impl ToSocketAddrs, request: PartitionRequest) -> Result<Self> {
        let socket = Self::open(address, request).await?;
        Ok(Self {
            request,
            pending: None,
            connection: Some(Connection::spawn(
                request,
                std::future::ready(Ok(socket)),
                None,
            )),
            checkpoint: None,
        })
    }

    async fn open(address: impl ToSocketAddrs, request: PartitionRequest) -> Result<TcpStream> {
        let mut socket = TcpStream::connect(address).await?;
        socket.set_nodelay(true)?;
        TcpFrame::PartitionRequest(request)
            .write_to(&mut socket)
            .await?;

        Ok(socket)
    }

    fn connection(&self) -> Result<&Connection> {
        self.connection
            .as_ref()
            .ok_or_else(|| network_error("input channel released"))
    }

    /// Wait without consuming. Independent waiters and the gate's reader
    /// are all notified when live or restored data becomes available.
    pub async fn available(&self) -> Result<()> {
        let inbox = &self.connection()?.inbox;
        let waiter = Waiter::default();
        poll_fn(|cx| {
            let mut inbox = inbox.lock().unwrap();
            if inbox.front()?.is_some() {
                return Poll::Ready(Ok(()));
            }
            waiter.arm(cx.waker());
            inbox.waiters.register(&waiter);
            Poll::Pending
        })
        .await
    }

    /// Copy unconsumed replay and TCP data in FIFO order, excluding events.
    pub fn snapshot_inflight_buffers(&self) -> Result<Vec<Buffer>> {
        self.connection()?.inbox.lock().unwrap().snapshot()
    }

    /// Replay before live data without granting credit or advancing the
    /// wire sequence. Replay buffers report local sequence numbers -N..-1.
    pub fn restore_inflight_buffers(&self, buffers: &[Buffer]) -> Result<()> {
        Inbox::restore(&self.connection()?.inbox, prepare_replay(buffers)?)
    }

    /// Increase the window, for example to start a channel with zero credit.
    pub fn add_credit(&self, credit: i32) -> Result<()> {
        if credit <= 0 {
            return Err(network_error("credit increment must be positive"));
        }
        self.connection()?.send(TcpFrame::AddCredit(AddCredit {
            receiver_id: self.request.receiver_id,
            credit,
        }))
    }

    pub fn release(&mut self) -> Result<()> {
        self.pending = None;
        self.connection = None;
        Ok(())
    }
}

async fn receive(
    mut socket: TcpStream,
    request: PartitionRequest,
    mut controls: mpsc::UnboundedReceiver<TcpFrame>,
    credits: mpsc::UnboundedSender<TcpFrame>,
    inbox: &Mutex<Inbox>,
    gate: Option<&GateRequest>,
) -> Result<()> {
    // Return the actual segment before advertising it. Only the final
    // drop of all slices of the received buffer can grant another credit.
    let pool = gate.map(|g| g.pool.clone());
    let commands = credits.clone();
    let recycler: Arc<dyn BufferRecycler> = Arc::new(move |segment: MemorySegment| {
        if let Some(pool) = &pool {
            pool.recycle(segment);
        }
        let _ = credits.send(TcpFrame::AddCredit(AddCredit {
            receiver_id: request.receiver_id,
            credit: 1,
        }));
    });
    let (mut reader, mut writer) = socket.split();
    let mut credit = request.credit;
    let limit = gate.map_or(wire::MAX_BUFFER_SIZE, |g| g.max_decompressed_size);
    let mut outgoing = Bytes::new();
    let publish = |item, action| -> Result<()> {
        if Inbox::update(inbox, |queue| queue.accept(item, action))? {
            let _ = commands.send(TcpFrame::ResumeConsumption {
                receiver_id: request.receiver_id,
            });
        }
        Ok(())
    };
    // Delay delivery in wire order, never the socket read that detects EOF.
    // The delayed buffers still consume credit until delivered or discarded.
    let mut delayed = VecDeque::<(Instant, BufferAndBacklog, NetworkAction)>::new();
    loop {
        let read = TcpFrame::read_body(&mut reader);
        tokio::pin!(read);
        let response = loop {
            tokio::select! {
                frame = &mut read => break frame,
                () = async { sleep_until(delayed[0].0).await }, if !delayed.is_empty() => {
                    let (_, item, action) = delayed.pop_front().unwrap();
                    publish(item, action)?;
                }
                result = writer.write_all_buf(&mut outgoing), if !outgoing.is_empty() => result?,
                Some(command) = controls.recv(), if outgoing.is_empty() => {
                    if let TcpFrame::AddCredit(add) = &command {
                        grant(&mut credit, add.credit)?;
                    }
                    outgoing = command.encode()?;
                }
            }
        };
        // Credit may have changed while reading a partial frame. Bound the
        // decode now, before allocating output or taking a pool segment.
        let decode_limit = if credit > 0 { limit } else { 0 };
        let response = match response.and_then(|body| TcpFrame::decode_body(body, decode_limit)) {
            Ok(TcpFrame::BufferResponse(response)) => response,
            Ok(TcpFrame::ErrorResponse { message }) => return Err(network_error(&message)),
            Ok(_) => return Err(network_error("expected buffer response")),
            Err(error) if error.code == ErrorCode::Network => {
                // A corrupt frame must also wake a gate blocked on alignment
                // with earlier data still holding pool leases.
                Inbox::disconnect(inbox, error);
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        if response.receiver_id != request.receiver_id {
            return Err(network_error("unexpected buffer receiver"));
        }
        let kind = response.data_type;
        let mut buffer = if is_data(kind) {
            if credit == 0 {
                return Err(network_error("data received without credit"));
            }
            credit -= 1;
            if let Some(gate) = gate {
                let segment = gate
                    .pool
                    .request_memory_segment()?
                    .ok_or_else(|| network_error("no segment for granted credit"))?;
                let mut buffer = Buffer::new(segment, recycler.clone());
                crate::codec::write_buffer(&mut buffer, &response.payload, kind)?;
                buffer
            } else {
                Buffer::new(
                    MemorySegment::from_vec(response.payload.into()),
                    recycler.clone(),
                )
            }
        } else {
            crate::codec::owned_buffer(response.payload.into(), kind)
        };
        buffer.data_type = kind;
        let item = BufferAndBacklog {
            buffer,
            backlog: response.backlog as usize,
            next_data_type: None,
            sequence_number: response.sequence_number,
        };
        let injector = gate.and_then(|g| g.injector.read().unwrap().clone());
        let action = match injector {
            Some(injector) => injector.before_receive(request.receiver_id, item.sequence_number)?,
            None => NetworkAction::Pass,
        };
        let mut deadline = delayed.back().map(|entry| entry.0);
        if let NetworkAction::Delay(duration) = action {
            deadline = Some(
                deadline
                    .unwrap_or_else(Instant::now)
                    .checked_add(duration)
                    .ok_or_else(|| network_error("receive delay overflow"))?,
            );
        }
        if let Some(deadline) = deadline {
            delayed.push_back((deadline, item, action));
        } else {
            publish(item, action)?;
        }
        if kind == BufferDataType::EndOfPartition && action != NetworkAction::Drop {
            break;
        }
    }
    // The terminal frame is complete. A subsequent FIN is now expected.
    drop(socket);
    for (deadline, item, action) in delayed {
        sleep_until(deadline).await;
        publish(item, action)?;
    }
    Ok(())
}

impl InputChannel for RemoteInputChannel {
    fn channel_info(&self) -> InputChannelInfo {
        self.request.receiver_id
    }

    fn partition_id(&self) -> ResultPartitionID {
        self.request.partition_id
    }

    fn request_subpartitions(&mut self) -> Result<()> {
        if let Some(gate) = self.pending.take() {
            if *gate.shutdown.borrow() {
                return Err(network_error("shuffle environment closed"));
            }
            let socket = Self::open(gate.address, self.request);
            self.connection = Some(Connection::spawn(self.request, socket, Some(gate)));
        }
        self.connection().map(|_| ())
    }

    fn peek_data_type(&mut self, waker: Option<&Waker>) -> Result<Option<BufferDataType>> {
        let mut inbox = self.connection()?.inbox.lock().unwrap();
        let front = inbox.front()?;
        if let Some(waker) = waker {
            inbox.reader = Some(waker.clone());
        }
        Ok(front)
    }

    fn next_buffer(&mut self) -> Result<Option<BufferAndBacklog>> {
        let connection = self.connection()?;
        let Some(item) = connection.inbox.lock().unwrap().pop()? else {
            return Ok(None);
        };
        if connection.gate_managed
            && item.buffer.data_type == BufferDataType::AlignedCheckpointBarrier
        {
            // SingleInputGate takes over alignment at this point. Let the
            // producer fill the existing window, without granting credit.
            // The blocked gate retains those leases until it resumes.
            connection.send(TcpFrame::ResumeConsumption {
                receiver_id: self.channel_info(),
            })?;
        }
        Ok(Some(item))
    }

    fn resume_consumption(&mut self) -> Result<()> {
        if self.pending.is_some() {
            return Ok(());
        }
        let connection = self.connection()?;
        if connection.gate_managed {
            // The next barrier may already be at the producer. A second
            // wire resume here could inadvertently release that barrier.
            return Ok(());
        }
        connection.send(TcpFrame::ResumeConsumption {
            receiver_id: self.channel_info(),
        })
    }

    fn convert_to_priority_event(&mut self, sequence_number: i32) -> Result<()> {
        self.request_subpartitions()?;
        let connection = self.connection()?;
        let command = Inbox::update(&connection.inbox, |inbox| {
            inbox.promote(self.channel_info(), sequence_number)
        })?;
        if let Some(command) = command {
            connection.send(command)?;
        }
        Ok(())
    }

    fn checkpoint_started(&mut self, barrier: CheckpointBarrier) -> Result<()> {
        if self.is_released() {
            return Err(network_error("input channel released"));
        }
        if self.checkpoint.is_some_and(|id| id > barrier.id) {
            return Err(RhError::new(
                ErrorCode::Checkpoint,
                "stale channel checkpoint",
            ));
        }
        self.checkpoint = Some(barrier.id);
        Ok(())
    }

    fn checkpoint_stopped(&mut self, checkpoint_id: u64) {
        if self.checkpoint == Some(checkpoint_id) {
            self.checkpoint = None;
        }
    }

    fn release_all_resources(&mut self) -> Result<()> {
        self.release()
    }

    fn is_released(&self) -> bool {
        self.pending.is_none() && self.connection.is_none()
    }
}

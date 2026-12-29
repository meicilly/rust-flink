//! A single task owns all wire I/O, including time-triggered bundle finishes.
//! A timed-out or malformed exchange terminates the task and drops the stream,
//! so a partial write or a late response can never enter the next bundle.

use crate::{
    decode_arrow_ipc_stream, decode_row_batch, encode_arrow_ipc_stream, encode_row_batch,
    fn_execution::aggregate_request,
    udf::{arrow_type, ArrowCall},
    ArrowRecordBatch, ControlRequest, ControlResponse, Frame, InMemoryWorkerTransport,
    LocalMockPythonWorker, PythonConfigOptions, PythonFunctionKind, PythonProcessTransport,
    PythonUdfDescriptor, PythonWorkerPool, PythonWorkerTransport, VectorizedPythonUdf,
    WorkerChannel, FRAME_HEADER_LEN,
};
use flink_table_common::{FieldValue, LogicalType, RowData, RowKind};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{mem, time::Duration};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{sleep_until, timeout, Instant},
};

type Outputs = Vec<Vec<u8>>;

#[derive(Default)]
struct BundleOutputs {
    frames: Outputs,
    // Only typed Arrow requests need an out-of-band changelog. Raw
    // process_element calls have no RowKind and default to insert.
    arrow_kinds: Vec<(usize, Vec<RowKind>)>,
}

impl BundleOutputs {
    fn into_rows(self, output_type: Option<&LogicalType>) -> Result<Vec<RowData>> {
        let mut rows = Vec::new();
        let mut kinds = self.arrow_kinds.into_iter().peekable();
        for (index, frame) in self.frames.into_iter().enumerate() {
            let Some(ty) = output_type else {
                rows.extend(decode_row_batch(&frame)?);
                continue;
            };
            let start = rows.len();
            for batch in decode_arrow_ipc_stream(&frame)? {
                if batch.num_columns() != 1 || batch.columns()[0].data_type() != arrow_type(ty)? {
                    return Err(crate::invalid("unexpected Arrow result schema"));
                }
                for mut row in batch.to_rows() {
                    narrow(&mut row.fields[0], ty)?;
                    rows.push(row);
                }
            }
            if let Some((_, input)) = kinds.next_if(|(i, _)| *i == index) {
                if input.len() != rows.len() - start {
                    return Err(crate::invalid("Arrow result length differs from input"));
                }
                for (row, kind) in rows[start..].iter_mut().zip(input) {
                    row.kind = kind;
                }
            }
        }
        Ok(rows)
    }
}

fn narrow(value: &mut FieldValue, ty: &LogicalType) -> Result<()> {
    use FieldValue as F;
    use LogicalType as T;
    let overflow = |_| crate::invalid("Arrow result exceeds declared integer width");
    *value = match (&*value, ty) {
        (F::BigInt(x), T::TinyInt) => F::TinyInt((*x).try_into().map_err(overflow)?),
        (F::BigInt(x), T::SmallInt) => F::SmallInt((*x).try_into().map_err(overflow)?),
        (F::BigInt(x), T::Int) => F::Int((*x).try_into().map_err(overflow)?),
        (F::Double(x), T::Float) => F::Float(*x as f32),
        _ => return Ok(()),
    };
    Ok(())
}

/// One registered transform, with at most one active bundle. Size and time
/// limits finish bundles automatically. Outputs accumulate in order until
/// finish_bundle or close drains them, including any automatic finishes.
/// The bundle timer flushes between exchanges. The worker timeout bounds
/// each in-flight exchange, including a finish triggered by the timer.
pub struct PythonFunctionRunner<T> {
    unopened: Option<(Session<T>, PythonUdfDescriptor)>,
    running: Option<Driver>,
    kind: PythonFunctionKind,
    batch_size: usize,
    arrow_output: Option<LogicalType>,
}

impl PythonFunctionRunner<PythonProcessTransport> {
    /// Stage dependencies and start one interpreter. Call `open` to register
    /// the trusted module or pickled function, then `close` to flush and reap it.
    pub async fn process(options: PythonConfigOptions, udf: PythonUdfDescriptor) -> Result<Self> {
        udf.validate()?;
        let transport = PythonProcessTransport::spawn(&options).await?;
        Ok(Self::new(options, udf, transport))
    }

    pub async fn process_vectorized(
        options: PythonConfigOptions,
        udf: VectorizedPythonUdf,
    ) -> Result<Self> {
        Self::process(options, udf.into_descriptor()).await
    }

    pub async fn execute_vectorized_pooled(
        pool: &PythonWorkerPool,
        udf: &VectorizedPythonUdf,
        rows: &[RowData],
    ) -> Result<Vec<RowData>> {
        pool.execute_vectorized(udf, rows).await
    }

    /// Execute an idempotent scalar call, replaying the full input on disconnect.
    pub async fn execute_udf_pooled(
        pool: &PythonWorkerPool,
        udf: &PythonUdfDescriptor,
        rows: &[RowData],
    ) -> Result<Vec<RowData>> {
        pool.execute(udf, PythonFunctionKind::ScalarFunction, rows)
            .await
    }

    /// Execute an idempotent table function, retaining emission order.
    pub async fn execute_udtf_pooled(
        pool: &PythonWorkerPool,
        udf: &PythonUdfDescriptor,
        rows: &[RowData],
    ) -> Result<Vec<RowData>> {
        pool.execute(udf, PythonFunctionKind::TableFunction, rows)
            .await
    }

    /// Aggregate one independent input from a fresh accumulator. For keyed
    /// state spanning calls and checkpoints use [`Self::process`].
    pub async fn execute_udaf_pooled(
        pool: &PythonWorkerPool,
        udf: &PythonUdfDescriptor,
        rows: &[RowData],
    ) -> Result<FieldValue> {
        let mut result = pool
            .execute(udf, PythonFunctionKind::AggregateFunction, rows)
            .await?;
        if result.len() != 1 || result[0].arity() != 1 {
            return Err(crate::invalid("expected one aggregate value"));
        }
        Ok(result[0].fields.remove(0))
    }
}

impl PythonFunctionRunner<InMemoryWorkerTransport> {
    pub fn local(
        options: PythonConfigOptions,
        udf: PythonUdfDescriptor,
        worker: LocalMockPythonWorker,
    ) -> Result<(Self, JoinHandle<Result<()>>)> {
        options.validate()?;
        udf.validate()?;
        let (client, server) = InMemoryWorkerTransport::pair(options.buffer_memory_size)?;
        let task = worker.spawn(server, &options);
        Ok((Self::new(options, udf, client), task))
    }
}

impl<T: PythonWorkerTransport> PythonFunctionRunner<T> {
    pub fn new(options: PythonConfigOptions, udf: PythonUdfDescriptor, transport: T) -> Self {
        let session = Session::new(options, transport);
        Self {
            kind: udf.kind,
            arrow_output: udf.is_vectorized().then(|| udf.output_type.clone()),
            batch_size: session.options.effective_arrow_batch_size(),
            unopened: Some((session, udf)),
            running: None,
        }
    }

    pub async fn open(&mut self) -> Result<()> {
        let (mut session, udf) = self
            .unopened
            .take()
            .ok_or_else(|| state("runner already opened or closed"))?;
        session.options.validate()?;
        udf.validate()?;
        session.register(udf).await?;
        self.batch_size = session.batch_size();
        let (tx, rx) = mpsc::channel(1);
        self.running = Some(Driver {
            tx,
            task: tokio::spawn(session.run(rx)),
        });
        Ok(())
    }

    /// Start explicitly, returning the new bundle ID. The first element
    /// after a flush can also start a bundle implicitly.
    pub async fn start_bundle(&mut self) -> Result<u32> {
        self.request(Command::Start).await?
    }

    pub async fn process_element(&mut self, payload: impl Into<Vec<u8>>) -> Result<()> {
        self.request(|reply| Command::Process(payload.into(), reply))
            .await
    }

    /// Send a typed input, retaining its changelog kind. Aggregate functions
    /// use the empty key unless a key is supplied via `process_keyed_row`.
    pub async fn process_row(&mut self, row: &RowData) -> Result<()> {
        self.process_rows(std::slice::from_ref(row)).await
    }

    /// Batch typed rows without crossing a size-triggered bundle boundary.
    pub async fn process_rows(&mut self, rows: &[RowData]) -> Result<()> {
        let key = (self.kind == PythonFunctionKind::AggregateFunction).then_some(&[][..]);
        self.send_rows(key, rows).await
    }

    pub(crate) async fn send_rows(&mut self, key: Option<&[u8]>, rows: &[RowData]) -> Result<()> {
        if self.running.is_none() {
            return Err(state("runner is not open"));
        }
        for chunk in rows.chunks(self.batch_size) {
            self.request(|reply| Command::Rows(key.map(<[u8]>::to_vec), chunk.to_vec(), reply))
                .await?;
        }
        Ok(())
    }

    /// Drain row results from all pending bundles in emission order.
    pub async fn finish_rows(&mut self) -> Result<Vec<RowData>> {
        self.request(Command::Finish)
            .await?
            .into_rows(self.arrow_output.as_ref())
    }

    pub(crate) fn require_aggregate(&self) -> Result<()> {
        if self.kind != PythonFunctionKind::AggregateFunction {
            return Err(state("operation requires an AggregateFunction"));
        }
        Ok(())
    }

    pub(crate) async fn aggregate_call(&mut self, payload: Vec<u8>) -> Result<Outputs> {
        self.require_aggregate()?;
        self.request(|reply| Command::Aggregate(payload, reply))
            .await
    }

    /// Finish any active bundle and take all undrained output exactly once.
    pub async fn finish_bundle(&mut self) -> Result<Outputs> {
        Ok(self.request(Command::Finish).await?.frames)
    }

    /// Flush remaining records and wait for the worker's Shutdown acknowledgement.
    /// Closing again, including after a failed exchange, is harmless.
    pub async fn close(&mut self) -> Result<Outputs> {
        self.unopened = None;
        if self.running.is_none() {
            return Ok(Vec::new());
        }
        let outputs = self.request(Command::Close).await?;
        self.join().await?;
        Ok(outputs)
    }

    async fn request<R>(&mut self, make: impl FnOnce(oneshot::Sender<R>) -> Command) -> Result<R> {
        let driver = self
            .running
            .as_ref()
            .ok_or_else(|| state("runner is not open"))?;
        let (tx, rx) = oneshot::channel();
        // A failed send also drops the reply sender. Joining in either case
        // recovers the original error, even if the idle timer observed it.
        let _ = driver.tx.send(make(tx)).await;
        match rx.await {
            Ok(value) => Ok(value),
            Err(_) => {
                self.join().await?;
                Err(state("runner closed before replying"))
            }
        }
    }

    async fn join(&mut self) -> Result<()> {
        let mut driver = self
            .running
            .take()
            .ok_or_else(|| state("runner is not open"))?;
        (&mut driver.task)
            .await
            .map_err(|e| RhError::new(ErrorCode::Internal, e.to_string()))?
    }
}

fn state(message: &str) -> RhError {
    RhError::new(ErrorCode::State, message)
}

struct Driver {
    tx: mpsc::Sender<Command>,
    task: JoinHandle<Result<()>>,
}

impl Drop for Driver {
    fn drop(&mut self) {
        self.task.abort();
    }
}

enum Command {
    Start(oneshot::Sender<Result<u32>>),
    Process(Vec<u8>, oneshot::Sender<()>),
    Rows(Option<Vec<u8>>, Vec<RowData>, oneshot::Sender<()>),
    Aggregate(Vec<u8>, oneshot::Sender<Outputs>),
    Finish(oneshot::Sender<BundleOutputs>),
    Close(oneshot::Sender<Outputs>),
}

pub(crate) struct Session<T> {
    channel: WorkerChannel<T>,
    options: PythonConfigOptions,
    transform_id: String,
    bundle_id: u32,
    deadline: Option<Instant>,
    count: usize,
    output_ended: bool,
    outputs: BundleOutputs,
    arrow: Option<ArrowCall>,
}

// A lease owns the session exclusively for the full call. There is no idle
// interval between input chunks requiring a separate timer/driver task.
impl Session<PythonProcessTransport> {
    pub(crate) fn transport(&mut self) -> &mut PythonProcessTransport {
        self.channel.transport_mut()
    }

    pub(crate) async fn execute(
        &mut self,
        udf: &PythonUdfDescriptor,
        register: bool,
        rows: &[RowData],
    ) -> Result<Vec<RowData>> {
        if register {
            self.register(udf.clone()).await?;
        }
        let aggregate = udf.kind == PythonFunctionKind::AggregateFunction;
        let key = aggregate.then_some(&[][..]);
        for chunk in rows.chunks(self.batch_size()) {
            self.rows(key, chunk).await?;
        }
        if aggregate {
            self.aggregate(aggregate_request("get_value", &[], [])?)
                .await?;
        }
        self.finish().await?;
        mem::take(&mut self.outputs).into_rows(self.arrow.as_ref().map(|a| &a.output_type))
    }

    pub(crate) async fn shutdown(mut self) -> Result<()> {
        self.control(ControlRequest::Shutdown).await
    }
}

impl<T: PythonWorkerTransport> Session<T> {
    pub(crate) fn new(options: PythonConfigOptions, transport: T) -> Self {
        Self {
            channel: WorkerChannel::new(transport, &options),
            options,
            transform_id: String::new(),
            bundle_id: 0,
            deadline: None,
            count: 0,
            output_ended: false,
            outputs: BundleOutputs::default(),
            arrow: None,
        }
    }

    async fn register(&mut self, udf: PythonUdfDescriptor) -> Result<()> {
        self.arrow = udf.arrow_call()?;
        self.transform_id.clone_from(&udf.name);
        self.control(ControlRequest::RegisterUdf(udf)).await
    }

    fn batch_size(&self) -> usize {
        let limit = self.options.effective_arrow_batch_size();
        self.arrow
            .as_ref()
            .map_or(limit, |a| limit.min(a.max_arrow_batch_size))
    }

    async fn run(mut self, mut rx: mpsc::Receiver<Command>) -> Result<()> {
        loop {
            let command = if let Some(deadline) = self.deadline {
                tokio::select! {
                    biased;
                    _ = sleep_until(deadline) => {
                        self.finish().await?;
                        continue;
                    }
                    command = rx.recv() => command,
                }
            } else {
                rx.recv().await
            };
            match command {
                Some(Command::Start(reply)) => {
                    let result = if self.deadline.is_some() {
                        Err(state("bundle already active"))
                    } else {
                        self.start().await?;
                        Ok(self.bundle_id)
                    };
                    let _ = reply.send(result);
                }
                Some(Command::Process(payload, reply)) => {
                    self.process(payload, 1).await?;
                    let _ = reply.send(());
                }
                Some(Command::Rows(key, rows, reply)) => {
                    self.rows(key.as_deref(), &rows).await?;
                    let _ = reply.send(());
                }
                Some(Command::Aggregate(payload, reply)) => {
                    // State operations are ordered with data but neither use up
                    // bundle capacity nor drain the caller's pending row output.
                    let offset = self.outputs.frames.len();
                    self.aggregate(payload).await?;
                    let _ = reply.send(self.outputs.frames.split_off(offset));
                }
                Some(Command::Finish(reply)) => {
                    self.finish().await?;
                    if let Err(outputs) = reply.send(mem::take(&mut self.outputs)) {
                        self.outputs = outputs;
                    }
                }
                Some(Command::Close(reply)) => {
                    self.finish().await?;
                    self.control(ControlRequest::Shutdown).await?;
                    let _ = reply.send(self.outputs.frames);
                    return Ok(());
                }
                None => return Ok(()),
            }
        }
    }

    fn payload_limit(&self) -> usize {
        let overhead = FRAME_HEADER_LEN + 5 + self.transform_id.len();
        self.options.max_frame_bytes.saturating_sub(overhead)
    }

    // A checkpoint can span many frames. Keep the entire call on the driver
    // so a timer or another request cannot interrupt a partial restore/merge.
    async fn aggregate(&mut self, payload: Vec<u8>) -> Result<()> {
        let limit = self.payload_limit();
        if payload.len() <= limit {
            return self.process(payload, 0).await;
        }
        let overhead = aggregate_request("append", &[], [Vec::new()])?.len();
        let size = limit.saturating_sub(overhead);
        if size == 0 {
            return Err(crate::invalid("frame limit too small for aggregate data"));
        }
        let mut chunks = payload.chunks(size).peekable();
        while let Some(chunk) = chunks.next() {
            let op = if chunks.peek().is_some() {
                "append"
            } else {
                "commit"
            };
            self.process(aggregate_request(op, &[], [chunk.to_vec()])?, 0)
                .await?;
        }
        Ok(())
    }

    async fn rows(&mut self, key: Option<&[u8]>, mut rows: &[RowData]) -> Result<()> {
        let limit = self.payload_limit();
        while !rows.is_empty() {
            if self
                .deadline
                .is_some_and(|deadline| deadline <= Instant::now())
            {
                self.finish().await?;
            }
            if self.deadline.is_none() {
                self.start().await?;
            }
            let mut n = rows.len().min(self.options.bundle_size - self.count);
            let payload = loop {
                let batch = if let Some(arrow) = &self.arrow {
                    encode_arrow_ipc_stream(&ArrowRecordBatch::from_rows(
                        arrow.schema.clone(),
                        &rows[..n],
                    )?)?
                } else {
                    encode_row_batch(&rows[..n])?
                };
                let payload = match key {
                    Some(key) => aggregate_request("process_rows", key, [batch])?,
                    None => batch,
                };
                if n == 1 || payload.len() <= limit {
                    break payload;
                }
                n /= 2;
            };
            let index = self.outputs.frames.len();
            self.process(payload, n).await?;
            if self.arrow.is_some() {
                if self.outputs.frames.len() != index + 1 {
                    return Err(crate::invalid("expected one Arrow response per batch"));
                }
                self.outputs
                    .arrow_kinds
                    .push((index, rows[..n].iter().map(|r| r.kind).collect()));
            }
            rows = &rows[n..];
        }
        Ok(())
    }

    async fn process(&mut self, payload: Vec<u8>, count: usize) -> Result<()> {
        if self.deadline.is_none() {
            self.start().await?;
        }
        self.count += count;
        let full = self.count == self.options.bundle_size;
        self.exchange(Frame::DataElement {
            bundle_id: self.bundle_id,
            transform_id: self.transform_id.clone(),
            payload,
            is_last_in_bundle: full,
        })
        .await?;
        if full {
            self.finish().await?;
        }
        Ok(())
    }

    async fn start(&mut self) -> Result<()> {
        self.bundle_id = self
            .bundle_id
            .checked_add(1)
            .ok_or_else(|| state("bundle IDs exhausted"))?;
        self.control(ControlRequest::StartBundle).await?;
        self.deadline = Some(Instant::now() + Duration::from_millis(self.options.bundle_time_ms));
        self.count = 0;
        self.output_ended = false;
        Ok(())
    }

    async fn finish(&mut self) -> Result<()> {
        if self.deadline.is_some() {
            self.control(ControlRequest::FinishBundle).await?;
            self.deadline = None;
        }
        Ok(())
    }

    async fn control(&mut self, request: ControlRequest) -> Result<()> {
        self.exchange(Frame::ControlRequest {
            instruction_id: self.bundle_id,
            request,
        })
        .await
    }

    async fn exchange(&mut self, request: Frame) -> Result<()> {
        let timeout_ms = self.options.worker_timeout_ms;
        let id = request.id();
        let finishing = matches!(
            request,
            Frame::ControlRequest {
                request: ControlRequest::FinishBundle,
                ..
            }
        );
        let shutdown = matches!(
            request,
            Frame::ControlRequest {
                request: ControlRequest::Shutdown,
                ..
            }
        );
        let can_emit = finishing || matches!(request, Frame::DataElement { .. });
        let expected = if finishing {
            ControlResponse::BundleFinished
        } else {
            ControlResponse::Ack
        };
        timeout(Duration::from_millis(timeout_ms), async {
            self.channel.send(&request).await?;
            loop {
                let frame = self.channel.recv().await?.ok_or_else(|| {
                    RhError::new(ErrorCode::Network, "worker disconnected before response")
                })?;
                if frame.id() != id {
                    return Err(RhError::new(
                        ErrorCode::Rpc,
                        "mismatched worker instruction ID",
                    ));
                }
                match frame {
                    Frame::DataElement {
                        transform_id,
                        payload,
                        is_last_in_bundle,
                        ..
                    } if can_emit && !self.output_ended && transform_id == self.transform_id => {
                        self.output_ended = is_last_in_bundle;
                        self.outputs.frames.push(payload);
                    }
                    Frame::ControlResponse {
                        response: ControlResponse::Error { code, message },
                        ..
                    } => {
                        return Err(RhError::new(
                            ErrorCode::Rpc,
                            format!("Python worker error {code}: {message}"),
                        ));
                    }
                    Frame::ControlResponse { response, .. } if response == expected => {
                        if shutdown {
                            self.channel.shutdown().await?;
                        }
                        return Ok(());
                    }
                    _ => {
                        return Err(RhError::new(
                            ErrorCode::Rpc,
                            "unexpected Python worker response",
                        ))
                    }
                }
            }
        })
        .await
        .map_err(|_| {
            RhError::new(
                ErrorCode::Rpc,
                format!("Python worker timed out after {timeout_ms} ms on instruction {id}"),
            )
        })?
    }
}

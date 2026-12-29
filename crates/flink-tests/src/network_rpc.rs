//! Reusable `flink-network` credit-based shuffle & `flink-rpc` mailbox/multiplexing harnesses.

use crate::fixtures::FaultBridge;
use flink_core::{
    AttemptNumber, Buffer, DataType, ExecutionAttemptID, ExecutionGraphID, ExecutionVertexID,
    IntermediateDataSetID, IntermediateResultPartitionID, JobVertexID, ResultPartitionID,
    SubtaskIndex,
};
use flink_network::{
    CompressionConfig, IndexedInputGate, InputGateDeploymentDescriptor, NetworkBufferPool,
    PartitionDescriptor, ResultPartitionType, ResultPartitionWriter, ShuffleDescriptor,
    ShuffleEnvironment, TcpShuffleEnvironment,
};
use flink_rpc::{
    FencedTcpRpcGateway, MailboxMainThreadExecutor, MainThreadExecutor, RpcEndpoint, RpcGateway,
    RpcService, TcpRpcGateway, TcpRpcHandler, TcpRpcService,
};
use flink_state::Bytes;
use flink_test_utils::{PortAllocator, PortLease};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{future::Future, net::SocketAddr, pin::Pin, sync::Arc};

/// Deterministic payload encoder starting with big-endian `seq` followed by a
/// reproducible byte gradient of total size `payload_bytes` (>= 4).
pub fn encode_i32_payload(seq: i32, payload_bytes: usize) -> Bytes {
    let size = payload_bytes.max(4);
    let mut buf = Vec::with_capacity(size);
    buf.extend_from_slice(&seq.to_be_bytes());
    for i in 4..size {
        buf.push(((seq as usize).wrapping_mul(31).wrapping_add(i)) as u8);
    }
    buf.into()
}

/// Decode and validate a single-segment length-prefixed record produced by [`encode_i32_payload`].
pub fn decode_framed_i32(buffer: &Buffer) -> Result<(i32, usize)> {
    if buffer.data_type != DataType::DataBuffer {
        return Err(RhError::new(
            ErrorCode::Network,
            format!("expected DataBuffer, got {:?}", buffer.data_type),
        ));
    }
    let slice = buffer.as_slice();
    if slice.len() < 8 {
        return Err(RhError::new(
            ErrorCode::Serialization,
            "framed record shorter than 8 bytes",
        ));
    }
    let declared_len = i32::from_be_bytes(slice[..4].try_into().unwrap()) as usize;
    let payload = &slice[4..];
    if declared_len != payload.len() {
        return Err(RhError::new(
            ErrorCode::Serialization,
            format!(
                "single-frame length mismatch: header={declared_len}, actual={}",
                payload.len()
            ),
        ));
    }
    let seq = i32::from_be_bytes(payload[..4].try_into().unwrap());
    for (offset, &byte) in payload[4..].iter().enumerate() {
        let expected = ((seq as usize).wrapping_mul(31).wrapping_add(offset + 4)) as u8;
        if byte != expected {
            return Err(RhError::new(
                ErrorCode::Serialization,
                format!("corrupted payload byte at offset {}", offset + 4),
            ));
        }
    }
    Ok((seq, declared_len))
}

/// Reassemble multi-segment `RecordWriter` framed records from a stream of [`Buffer`] chunks
/// and verify every byte against [`encode_i32_payload`].
pub fn reassemble_fragmented_records(buffers: &[Buffer]) -> Result<Vec<(i32, usize)>> {
    let mut stream = Vec::new();
    for buf in buffers {
        if buf.data_type != DataType::DataBuffer {
            return Err(RhError::new(
                ErrorCode::Network,
                "non-data buffer in fragmented record stream",
            ));
        }
        stream.extend_from_slice(buf.as_slice());
    }

    let mut cursor = stream.as_slice();
    let mut out = Vec::new();
    while !cursor.is_empty() {
        if cursor.len() < 4 {
            return Err(RhError::new(
                ErrorCode::Serialization,
                "truncated 4-byte RecordWriter frame header",
            ));
        }
        let len = i32::from_be_bytes(cursor[..4].try_into().unwrap()) as usize;
        cursor = &cursor[4..];
        if cursor.len() < len || len < 4 {
            return Err(RhError::new(
                ErrorCode::Serialization,
                "truncated fragmented record body",
            ));
        }
        let (payload, rest) = cursor.split_at(len);
        cursor = rest;
        let seq = i32::from_be_bytes(payload[..4].try_into().unwrap());
        for (idx, &b) in payload[4..].iter().enumerate() {
            let expected = ((seq as usize).wrapping_mul(31).wrapping_add(idx + 4)) as u8;
            if b != expected {
                return Err(RhError::new(
                    ErrorCode::Serialization,
                    format!(
                        "fragmented payload corruption in record {seq} at {}",
                        idx + 4
                    ),
                ));
            }
        }
        out.push((seq, len));
    }
    Ok(out)
}

/// Parameters for deploying a paired producer writer and consumer input gate over TCP.
#[derive(Debug, Clone)]
pub struct LoopbackShuffleConfig {
    pub total_segments: usize,
    pub segment_size: usize,
    pub initial_credit: i32,
    pub num_subpartitions: u32,
    pub compression: CompressionConfig,
    pub attempt: u32,
}

impl Default for LoopbackShuffleConfig {
    fn default() -> Self {
        Self {
            total_segments: 32,
            segment_size: 256,
            initial_credit: 4,
            num_subpartitions: 1,
            compression: CompressionConfig::default(),
            attempt: 0,
        }
    }
}

/// Loopback [`TcpShuffleEnvironment`] deployment holding a [`PortLease`] for deterministic teardown.
pub struct LoopbackShufflePair {
    pub env: TcpShuffleEnvironment,
    pub partition_id: ResultPartitionID,
    pub writer: Box<dyn ResultPartitionWriter>,
    pub gate: Box<dyn IndexedInputGate>,
    _lease: PortLease,
}

impl LoopbackShufflePair {
    pub async fn deploy(
        config: LoopbackShuffleConfig,
        fault_bridge: Option<Arc<FaultBridge>>,
    ) -> Result<Self> {
        let lease = PortAllocator::allocate_one()?;
        let bind_addr = SocketAddr::from(([127, 0, 0, 1], lease.port()));
        let mut env = TcpShuffleEnvironment::bind_with_compression(
            bind_addr,
            config.total_segments,
            config.segment_size,
            config.initial_credit,
            config.compression,
        )
        .await?;
        if let Some(bridge) = fault_bridge {
            env.set_fault_injector(Some(bridge));
        }

        let make_owner = |vertex_seed: u8| ExecutionAttemptID {
            execution_graph_id: ExecutionGraphID::from_bytes([0x31; 16]),
            execution_vertex_id: ExecutionVertexID {
                job_vertex_id: JobVertexID::from_bytes([vertex_seed; 16]),
                subtask_index: SubtaskIndex(0),
            },
            attempt_number: AttemptNumber(config.attempt),
        };
        let producer_owner = make_owner(0x41);
        let consumer_owner = make_owner(0x42);
        let dataset_id = IntermediateDataSetID::from_bytes([0x51; 16]);
        let partition_id = ResultPartitionID {
            partition_id: IntermediateResultPartitionID {
                intermediate_data_set_id: dataset_id,
                partition_number: 0,
            },
            producer_id: producer_owner,
        };
        let descriptor = ShuffleDescriptor {
            partition: PartitionDescriptor {
                partition_id,
                partition_type: ResultPartitionType::PipelinedBounded,
                num_subpartitions: config.num_subpartitions,
                max_parallelism: 16,
            },
            producer: env.resource_id(),
            address: Some(env.local_addr()),
        };

        let mut writer = env
            .create_result_partition_writers(producer_owner, std::slice::from_ref(&descriptor))?
            .remove(0);
        writer.setup()?;

        let gate_desc = InputGateDeploymentDescriptor {
            consumed_result: dataset_id,
            consumed_subpartitions: 0..config.num_subpartitions,
            channels: vec![descriptor],
        };
        let mut gate = env
            .create_input_gates(consumer_owner, &[gate_desc])?
            .remove(0);
        gate.setup()?;

        Ok(Self {
            _lease: lease,
            env,
            partition_id,
            writer,
            gate,
        })
    }

    /// Release gate & writer, verify segment pool accounting, and close the TCP shuffle listener.
    pub async fn shutdown(self) -> Result<()> {
        let LoopbackShufflePair {
            _lease,
            env,
            partition_id: _,
            mut writer,
            gate,
        } = self;
        drop(gate);
        writer.release(None);
        drop(writer);
        let pool = env.network_buffer_pool();
        // Socket tasks release their input pools asynchronously after gate drop.
        // Check the leases before shutdown destroys the global free list.
        let recycled = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while pool.available_segments() != pool.total_segments() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        env.shutdown().await?;
        if recycled.is_err() {
            return Err(RhError::new(
                ErrorCode::Network,
                "shuffle buffers still leased at shutdown",
            ));
        }
        Ok(())
    }
}

/// Minimal [`RpcEndpoint`] backed by a bounded [`MailboxMainThreadExecutor`].
pub struct MailboxRpcEndpoint {
    id: String,
    address: String,
    executor: MailboxMainThreadExecutor,
}

impl MailboxRpcEndpoint {
    pub fn new(id: impl Into<String>, mailbox_capacity: usize) -> Result<Self> {
        let id = id.into();
        let executor = MailboxMainThreadExecutor::new(id.clone(), mailbox_capacity)?;
        Ok(Self {
            address: id.clone(),
            id,
            executor,
        })
    }

    pub fn mailbox(&self) -> &MailboxMainThreadExecutor {
        &self.executor
    }
}

impl RpcGateway for MailboxRpcEndpoint {
    fn address(&self) -> &str {
        &self.address
    }

    fn hostname(&self) -> &str {
        "127.0.0.1"
    }
}

impl RpcEndpoint for MailboxRpcEndpoint {
    fn endpoint_id(&self) -> &str {
        &self.id
    }

    fn main_thread_executor(&self) -> &dyn MainThreadExecutor {
        &self.executor
    }

    fn on_start(&mut self) -> Result<()> {
        Ok(())
    }

    fn on_stop<'a: 'f, 'f>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'f>> {
        Box::pin(async { Ok(()) })
    }
}

/// Bound [`TcpRpcService`] test harness owning a [`PortLease`].
pub struct TcpRpcHarness {
    pub service: TcpRpcService,
    _lease: PortLease,
}

impl TcpRpcHarness {
    pub async fn bind(fault_bridge: Option<Arc<FaultBridge>>) -> Result<Self> {
        let lease = PortAllocator::allocate_one()?;
        let mut service = TcpRpcService::bind("127.0.0.1", lease.port()).await?;
        if let Some(bridge) = fault_bridge {
            service.set_fault_injector(Some(bridge));
        }
        Ok(Self {
            _lease: lease,
            service,
        })
    }

    pub fn start_endpoint(
        &self,
        endpoint_id: &str,
        mailbox_capacity: usize,
    ) -> Result<(String, MailboxMainThreadExecutor)> {
        let endpoint = MailboxRpcEndpoint::new(endpoint_id, mailbox_capacity)?;
        let mailbox = endpoint.mailbox().clone();
        let gateway = self.service.start_server(Box::new(endpoint))?;
        Ok((gateway.address().to_owned(), mailbox))
    }

    pub fn register_method(
        &self,
        endpoint_address: &str,
        method: &str,
        handler: impl Fn(Vec<u8>) -> Result<Vec<u8>> + Send + Sync + 'static,
    ) -> Result<()> {
        let boxed: Arc<TcpRpcHandler> = Arc::new(handler);
        self.service
            .register_handler(endpoint_address, method, boxed)
    }

    pub fn register_fenced_method(
        &self,
        endpoint_address: &str,
        method: &str,
        token: Vec<u8>,
        handler: impl Fn(Vec<u8>) -> Result<Vec<u8>> + Send + Sync + 'static,
    ) -> Result<()> {
        let boxed: Arc<TcpRpcHandler> = Arc::new(handler);
        self.service
            .register_fenced_handler(endpoint_address, method, token, boxed)
    }

    pub async fn connect_unfenced(&self, address: &str) -> Result<Arc<TcpRpcGateway>> {
        self.service.connect::<TcpRpcGateway>(address).await
    }

    pub async fn connect_fenced(
        &self,
        address: &str,
        token: Vec<u8>,
    ) -> Result<Arc<FencedTcpRpcGateway>> {
        self.service
            .connect_fenced::<FencedTcpRpcGateway>(address, token)
            .await
    }

    pub async fn close(self) -> Result<()> {
        self.service.close().await
    }
}

//! TCP deployment uses one independent connection and credit window per
//! (partition, subpartition) pair. All socket I/O runs on the binding runtime.
use super::{GateRequest, Inbox, PartitionRequest, RemoteInputChannel, TcpPartitionServer};
use crate::checkpoint::prepare_replay;
use crate::pipeline::{network_error, Injector};
use crate::{
    CompressionConfig, CompressionStats, DefaultNetworkBufferPool, IndexedInputGate, InputChannel,
    InputChannelInfo, InputGateDeploymentDescriptor, LocalShuffleMaster, NetworkBufferPool,
    NetworkFaultInjector, PartitionDescriptor, PipelinedResultPartition, PipelinedSubpartition,
    ResultPartitionWriter, ShuffleDescriptor, ShuffleEnvironment, ShuffleMaster, SingleInputGate,
};
use async_trait::async_trait;
use flink_core::{
    Buffer, ExecutionAttemptID, IntermediateResultPartitionID, JobID, ResourceID, ResultPartitionID,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, Weak};
use tokio::net::ToSocketAddrs;
use tokio::runtime::Handle;

fn producer_address(descriptor: &ShuffleDescriptor) -> Result<SocketAddr> {
    descriptor
        .address
        .or_else(|| descriptor.producer.resource_id.parse().ok())
        .filter(|address| address.port() != 0)
        .ok_or_else(|| network_error("missing TCP producer address"))
}

/// Registers the address advertised by [TcpShuffleEnvironment::resource_id].
/// Deployments with opaque resource IDs can set [ShuffleDescriptor::address]
/// directly instead.
#[derive(Default)]
pub struct TcpShuffleMaster {
    jobs: LocalShuffleMaster,
}

impl TcpShuffleMaster {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl ShuffleMaster for TcpShuffleMaster {
    fn register_job(&self, job: JobID) -> Result<()> {
        self.jobs.register_job(job)
    }

    fn unregister_job(&self, job: JobID) {
        self.jobs.unregister_job(job);
    }

    async fn register_partition_with_producer(
        &self,
        job: JobID,
        partition: PartitionDescriptor,
        producer: ResourceID,
    ) -> Result<ShuffleDescriptor> {
        let mut descriptor = self
            .jobs
            .register_partition_with_producer(job, partition, producer)
            .await?;
        descriptor.address = Some(producer_address(&descriptor)?);
        Ok(descriptor)
    }

    fn release_partition_externally(&self, _: ShuffleDescriptor) -> Result<()> {
        // Pipelined partitions are owned by the producer environment.
        Ok(())
    }
}

/// A pipelined subpartition has one consumer. Its logical identity survives
/// changes to producer attempts, socket addresses and gate numbering.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TcpChannelId {
    pub partition_id: IntermediateResultPartitionID,
    pub subpartition_index: u32,
}

/// Detached, nonempty FIFOs on each side of the TCP shuffle. A loopback
/// connection can have both input and output state for the same channel.
#[derive(Clone, Default)]
pub struct TcpInflightBuffers {
    pub outputs: HashMap<TcpChannelId, Vec<Buffer>>,
    pub inputs: HashMap<TcpChannelId, Vec<Buffer>>,
}

#[derive(Default)]
struct Channels {
    outputs: HashMap<TcpChannelId, PipelinedSubpartition>,
    inputs: HashMap<TcpChannelId, Arc<Mutex<Inbox>>>,
}

/// A bound, running TCP shuffle environment. Keep the binding Tokio runtime
/// alive while using its writers and gates. Calling [ShuffleEnvironment::start]
/// again returns the actual listening port, including after binding port zero.
pub struct TcpShuffleEnvironment {
    server: TcpPartitionServer,
    inputs: Mutex<Vec<(TcpChannelId, Weak<Mutex<Inbox>>)>>,
    pool: DefaultNetworkBufferPool,
    initial_credit: i32,
    max_decompressed_size: usize,
    runtime: Handle,
    injector: Injector,
}

impl TcpShuffleEnvironment {
    /// Each output needs at least one segment. Each input channel reserves
    /// `initial_credit` segments, large enough for the producer's data buffers.
    pub async fn bind(
        address: impl ToSocketAddrs,
        total_segments: usize,
        segment_size: usize,
        initial_credit: i32,
    ) -> Result<Self> {
        Self::bind_with_compression(
            address,
            total_segments,
            segment_size,
            initial_credit,
            CompressionConfig::default(),
        )
        .await
    }

    /// Select an outgoing codec and limit decoded data on input gates.
    /// Only the wire representation changes. Queues, snapshots and credit
    /// windows still operate on the original uncompressed segments.
    pub async fn bind_with_compression(
        address: impl ToSocketAddrs,
        total_segments: usize,
        segment_size: usize,
        initial_credit: i32,
        config: CompressionConfig,
    ) -> Result<Self> {
        if initial_credit <= 0
            || initial_credit as usize > total_segments
            || segment_size > super::wire::MAX_BUFFER_SIZE
        {
            return Err(RhError::new(
                ErrorCode::Config,
                "invalid TCP shuffle window or segment size",
            ));
        }
        let pool = DefaultNetworkBufferPool::new(total_segments, segment_size)?;
        Ok(Self {
            server: TcpPartitionServer::bind_with_compression(address, config).await?,
            inputs: Mutex::default(),
            pool,
            initial_credit,
            max_decompressed_size: config.max_decompressed_size.min(segment_size),
            runtime: Handle::current(),
            injector: Injector::default(),
        })
    }

    /// Sender totals for completed TCP buffer responses. Includes the length
    /// prefix, response headers, compression metadata and all event bytes.
    pub fn compression_stats(&self) -> CompressionStats {
        self.server.compression_stats()
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.server.local_addr()
    }

    pub fn port(&self) -> u16 {
        self.server.port()
    }

    pub fn resource_id(&self) -> ResourceID {
        ResourceID::new(self.local_addr().to_string())
    }

    pub fn network_buffer_pool(&self) -> &DefaultNetworkBufferPool {
        &self.pool
    }

    // Resolve the deployment before copying data or waking any readers.
    // The environment must not keep a dropped gate or its leases alive.
    fn channels(&self) -> Result<Channels> {
        self.start()?;
        let mut channels = Channels::default();
        for output in self.server.partitions.lock().unwrap().values().flatten() {
            if output.is_released() {
                continue;
            }
            let id = TcpChannelId {
                partition_id: output.partition_id().partition_id,
                subpartition_index: output.index(),
            };
            if channels.outputs.insert(id, output.clone()).is_some() {
                return Err(network_error("ambiguous output subpartition"));
            }
        }
        for (id, weak) in self.inputs.lock().unwrap().iter() {
            if let Some(inbox) = weak.upgrade() {
                if inbox.lock().unwrap().released {
                    continue;
                }
                if channels.inputs.insert(*id, inbox).is_some() {
                    return Err(network_error("ambiguous input channel"));
                }
            }
        }
        Ok(channels)
    }

    /// Copy the queued data of deployed writers and remote input gates.
    /// Each FIFO is sampled under its own lock. Coordinate at the barrier
    /// for a checkpoint boundary across sockets.
    pub fn snapshot_inflight_buffers(&self) -> Result<TcpInflightBuffers> {
        let channels = self.channels()?;
        let mut snapshot = TcpInflightBuffers::default();
        for (id, output) in channels.outputs {
            let buffers = output.snapshot_inflight_buffers()?;
            if !buffers.is_empty() {
                snapshot.outputs.insert(id, buffers);
            }
        }
        for (id, input) in channels.inputs {
            let buffers = input.lock().unwrap().snapshot()?;
            if !buffers.is_empty() {
                snapshot.inputs.insert(id, buffers);
            }
        }
        Ok(snapshot)
    }

    /// Restore after deploying the writers and gates, ideally before
    /// requesting partitions. Validate all targets before publishing data.
    pub fn restore_inflight_buffers(&self, snapshot: &TcpInflightBuffers) -> Result<()> {
        let channels = self.channels()?;
        let mut inputs = Vec::new();
        let mut outputs = Vec::new();
        for (id, buffers) in &snapshot.inputs {
            let input = channels
                .inputs
                .get(id)
                .ok_or_else(|| network_error("missing input channel for recovery"))?;
            input.lock().unwrap().check()?;
            inputs.push((input, prepare_replay(buffers)?));
        }
        for (id, buffers) in &snapshot.outputs {
            let output = channels
                .outputs
                .get(id)
                .ok_or_else(|| network_error("missing output subpartition for recovery"))?;
            outputs.push((output, prepare_replay(buffers)?));
        }
        for (input, buffers) in inputs {
            Inbox::restore(input, buffers)?;
        }
        for (output, buffers) in outputs {
            output.prepend_data(buffers)?;
        }
        Ok(())
    }

    /// Also wait for the listener and socket workers to exit.
    pub async fn shutdown(&self) -> Result<()> {
        self.close()?;
        self.server.close().await
    }

    fn release(&self, ids: Option<&[ResultPartitionID]>) {
        let mut partitions = self.server.partitions.lock().unwrap();
        let removed: Vec<_> = match ids {
            Some(ids) => ids.iter().filter_map(|id| partitions.remove(id)).collect(),
            None => partitions.drain().map(|(_, outputs)| outputs).collect(),
        };
        drop(partitions);
        // Releasing an output can recycle buffers and wake the producer.
        for output in removed.into_iter().flatten() {
            output.release(None);
        }
    }
}

impl ShuffleEnvironment for TcpShuffleEnvironment {
    fn start(&self) -> Result<u16> {
        if *self.server.shutdown.borrow() {
            return Err(network_error("shuffle environment closed"));
        }
        Ok(self.port())
    }

    fn set_fault_injector(&mut self, injector: Option<Arc<dyn NetworkFaultInjector>>) {
        *self.injector.write().unwrap() = injector;
    }

    fn create_result_partition_writers(
        &self,
        owner: ExecutionAttemptID,
        partitions: &[ShuffleDescriptor],
    ) -> Result<Vec<Box<dyn ResultPartitionWriter>>> {
        self.start()?;
        let mut staged = HashMap::new();
        let mut writers: Vec<Box<dyn ResultPartitionWriter>> = Vec::new();
        for descriptor in partitions {
            let partition = &descriptor.partition;
            partition.validate_pipelined()?;
            let id = partition.partition_id;
            if id.producer_id != owner || staged.contains_key(&id) {
                return Err(network_error("wrong producer or duplicate partition"));
            }
            let writer = PipelinedResultPartition::for_network(
                id,
                partition.num_subpartitions,
                &self.pool,
                self.injector.clone(),
            )?;
            staged.insert(id, writer.outputs().to_vec());
            writers.push(Box::new(writer));
        }
        self.server.register_partitions(staged)?;
        Ok(writers)
    }

    fn create_input_gates(
        &self,
        _: ExecutionAttemptID,
        inputs: &[InputGateDeploymentDescriptor],
    ) -> Result<Vec<Box<dyn IndexedInputGate>>> {
        self.start()?;
        let mut gates: Vec<Box<dyn IndexedInputGate>> = Vec::new();
        let mut staged = Vec::new();
        let credit = self.initial_credit as usize;
        for (index, input) in inputs.iter().enumerate() {
            let gate_index = index as u32;
            let mut channels: Vec<Box<dyn InputChannel>> = Vec::new();
            for descriptor in &input.channels {
                input.validate_partition(&descriptor.partition)?;
                let address = producer_address(descriptor)?;
                for subpartition_index in input.consumed_subpartitions.clone() {
                    let pool = self.pool.create_buffer_pool(credit, credit)?;
                    pool.reserve_segments(credit)?;
                    let request = PartitionRequest {
                        partition_id: descriptor.partition.partition_id,
                        subpartition_index,
                        receiver_id: InputChannelInfo {
                            gate_index,
                            channel_index: channels.len() as u32,
                        },
                        credit: self.initial_credit,
                    };
                    let id = TcpChannelId {
                        partition_id: request.partition_id.partition_id,
                        subpartition_index,
                    };
                    let inbox = Arc::new(Mutex::new(Inbox::default()));
                    staged.push((id, Arc::downgrade(&inbox)));
                    channels.push(Box::new(RemoteInputChannel {
                        request,
                        pending: Some(GateRequest {
                            inbox,
                            address,
                            runtime: self.runtime.clone(),
                            shutdown: self.server.shutdown.clone(),
                            pool,
                            max_decompressed_size: self.max_decompressed_size,
                            injector: self.injector.clone(),
                        }),
                        connection: None,
                        checkpoint: None,
                    }));
                }
            }
            gates.push(Box::new(SingleInputGate::new(gate_index, channels)?));
        }
        let mut registered = self.inputs.lock().unwrap();
        registered.retain(|(_, inbox)| inbox.strong_count() != 0);
        registered.extend(staged);
        Ok(gates)
    }

    fn update_partition_info(
        &self,
        _: ExecutionAttemptID,
        descriptor: ShuffleDescriptor,
    ) -> Result<bool> {
        self.start()?;
        descriptor.partition.validate_pipelined()?;
        // TCP gates require a resolved producer at deployment time.
        Ok(false)
    }

    fn release_partitions_locally(&self, partitions: &[ResultPartitionID]) {
        self.release(Some(partitions));
    }

    fn close(&self) -> Result<()> {
        self.server.shutdown.send_replace(true);
        self.release(None);
        self.pool.destroy();
        Ok(())
    }
}

impl Drop for TcpShuffleEnvironment {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

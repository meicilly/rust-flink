//! Local deployment and late binding of pipelined subpartitions.
use crate::channel::Location;
use crate::pipeline::network_error;
use crate::wait::wake_all;
use crate::{
    IndexedInputGate, InputChannelInfo, InputGateDeploymentDescriptor, NetworkFaultInjector,
    PartitionDescriptor, PipelinedResultPartition, PipelinedSubpartition,
    PlaceholderUnknownInputChannel, ResultPartitionWriter, ShuffleDescriptor, ShuffleEnvironment,
    ShuffleMaster, SingleInputGate, UnknownInputChannel,
};
use async_trait::async_trait;
use flink_core::{ExecutionAttemptID, JobID, ResourceID, ResultPartitionID};
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, Weak};
use std::task::Waker;

#[derive(Default)]
pub struct LocalShuffleMaster {
    jobs: Mutex<HashSet<JobID>>,
}

impl LocalShuffleMaster {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl ShuffleMaster for LocalShuffleMaster {
    fn register_job(&self, job: JobID) -> Result<()> {
        self.jobs.lock().unwrap().insert(job);
        Ok(())
    }

    fn unregister_job(&self, job: JobID) {
        self.jobs.lock().unwrap().remove(&job);
    }

    async fn register_partition_with_producer(
        &self,
        job: JobID,
        partition: PartitionDescriptor,
        producer: ResourceID,
    ) -> Result<ShuffleDescriptor> {
        if !self.jobs.lock().unwrap().contains(&job) {
            return Err(network_error("unregistered shuffle job"));
        }
        partition.validate_pipelined()?;
        Ok(ShuffleDescriptor {
            partition,
            producer,
            address: None,
        })
    }

    // The local environment owns all resources, including queued buffers.
    fn release_partition_externally(&self, _: ShuffleDescriptor) -> Result<()> {
        Ok(())
    }
}

#[derive(Default)]
struct Registry {
    started: bool,
    closed: bool,
    partitions: HashMap<ResultPartitionID, Vec<PipelinedSubpartition>>,
    // Resolved and abandoned channels release their last strong reference.
    waiting: Vec<(ExecutionAttemptID, Weak<Mutex<Location>>)>,
}

impl Registry {
    fn check_running(&self) -> Result<()> {
        if self.closed || !self.started {
            return Err(network_error("shuffle environment is not running"));
        }
        Ok(())
    }

    fn visit_waiting(
        &mut self,
        mut visit: impl FnMut(ExecutionAttemptID, &mut Location),
    ) -> Vec<Waker> {
        let mut wakers = Vec::new();
        self.waiting.retain(|(consumer, weak)| {
            let Some(location) = weak.upgrade() else {
                return false;
            };
            let mut location = location.lock().unwrap();
            visit(*consumer, &mut location);
            if location.closed || location.output.is_some() {
                wakers.extend(location.reader.take());
                return false;
            }
            true
        });
        wakers
    }
}

/// A local environment has no listening socket. Each (producer, subpartition)
/// pair in the requested range is exposed as a separate input channel.
pub struct LocalShuffleEnvironment {
    buffer_size: usize,
    registry: Mutex<Registry>,
    injector: Option<Arc<dyn NetworkFaultInjector>>,
}

impl Default for LocalShuffleEnvironment {
    fn default() -> Self {
        Self::new(32 * 1024).unwrap()
    }
}

impl LocalShuffleEnvironment {
    pub fn new(buffer_size: usize) -> Result<Self> {
        if buffer_size == 0 {
            return Err(RhError::new(ErrorCode::Config, "empty shuffle buffer"));
        }
        Ok(Self {
            buffer_size,
            registry: Mutex::default(),
            injector: None,
        })
    }

    fn release(&self, ids: Option<&[ResultPartitionID]>) {
        let mut registry = self.registry.lock().unwrap();
        let mut removed = Vec::new();
        match ids {
            Some(ids) => {
                for id in ids {
                    if let Some(outputs) = registry.partitions.remove(id) {
                        removed.extend(outputs);
                    }
                }
            }
            None => {
                registry.closed = true;
                removed.extend(registry.partitions.drain().flat_map(|(_, outputs)| outputs));
            }
        }
        let wakers = registry.visit_waiting(|_, location| {
            if ids.is_none_or(|ids| ids.contains(&location.partition)) {
                location.closed = true;
            }
        });
        drop(registry);
        // Recyclers and wake callbacks may re-enter the environment.
        for output in removed {
            output.release(None);
        }
        wake_all(wakers);
    }
}

impl ShuffleEnvironment for LocalShuffleEnvironment {
    fn start(&self) -> Result<u16> {
        let mut registry = self.registry.lock().unwrap();
        if registry.closed {
            return Err(network_error("shuffle environment closed"));
        }
        registry.started = true;
        Ok(0)
    }

    fn set_fault_injector(&mut self, injector: Option<Arc<dyn NetworkFaultInjector>>) {
        self.injector = injector.clone();
        for outputs in self.registry.get_mut().unwrap().partitions.values() {
            // Outputs of one writer share the same injector with their views.
            *outputs[0].injector.write().unwrap() = injector.clone();
        }
    }

    fn create_result_partition_writers(
        &self,
        owner: ExecutionAttemptID,
        partitions: &[ShuffleDescriptor],
    ) -> Result<Vec<Box<dyn ResultPartitionWriter>>> {
        let mut registry = self.registry.lock().unwrap();
        registry.check_running()?;
        let mut staged = HashMap::new();
        let mut writers: Vec<Box<dyn ResultPartitionWriter>> = Vec::new();
        for descriptor in partitions {
            let partition = &descriptor.partition;
            let id = partition.partition_id;
            partition.validate_pipelined()?;
            if id.producer_id != owner
                || registry.partitions.contains_key(&id)
                || staged.contains_key(&id)
            {
                return Err(network_error("wrong producer or duplicate partition"));
            }
            let mut writer =
                PipelinedResultPartition::new(id, partition.num_subpartitions, self.buffer_size)?;
            writer.set_fault_injector(self.injector.clone());
            staged.insert(id, writer.outputs().to_vec());
            writers.push(Box::new(writer));
        }
        let wakers = registry.visit_waiting(|_, location| {
            if let Some(outputs) = staged.get(&location.partition) {
                location.output = outputs.get(location.index as usize).cloned();
                location.closed = location.output.is_none();
            }
        });
        registry.partitions.extend(staged);
        drop(registry);
        wake_all(wakers);
        Ok(writers)
    }

    fn create_input_gates(
        &self,
        owner: ExecutionAttemptID,
        inputs: &[InputGateDeploymentDescriptor],
    ) -> Result<Vec<Box<dyn IndexedInputGate>>> {
        let mut registry = self.registry.lock().unwrap();
        registry.check_running()?;
        let mut gates: Vec<Box<dyn IndexedInputGate>> = Vec::new();
        for (gate_index, input) in inputs.iter().enumerate() {
            let gate_index = gate_index as u32;
            let mut channels = Vec::new();
            for descriptor in &input.channels {
                let partition = &descriptor.partition;
                let id = partition.partition_id;
                input.validate_partition(partition)?;
                for index in input.consumed_subpartitions.clone() {
                    let output = match registry.partitions.get(&id) {
                        Some(outputs) => Some(
                            outputs
                                .get(index as usize)
                                .ok_or_else(|| network_error("unknown subpartition"))?
                                .clone(),
                        ),
                        None => None,
                    };
                    let waiting = output.is_none();
                    let location = Arc::new(Mutex::new(Location {
                        partition: id,
                        index,
                        output,
                        closed: false,
                        reader: None,
                    }));
                    if waiting {
                        registry.waiting.push((owner, Arc::downgrade(&location)));
                    }
                    let info = InputChannelInfo {
                        gate_index,
                        channel_index: channels.len() as u32,
                    };
                    let placeholder = PlaceholderUnknownInputChannel::deferred(info, location);
                    channels.push(Box::new(placeholder).into_local(id)?);
                }
            }
            gates.push(Box::new(SingleInputGate::new(gate_index, channels)?));
        }
        Ok(gates)
    }

    fn update_partition_info(
        &self,
        consumer: ExecutionAttemptID,
        partition: ShuffleDescriptor,
    ) -> Result<bool> {
        let mut registry = self.registry.lock().unwrap();
        registry.check_running()?;
        partition.partition.validate_pipelined()?;
        let id = partition.partition.partition_id;
        let outputs = registry.partitions.get(&id).cloned();
        let mut updated = false;
        let wakers = registry.visit_waiting(|owner, location| {
            if consumer == owner && location.partition.partition_id == id.partition_id {
                updated = true;
                location.partition = id;
                location.output = outputs
                    .as_ref()
                    .and_then(|v| v.get(location.index as usize).cloned());
                location.closed = location.index >= partition.partition.num_subpartitions
                    || (outputs.is_some() && location.output.is_none());
            }
        });
        drop(registry);
        wake_all(wakers);
        Ok(updated)
    }

    fn release_partitions_locally(&self, partitions: &[ResultPartitionID]) {
        self.release(Some(partitions));
    }

    fn close(&self) -> Result<()> {
        self.release(None);
        Ok(())
    }
}

impl Drop for LocalShuffleEnvironment {
    fn drop(&mut self) {
        self.release(None);
    }
}

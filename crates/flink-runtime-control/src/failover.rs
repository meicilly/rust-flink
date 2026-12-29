use crate::{
    ExecutionState, FailoverStrategy, PipelinedRegionFailoverStrategy, SchedulingTopology,
};
use flink_core::{ExecutionVertexID, IntermediateResultPartitionID};
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::{HashSet, VecDeque};

/// A failure invalidates the region and its consumers. A materialized upstream
/// partition only needs recomputing if it was lost or is otherwise unavailable.
pub struct RestartPipelinedRegionFailoverStrategy<'a> {
    topology: &'a dyn SchedulingTopology,
    unavailable: HashSet<IntermediateResultPartitionID>,
}

impl<'a> RestartPipelinedRegionFailoverStrategy<'a> {
    pub fn new(topology: &'a dyn SchedulingTopology) -> Self {
        Self {
            topology,
            unavailable: HashSet::new(),
        }
    }
    pub fn mark_partition_unavailable(&mut self, id: IntermediateResultPartitionID) {
        self.unavailable.insert(id);
    }
    pub fn mark_partition_available(&mut self, id: IntermediateResultPartitionID) {
        self.unavailable.remove(&id);
    }
}

impl PipelinedRegionFailoverStrategy for RestartPipelinedRegionFailoverStrategy<'_> {
    fn topology(&self) -> &dyn SchedulingTopology {
        self.topology
    }
    fn is_partition_available(&self, id: IntermediateResultPartitionID) -> bool {
        self.topology
            .result_partition(id)
            .is_some_and(|p| p.partition_type.is_reconsumable())
            && !self.unavailable.contains(&id)
    }
}

impl FailoverStrategy for RestartPipelinedRegionFailoverStrategy<'_> {
    fn tasks_needing_restart(
        &self,
        failed: ExecutionVertexID,
        _: &RhError,
    ) -> Result<HashSet<ExecutionVertexID>> {
        let missing = || {
            RhError::new(
                ErrorCode::State,
                "missing vertex or partition in failover topology",
            )
        };
        let mut visit = VecDeque::from([failed]);
        let mut seen: HashSet<ExecutionVertexID> = HashSet::new();
        let mut restart = HashSet::new();
        while let Some(id) = visit.pop_front() {
            if seen.contains(&id) {
                continue;
            }
            let region = self.topology.pipelined_region_of(id).ok_or_else(missing)?;
            seen.extend(region.iter().copied());
            for &member in region {
                let vertex = self.topology.vertex(member).ok_or_else(missing)?;
                if vertex.state != ExecutionState::Created {
                    restart.insert(member);
                }
                for &part in &vertex.consumed {
                    if !self.is_partition_available(part) {
                        visit.push_back(
                            self.topology
                                .result_partition(part)
                                .ok_or_else(missing)?
                                .producer,
                        );
                    }
                }
                for &part in &vertex.produced {
                    visit.extend(
                        &self
                            .topology
                            .result_partition(part)
                            .ok_or_else(missing)?
                            .consumers,
                    );
                }
            }
        }
        Ok(restart)
    }
}

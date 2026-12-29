//! Expansion of a logical job into the current execution attempts and their
//! scheduling topology. Partition identity is independent of attempt number.
use crate::{
    CheckpointCoordinator, DistributionPattern, ExecutionGraph, ExecutionState, JobGraph,
    JobStatus, JobVertex, SchedulingExecutionVertex, SchedulingResultPartition, SchedulingTopology,
};
use flink_core::{
    AttemptNumber, ExecutionAttemptID, ExecutionGraphID, ExecutionVertexID, IntermediateDataSetID,
    IntermediateResultPartitionID, JobID, JobVertexID, KeyGroupRange,
    KeyGroupRangeAssignment as Groups, SubtaskIndex,
};
pub use flink_network::ResultPartitionType;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    ops::Range,
};

pub(crate) fn config(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

impl JobGraph {
    /// Stable Kahn traversal, retaining insertion order among ready vertices.
    pub fn topologically_sorted_vertices(&self) -> Result<Vec<&JobVertex>> {
        let mut producers = HashMap::new();
        let mut ids = HashSet::new();
        let mut consumers = vec![Vec::new(); self.vertices.len()];
        let mut remaining = Vec::new();
        let mut ready = VecDeque::new();
        for (index, vertex) in self.vertices.iter().enumerate() {
            if !ids.insert(vertex.id) {
                return Err(config("duplicate job vertex"));
            }
            for result in &vertex.results {
                if result.producer != vertex.id || producers.insert(result.id, index).is_some() {
                    return Err(config("invalid or duplicate intermediate data set"));
                }
            }
            remaining.push(vertex.inputs.len());
            if vertex.inputs.is_empty() {
                ready.push_back(index);
            }
        }
        for (index, vertex) in self.vertices.iter().enumerate() {
            for edge in &vertex.inputs {
                let producer = *producers
                    .get(&edge.source)
                    .ok_or_else(|| config("unknown input data set"))?;
                if edge.target != vertex.id
                    || (edge.is_broadcast
                        && edge.distribution_pattern != DistributionPattern::AllToAll)
                    || (edge.is_forward
                        && (edge.distribution_pattern != DistributionPattern::Pointwise
                            || self.vertices[producer].parallelism != vertex.parallelism))
                {
                    return Err(config("inconsistent job edge or forward parallelism"));
                }
                consumers[producer].push(index);
            }
        }
        let mut sorted = Vec::with_capacity(self.vertices.len());
        while let Some(index) = ready.pop_front() {
            sorted.push(&self.vertices[index]);
            for &child in &consumers[index] {
                remaining[child] -= 1;
                if remaining[child] == 0 {
                    ready.push_back(child);
                }
            }
        }
        if sorted.len() != self.vertices.len() {
            return Err(config("cycle in job graph"));
        }
        Ok(sorted)
    }
}

/// VertexInputInfoComputationUtils. On scale-out, target i reads partition
/// floor(i * upstream / downstream). On scale-in it reads a contiguous range.
pub(crate) fn input_partitions(
    pattern: DistributionPattern,
    upstream: u32,
    downstream: u32,
    i: u32,
) -> Range<u32> {
    match pattern {
        DistributionPattern::AllToAll => 0..upstream,
        DistributionPattern::Pointwise => {
            let first = i * upstream / downstream;
            let end = if upstream < downstream {
                first + 1
            } else {
                (i + 1) * upstream / downstream
            };
            first..end
        }
    }
}

#[derive(Debug)]
pub struct ExecutionJobVertex {
    pub job_vertex: JobVertex,
    pub max_parallelism: i32,
    pub task_vertices: Vec<ExecutionVertexID>,
}

#[derive(Debug)]
pub struct ExecutionVertex {
    pub attempt_id: ExecutionAttemptID,
    pub key_group_range: KeyGroupRange,
    /// State transitions for the current attempt, beginning at CREATED.
    pub state_history: Vec<ExecutionState>,
}
impl ExecutionVertex {
    pub fn id(&self) -> ExecutionVertexID {
        self.attempt_id.execution_vertex_id
    }
    pub fn state(&self) -> ExecutionState {
        *self.state_history.last().expect("initial state")
    }
}

#[derive(Debug)]
pub struct IntermediateResult {
    pub id: IntermediateDataSetID,
    pub producer: JobVertexID,
    pub result_type: ResultPartitionType,
    pub partitions: Vec<IntermediateResultPartitionID>,
}

pub type IntermediateResultPartition = SchedulingResultPartition;

#[derive(Default)]
struct Topology {
    jobs: Vec<ExecutionJobVertex>,
    job_indices: HashMap<JobVertexID, usize>,
    tasks: Vec<ExecutionVertex>,
    vertices: Vec<SchedulingExecutionVertex>,
    indices: HashMap<ExecutionVertexID, usize>,
    results: HashMap<IntermediateDataSetID, IntermediateResult>,
    partitions: HashMap<IntermediateResultPartitionID, IntermediateResultPartition>,
    regions: Vec<HashSet<ExecutionVertexID>>,
    region_of: HashMap<ExecutionVertexID, usize>,
}

impl Topology {
    fn expand(&mut self, graph_id: ExecutionGraphID, job: &JobVertex) -> Result<()> {
        let p = job.parallelism as i32;
        Groups::check_parallelism_preconditions(p)?;
        let max = match job.max_parallelism {
            Some(max) => max as i32,
            None => Groups::compute_default_max_parallelism(p)?,
        };
        let mut task_vertices = Vec::with_capacity(p as usize);
        for i in 0..job.parallelism {
            let id = ExecutionVertexID {
                job_vertex_id: job.id,
                subtask_index: SubtaskIndex(i),
            };
            let key_group_range =
                Groups::compute_key_group_range_for_operator_index(max, p, i as i32)?;
            let attempt_id = ExecutionAttemptID {
                execution_graph_id: graph_id,
                execution_vertex_id: id,
                attempt_number: AttemptNumber(0),
            };
            self.indices.insert(id, self.tasks.len());
            self.tasks.push(ExecutionVertex {
                attempt_id,
                key_group_range,
                state_history: vec![ExecutionState::Created],
            });
            task_vertices.push(id);
            let mut consumed = Vec::new();
            for edge in &job.inputs {
                let result = &self.results[&edge.source];
                let range = input_partitions(
                    edge.distribution_pattern,
                    result.partitions.len() as u32,
                    job.parallelism,
                    i,
                );
                for n in range {
                    let partition = result.partitions[n as usize];
                    self.partitions
                        .get_mut(&partition)
                        .unwrap()
                        .consumers
                        .push(id);
                    consumed.push(partition);
                }
            }
            let mut produced = Vec::new();
            for result in &job.results {
                let partition = IntermediateResultPartitionID {
                    intermediate_data_set_id: result.id,
                    partition_number: i,
                };
                self.partitions.insert(
                    partition,
                    SchedulingResultPartition {
                        id: partition,
                        partition_type: result.result_type,
                        producer: id,
                        consumers: Vec::new(),
                    },
                );
                self.results
                    .entry(result.id)
                    .or_insert_with(|| IntermediateResult {
                        id: result.id,
                        producer: job.id,
                        result_type: result.result_type,
                        partitions: Vec::with_capacity(p as usize),
                    })
                    .partitions
                    .push(partition);
                produced.push(partition);
            }
            self.vertices.push(SchedulingExecutionVertex {
                id,
                state: ExecutionState::Created,
                consumed,
                produced,
            });
        }
        self.job_indices.insert(job.id, self.jobs.len());
        self.jobs.push(ExecutionJobVertex {
            job_vertex: job.clone(),
            max_parallelism: max,
            task_vertices,
        });
        Ok(())
    }

    fn set_state(&mut self, index: usize, state: ExecutionState) {
        self.vertices[index].state = state;
        self.tasks[index].state_history.push(state);
    }

    fn cancel_active(&mut self) {
        for index in 0..self.tasks.len() {
            let state = self.vertices[index].state;
            if !state.is_terminal() {
                if state != ExecutionState::Canceling {
                    self.set_state(index, ExecutionState::Canceling);
                }
                self.set_state(index, ExecutionState::Canceled);
            }
        }
    }

    /// A pipelined edge is bidirectional for region membership. Blocking
    /// edges are directed, so SCCs also merge cycles between raw regions.
    /// Both passes are iterative to handle long operator chains.
    fn compute_regions(&mut self) {
        let mut forward = vec![vec![]; self.tasks.len()];
        let mut reverse = vec![vec![]; self.tasks.len()];
        for partition in self.partitions.values() {
            let from = self.indices[&partition.producer];
            for consumer in &partition.consumers {
                let to = self.indices[consumer];
                forward[from].push(to);
                reverse[to].push(from);
                if partition.partition_type.must_be_pipelined_consumed() {
                    forward[to].push(from);
                    reverse[from].push(to);
                }
            }
        }
        let mut seen = vec![false; self.tasks.len()];
        let mut order = Vec::new();
        for root in 0..seen.len() {
            if seen[root] {
                continue;
            }
            let mut stack = vec![(root, false)];
            while let Some((i, done)) = stack.pop() {
                if done {
                    order.push(i);
                } else if !seen[i] {
                    seen[i] = true;
                    stack.push((i, true));
                    stack.extend(forward[i].iter().map(|&j| (j, false)));
                }
            }
        }
        for root in order.into_iter().rev() {
            if !seen[root] {
                continue;
            }
            let mut stack = vec![root];
            let mut region = HashSet::new();
            while let Some(i) = stack.pop() {
                if !seen[i] {
                    continue;
                }
                seen[i] = false;
                let id = self.vertices[i].id;
                self.region_of.insert(id, self.regions.len());
                region.insert(id);
                stack.extend(&reverse[i]);
            }
            self.regions.push(region);
        }
    }
}

pub struct DefaultExecutionGraphBuilder;
impl DefaultExecutionGraphBuilder {
    pub fn build(job: &JobGraph) -> Result<DefaultExecutionGraph> {
        if job.vertices.is_empty() {
            return Err(config("empty job graph"));
        }
        let mut graph = DefaultExecutionGraph::new(job.job_id, job.job_name.clone());
        graph.attach_job_graph(&job.vertices)?;
        Ok(graph)
    }
}

pub struct DefaultExecutionGraph {
    job_id: JobID,
    graph_id: ExecutionGraphID,
    pub job_name: String,
    topology: Topology,
    history: Vec<JobStatus>,
    failure: Option<(RhError, i64)>,
    finished: usize,
}

impl DefaultExecutionGraph {
    pub fn new(job_id: JobID, job_name: impl Into<String>) -> Self {
        Self {
            job_id,
            graph_id: ExecutionGraphID::new(),
            job_name: job_name.into(),
            topology: Topology::default(),
            history: vec![JobStatus::Initializing],
            failure: None,
            finished: 0,
        }
    }
    pub fn job_vertices(&self) -> &[ExecutionJobVertex] {
        &self.topology.jobs
    }
    pub fn job_vertex(&self, id: JobVertexID) -> Option<&ExecutionJobVertex> {
        self.topology
            .job_indices
            .get(&id)
            .map(|&i| &self.topology.jobs[i])
    }
    pub fn execution_vertices(&self) -> &[ExecutionVertex] {
        &self.topology.tasks
    }
    pub fn execution_vertex(&self, id: ExecutionVertexID) -> Option<&ExecutionVertex> {
        self.topology
            .indices
            .get(&id)
            .map(|&i| &self.topology.tasks[i])
    }
    pub fn intermediate_result(&self, id: IntermediateDataSetID) -> Option<&IntermediateResult> {
        self.topology.results.get(&id)
    }
    pub fn pipelined_regions(&self) -> &[HashSet<ExecutionVertexID>] {
        &self.topology.regions
    }
    pub fn status_history(&self) -> &[JobStatus] {
        &self.history
    }
    pub fn failure(&self) -> Option<&(RhError, i64)> {
        self.failure.as_ref()
    }

    fn transition(&mut self, next: JobStatus) -> Result<()> {
        if !self.status().can_transition_to(next) {
            return Err(RhError::new(
                ErrorCode::State,
                format!("invalid job transition {:?} -> {next:?}", self.status()),
            ));
        }
        self.history.push(next);
        Ok(())
    }

    pub fn begin_reconciliation(&mut self) -> Result<()> {
        self.transition(JobStatus::Reconciling)?;
        for i in 0..self.topology.tasks.len() {
            self.topology.set_state(i, ExecutionState::Reconciling);
        }
        Ok(())
    }

    /// A distributed cancellation can be retried until workers and the
    /// ResourceManager have acknowledged all outstanding assignments.
    pub(crate) fn begin_cancellation(&mut self) -> Result<()> {
        if self.status() != JobStatus::Cancelling {
            self.transition(JobStatus::Cancelling)?;
            for i in 0..self.topology.tasks.len() {
                let state = self.topology.vertices[i].state;
                if !state.is_terminal() && state != ExecutionState::Canceling {
                    self.topology.set_state(i, ExecutionState::Canceling);
                }
            }
        }
        Ok(())
    }

    /// Reset all attempts together. Old task reports are fenced by attempt ID.
    pub fn restart(&mut self) -> Result<()> {
        self.restart_matching(|_| true)
    }

    /// Keep the attempts, state histories and finish votes of unaffected regions.
    pub(crate) fn restart_matching(
        &mut self,
        affected: impl Fn(ExecutionVertexID) -> bool,
    ) -> Result<()> {
        if self
            .topology
            .tasks
            .iter()
            .any(|v| affected(v.id()) && v.attempt_id.attempt_number.0 == u32::MAX)
        {
            return Err(RhError::new(ErrorCode::State, "attempt number overflow"));
        }
        self.transition(JobStatus::Restarting)?;
        for (task, vertex) in self
            .topology
            .tasks
            .iter_mut()
            .zip(&mut self.topology.vertices)
        {
            if !affected(task.id()) {
                continue;
            }
            if task.state() == ExecutionState::Finished {
                self.finished -= 1;
            }
            task.attempt_id.attempt_number.0 += 1;
            task.state_history = vec![ExecutionState::Created];
            vertex.state = ExecutionState::Created;
        }
        self.transition(JobStatus::Created)
    }
}

impl SchedulingTopology for DefaultExecutionGraph {
    fn vertices(&self) -> &[SchedulingExecutionVertex] {
        &self.topology.vertices
    }
    fn vertex(&self, id: ExecutionVertexID) -> Option<&SchedulingExecutionVertex> {
        self.topology
            .indices
            .get(&id)
            .map(|&i| &self.topology.vertices[i])
    }
    fn result_partition(
        &self,
        id: IntermediateResultPartitionID,
    ) -> Option<&SchedulingResultPartition> {
        self.topology.partitions.get(&id)
    }
    fn pipelined_region_of(&self, id: ExecutionVertexID) -> Option<&HashSet<ExecutionVertexID>> {
        self.topology
            .region_of
            .get(&id)
            .map(|&i| &self.topology.regions[i])
    }
}

impl ExecutionGraph for DefaultExecutionGraph {
    fn job_id(&self) -> JobID {
        self.job_id
    }
    fn execution_graph_id(&self) -> ExecutionGraphID {
        self.graph_id
    }
    fn scheduling_topology(&self) -> &dyn SchedulingTopology {
        self
    }
    fn checkpoint_coordinator(&self) -> Option<&dyn CheckpointCoordinator> {
        None
    }
    fn status(&self) -> JobStatus {
        *self.history.last().expect("initial job status")
    }
    fn attach_job_graph(&mut self, vertices: &[JobVertex]) -> Result<()> {
        if !matches!(self.status(), JobStatus::Initializing | JobStatus::Created)
            || self.history.contains(&JobStatus::Running)
        {
            return Err(RhError::new(
                ErrorCode::State,
                "cannot attach vertices after scheduling",
            ));
        }
        let job = JobGraph {
            job_id: self.job_id,
            job_name: self.job_name.clone(),
            vertices: self
                .topology
                .jobs
                .iter()
                .map(|j| &j.job_vertex)
                .chain(vertices)
                .cloned()
                .collect(),
        };
        if job.vertices.is_empty() {
            return Err(config("empty job graph"));
        }
        // Build off to the side so invalid additions cannot partially mutate a graph.
        let mut topology = Topology::default();
        for vertex in job.topologically_sorted_vertices()? {
            topology.expand(self.graph_id, vertex)?;
        }
        topology.compute_regions();
        self.topology = topology;
        if self.status() == JobStatus::Initializing {
            self.transition(JobStatus::Created)?;
        }
        Ok(())
    }

    fn transition_to_running(&mut self) -> Result<()> {
        self.transition(JobStatus::Running)?;
        if self.finished == self.topology.tasks.len() {
            self.transition(JobStatus::Finished)?;
        }
        Ok(())
    }

    fn update_state(&mut self, attempt: ExecutionAttemptID, next: ExecutionState) -> Result<bool> {
        let Some(&i) = self.topology.indices.get(&attempt.execution_vertex_id) else {
            return Ok(false);
        };
        let task = &self.topology.tasks[i];
        let current = task.state();
        if task.attempt_id != attempt
            || current == next
            || current.is_terminal()
            || self.status().is_terminal()
        {
            return Ok(false);
        }
        if !matches!(
            self.status(),
            JobStatus::Running
                | JobStatus::Reconciling
                | JobStatus::Failing
                | JobStatus::Cancelling
        ) || !current.can_transition_to(next)
        {
            return Err(RhError::new(
                ErrorCode::State,
                format!(
                    "invalid task transition {current:?} -> {next:?} in {:?}",
                    self.status()
                ),
            ));
        }
        self.topology.set_state(i, next);
        if next == ExecutionState::Finished {
            self.finished += 1;
            if self.finished == self.topology.tasks.len() && self.status() == JobStatus::Running {
                self.transition(JobStatus::Finished)?;
            }
        } else if next == ExecutionState::Failed
            && matches!(self.status(), JobStatus::Running | JobStatus::Reconciling)
        {
            self.transition(JobStatus::Failing)?;
        }
        Ok(true)
    }

    fn cancel(&mut self) {
        if self.status().is_terminal() {
            return;
        }
        if self.status() != JobStatus::Cancelling {
            self.history.push(JobStatus::Cancelling);
        }
        self.topology.cancel_active();
        self.history.push(JobStatus::Canceled);
    }
    fn suspend(&mut self, cause: RhError) {
        if self.status().is_terminal() {
            return;
        }
        self.failure = Some((cause, 0));
        self.topology.cancel_active();
        self.history.push(JobStatus::Suspended);
    }
    fn fail_job(&mut self, cause: RhError, timestamp: i64) {
        if self.status().is_terminal() {
            return;
        }
        self.failure = Some((cause, timestamp));
        if self.status() != JobStatus::Failing {
            self.history.push(JobStatus::Failing);
        }
        self.topology.cancel_active();
        self.history.push(JobStatus::Failed);
    }
}

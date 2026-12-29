use crate::*;
use flink_core::{IntermediateDataSetID, JobID, JobVertexID, OperatorID};

mod blob;
mod checkpoint;
mod distributed;
mod execution_graph;
mod heartbeat;
mod local;

fn vertex(name: &str, parallelism: u32) -> JobVertex {
    JobVertex {
        id: JobVertexID::new(),
        name: name.into(),
        operator_ids: vec![OperatorID::new()],
        metadata: Default::default(),
        parallelism,
        max_parallelism: Some(16),
        inputs: Vec::new(),
        results: Vec::new(),
    }
}

fn connect(
    from: &mut JobVertex,
    to: &mut JobVertex,
    pattern: DistributionPattern,
    result_type: ResultPartitionType,
) -> IntermediateDataSetID {
    let id = IntermediateDataSetID::new();
    from.results.push(IntermediateDataSet {
        id,
        producer: from.id,
        result_type,
    });
    to.inputs.push(JobEdge {
        output_tag: None,
        source: id,
        target: to.id,
        distribution_pattern: pattern,
        is_broadcast: false,
        is_forward: pattern == DistributionPattern::Pointwise && from.parallelism == to.parallelism,
        type_number: 0,
    });
    id
}

fn job(vertices: Vec<JobVertex>) -> JobGraph {
    JobGraph {
        job_id: JobID::new(),
        job_name: "test job".into(),
        vertices,
    }
}

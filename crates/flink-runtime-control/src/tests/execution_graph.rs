use super::{connect, job, vertex};
use crate::{
    DefaultExecutionGraph, DefaultExecutionGraphBuilder, DistributionPattern::*, ExecutionGraph,
    ExecutionState as Task, FailoverStrategy, JobStatus as Job, PipelinedRegionFailoverStrategy,
    RestartPipelinedRegionFailoverStrategy, ResultPartitionType::*, SchedulingTopology,
};
use flink_core::{AttemptNumber, ExecutionGraphID, ExecutionVertexID, KeyGroupRange, SubtaskIndex};
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::HashSet;

fn failure() -> RhError {
    RhError::new(ErrorCode::State, "lost task")
}

#[test]
fn expansion_assigns_attempts_key_groups_and_all_to_all_partitions() -> Result<()> {
    let mut source = vertex("source", 2);
    source.max_parallelism = None;
    let mut map = vertex("map", 3);
    map.max_parallelism = Some(10);
    let data = connect(&mut source, &mut map, AllToAll, PipelinedBounded);
    let (source_id, map_id) = (source.id, map.id);
    let job = job(vec![map, source]);
    let graph = DefaultExecutionGraphBuilder::build(&job)?;
    assert_eq!(graph.job_id(), job.job_id);
    assert_eq!(graph.vertices().len(), 5);
    assert_eq!(graph.job_vertices()[0].job_vertex.id, source_id);
    let source = graph.job_vertex(source_id).unwrap();
    let map = graph.job_vertex(map_id).unwrap();
    assert_eq!(source.max_parallelism, 128);
    assert_eq!(map.max_parallelism, 10);
    assert_eq!(source.task_vertices.len(), 2);
    assert_eq!(map.task_vertices.len(), 3);

    let result = graph.intermediate_result(data).unwrap();
    assert_eq!(result.producer, source_id);
    assert_eq!(result.result_type, PipelinedBounded);
    assert_eq!(result.partitions.len(), 2);
    for (i, &id) in result.partitions.iter().enumerate() {
        assert_eq!(id.intermediate_data_set_id, data);
        assert_eq!(id.partition_number, i as u32);
        let partition = graph.result_partition(id).unwrap();
        assert_eq!(partition.id, id);
        assert_eq!(partition.producer, source.task_vertices[i]);
        assert_eq!(partition.partition_type, PipelinedBounded);
        assert_eq!(partition.consumers, map.task_vertices);
        let producer = graph.vertex(partition.producer).unwrap();
        assert!(producer.consumed.is_empty());
        assert_eq!(producer.produced, [id]);
    }
    for (i, (start, end)) in [(0, 3), (4, 6), (7, 9)].into_iter().enumerate() {
        let id = ExecutionVertexID {
            job_vertex_id: map_id,
            subtask_index: SubtaskIndex(i as u32),
        };
        assert_eq!(map.task_vertices[i], id);
        let task = graph.execution_vertex(id).unwrap();
        assert_eq!(task.id(), id);
        assert_eq!(
            task.attempt_id.execution_graph_id,
            graph.execution_graph_id()
        );
        assert_eq!(task.attempt_id.attempt_number, AttemptNumber(0));
        assert_eq!(task.key_group_range, KeyGroupRange::new(start, end)?);
        assert_eq!(task.state_history, [Task::Created]);
        let consumer = graph.vertex(id).unwrap();
        assert_eq!(consumer.consumed, result.partitions);
        assert!(consumer.produced.is_empty());
    }
    assert_eq!(graph.pipelined_regions().len(), 1);
    assert_eq!(graph.pipelined_regions()[0].len(), 5);
    Ok(())
}

#[test]
fn pointwise_expansion_preserves_both_sides_of_uneven_rescaling() -> Result<()> {
    for (up, down, inputs) in [
        (3, 3, vec![vec![0], vec![1], vec![2]]),
        (2, 5, vec![vec![0], vec![0], vec![0], vec![1], vec![1]]),
        (5, 2, vec![vec![0, 1], vec![2, 3, 4]]),
    ] {
        let mut source = vertex("source", up);
        let mut sink = vertex("sink", down);
        let data = connect(&mut source, &mut sink, Pointwise, Blocking);
        let graph = DefaultExecutionGraphBuilder::build(&job(vec![source, sink]))?;
        let partitions = &graph.intermediate_result(data).unwrap().partitions;
        let targets = &graph.job_vertices()[1].task_vertices;
        for (&id, expected) in targets.iter().zip(&inputs) {
            let consumed = &graph.vertex(id).unwrap().consumed;
            assert_eq!(
                consumed,
                &expected.iter().map(|&n| partitions[n]).collect::<Vec<_>>()
            );
        }
        for (n, &partition) in partitions.iter().enumerate() {
            let consumers: Vec<_> = targets
                .iter()
                .zip(&inputs)
                .filter_map(|(&id, indexes)| indexes.contains(&n).then_some(id))
                .collect();
            assert_eq!(
                graph.result_partition(partition).unwrap().consumers,
                consumers
            );
        }
    }
    Ok(())
}

#[test]
fn rejects_invalid_edges_cycles_and_parallelism_without_partial_attachment() -> Result<()> {
    let mut a = vertex("a", 2);
    let mut b = vertex("b", 1);
    connect(&mut a, &mut b, Pointwise, Pipelined);
    let mut graph = DefaultExecutionGraphBuilder::build(&job(vec![a.clone()]))?;
    b.inputs[0].is_forward = true;
    assert!(graph.attach_job_graph(&[b.clone()]).is_err());
    b.inputs[0].is_forward = false;
    b.inputs[0].is_broadcast = true;
    assert!(graph.attach_job_graph(&[b.clone()]).is_err());
    b.inputs[0].is_broadcast = false;
    assert!(graph.attach_job_graph(&[a.clone()]).is_err());
    assert_eq!(graph.vertices().len(), 2);
    assert_eq!(graph.status(), Job::Created);
    assert!(DefaultExecutionGraphBuilder::build(&job(vec![b.clone()])).is_err());
    connect(&mut b, &mut a, AllToAll, Blocking);
    assert!(DefaultExecutionGraphBuilder::build(&job(vec![a, b])).is_err());
    for p in [0, 17] {
        assert!(DefaultExecutionGraphBuilder::build(&job(vec![vertex("invalid", p)])).is_err());
    }
    Ok(())
}

fn two_tasks() -> Result<DefaultExecutionGraph> {
    DefaultExecutionGraphBuilder::build(&job(vec![vertex("source", 2)]))
}

#[test]
fn job_finishes_only_after_all_current_attempts_finish() -> Result<()> {
    let mut graph = two_tasks()?;
    let first = graph.execution_vertices()[0].attempt_id;
    let second = graph.execution_vertices()[1].attempt_id;
    assert!(graph.update_state(first, Task::Scheduled).is_err());
    graph.transition_to_running()?;
    assert!(graph.transition_to_running().is_err());
    assert!(graph.attach_job_graph(&[vertex("late", 1)]).is_err());
    assert!(graph.update_state(first, Task::Running).is_err());
    let foreign = flink_core::ExecutionAttemptID {
        execution_graph_id: ExecutionGraphID::new(),
        ..first
    };
    assert!(!graph.update_state(foreign, Task::Scheduled)?);
    for attempt in [first, second] {
        assert_eq!(graph.status(), Job::Running);
        for state in [
            Task::Scheduled,
            Task::Deploying,
            Task::Initializing,
            Task::Running,
            Task::Finished,
        ] {
            assert!(graph.update_state(attempt, state)?);
            assert!(!graph.update_state(attempt, state)?);
            assert_eq!(
                graph.vertex(attempt.execution_vertex_id).unwrap().state,
                state
            );
            assert_eq!(
                graph
                    .execution_vertex(attempt.execution_vertex_id)
                    .unwrap()
                    .state(),
                state
            );
        }
        assert!(!graph.update_state(attempt, Task::Failed)?);
    }
    graph.cancel();
    graph.fail_job(failure(), 99);
    assert!(graph.failure().is_none());
    assert_eq!(
        graph.status_history(),
        [Job::Initializing, Job::Created, Job::Running, Job::Finished]
    );
    assert!(graph.status().is_globally_terminal());
    assert!(graph.restart().is_err());
    Ok(())
}

#[test]
fn reconciliation_failure_and_restart_fence_old_attempts() -> Result<()> {
    let mut graph = two_tasks()?;
    let old = graph.execution_vertices()[0].attempt_id;
    let other = graph.execution_vertices()[1].attempt_id;
    graph.begin_reconciliation()?;
    assert!(graph
        .vertices()
        .iter()
        .all(|v| v.state == Task::Reconciling));
    graph.update_state(old, Task::Finished)?;
    graph.update_state(other, Task::Running)?;
    graph.transition_to_running()?;
    graph.update_state(other, Task::Failed)?;
    assert_eq!(graph.status(), Job::Failing);
    graph.restart()?;
    assert_eq!(
        graph.status_history(),
        [
            Job::Initializing,
            Job::Created,
            Job::Reconciling,
            Job::Running,
            Job::Failing,
            Job::Restarting,
            Job::Created,
        ]
    );
    graph.transition_to_running()?;
    for task in graph.execution_vertices() {
        assert_eq!(task.attempt_id.attempt_number, AttemptNumber(1));
        assert_eq!(task.state_history, [Task::Created]);
        assert_eq!(graph.vertex(task.id()).unwrap().state, Task::Created);
    }
    assert!(!graph.update_state(old, Task::Scheduled)?);
    let current = graph.execution_vertices()[0].attempt_id;
    for state in [Task::Scheduled, Task::Deploying, Task::Finished] {
        graph.update_state(current, state)?;
    }
    assert_eq!(graph.status(), Job::Running);
    graph.cancel();
    graph.cancel();
    assert!(graph
        .status_history()
        .ends_with(&[Job::Cancelling, Job::Canceled]));
    assert_eq!(graph.execution_vertices()[0].state(), Task::Finished);
    assert_eq!(
        graph.execution_vertices()[1].state_history,
        [Task::Created, Task::Canceling, Task::Canceled]
    );
    Ok(())
}

#[test]
fn terminal_statuses_freeze_cause_and_prevent_reactivation() -> Result<()> {
    let mut failed = two_tasks()?;
    failed.transition_to_running()?;
    let id = failed.execution_vertices()[0].attempt_id;
    failed.update_state(id, Task::Failed)?;
    failed.fail_job(failure(), 123);
    failed.suspend(failure());
    assert_eq!(failed.failure().unwrap().1, 123);
    assert_eq!(
        failed.status_history(),
        [
            Job::Initializing,
            Job::Created,
            Job::Running,
            Job::Failing,
            Job::Failed
        ]
    );
    assert_eq!(failed.vertices()[0].state, Task::Failed);
    assert_eq!(failed.vertices()[1].state, Task::Canceled);
    let mut suspended = two_tasks()?;
    suspended.suspend(failure());
    assert!(suspended.status().is_terminal());
    assert!(!suspended.status().is_globally_terminal());
    assert!(suspended.transition_to_running().is_err());
    assert!(suspended
        .vertices()
        .iter()
        .all(|v| v.state == Task::Canceled));
    for terminal in [Task::Finished, Task::Failed, Task::Canceled] {
        assert!(terminal.is_terminal());
        assert!(!terminal.can_transition_to(Task::Running));
    }
    for terminal in [Job::Finished, Job::Failed, Job::Canceled] {
        assert!(terminal.is_globally_terminal());
        assert!(!terminal.can_transition_to(Job::Running));
    }
    Ok(())
}

#[test]
fn failover_crosses_blocking_inputs_only_when_lost_and_always_restarts_consumers() -> Result<()> {
    let mut source = vertex("source", 2);
    let mut map = vertex("map", 2);
    let mut reduce = vertex("reduce", 2);
    let mut sink = vertex("sink", 1);
    let pipe = connect(&mut source, &mut map, Pointwise, Pipelined);
    let materialized = connect(&mut map, &mut reduce, AllToAll, Blocking);
    connect(&mut reduce, &mut sink, AllToAll, PipelinedBounded);
    let mut graph = DefaultExecutionGraphBuilder::build(&job(vec![source, map, reduce, sink]))?;
    let [s0, s1, m0, m1, r0, r1, out] = std::array::from_fn(|i| graph.vertices()[i].id);
    assert_eq!(graph.pipelined_regions().len(), 3);
    let upstream = HashSet::from([s0, m0]);
    let downstream = HashSet::from([r0, r1, out]);
    assert_eq!(graph.pipelined_region_of(m0), Some(&upstream));
    assert_eq!(
        graph.pipelined_region_of(s1),
        Some(&HashSet::from([s1, m1]))
    );
    assert_eq!(graph.pipelined_region_of(out), Some(&downstream));
    assert!(RestartPipelinedRegionFailoverStrategy::new(&graph)
        .tasks_needing_restart(r0, &failure())?
        .is_empty());
    graph.transition_to_running()?;
    for i in 0..graph.vertices().len() {
        let attempt = graph.execution_vertices()[i].attempt_id;
        for state in [Task::Scheduled, Task::Deploying, Task::Running] {
            graph.update_state(attempt, state)?;
        }
    }
    let mut strategy = RestartPipelinedRegionFailoverStrategy::new(graph.scheduling_topology());
    let partition = graph.intermediate_result(materialized).unwrap().partitions[0];
    assert!(
        !strategy.is_partition_available(graph.intermediate_result(pipe).unwrap().partitions[0])
    );
    assert!(strategy.is_partition_available(partition));
    assert_eq!(strategy.tasks_needing_restart(r0, &failure())?, downstream);
    let affected: HashSet<_> = upstream.union(&downstream).copied().collect();
    assert_eq!(strategy.tasks_needing_restart(s0, &failure())?, affected);
    strategy.mark_partition_unavailable(partition);
    assert!(!strategy.is_partition_available(partition));
    assert_eq!(strategy.tasks_needing_restart(out, &failure())?, affected);
    strategy.mark_partition_available(partition);
    assert_eq!(strategy.tasks_needing_restart(r1, &failure())?, downstream);
    Ok(())
}

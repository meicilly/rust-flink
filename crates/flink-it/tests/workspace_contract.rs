use bytes::Bytes;
use flink_cluster::{BufferPoolStats, CheckpointStats, JobOverview};
use flink_core::{
    state::{v1, v2, StateDescriptor, StateKind},
    AttemptNumber, ExecutionAttemptID, ExecutionGraphID, ExecutionVertexID, IntSerializer, JobID,
    JobVertexID, KeyGroupRange, OperatorID, StringSerializer, SubtaskIndex,
};
use flink_network::ResultPartitionType;
use flink_runtime_control::{
    CheckpointMetrics, JobStatus, PendingCheckpoint, TaskAcknowledgeResult,
};
use flink_state::{
    KeyGroupsStateHandle, OperatorSubtaskState, StreamStateHandle, TaskStateSnapshot,
};
use flink_state_forst::{ForStMemoryConfiguration, ForStStorage};
use flink_state_rocksdb::RocksDBOptions;
use rh_common_config::Configuration;
use rh_common_error::Result;
use rh_common_fs::{FileSystem, FsPath, LocalFileSystem};
use rh_common_telemetry::Counter;
use std::sync::{atomic::AtomicI64, Arc};

#[test]
fn workspace_contract_smoke() -> Result<()> {
    let job_id = JobID::new();
    let dir = FsPath::new(std::env::temp_dir().join(job_id.to_string()));
    let storage = ForStStorage {
        local_base_path: dir.join("cache"),
        remote_base_path: dir.join("remote"),
        remote_fs: Arc::new(LocalFileSystem),
    };
    storage.remote_fs.mkdirs(&storage.remote_base_path)?;
    let file = dir.join("flink.toml");
    LocalFileSystem.atomic_write(&file, b"[job]\nname='smoke'\n")?;
    let config = Configuration::load_toml(file.as_path())?;
    LocalFileSystem.delete(&dir, true)?;

    let dto = JobOverview {
        job_id,
        name: config.get_string("job.name").unwrap().into(),
        state: JobStatus::Running,
        start_time: 5,
        end_time: -1,
        duration: 2,
    };
    let json = serde_json::to_value(&dto).unwrap();
    assert_eq!(json["jid"], job_id.to_string());
    assert_eq!(json["state"], "RUNNING");
    assert_eq!(json["start-time"], 5);
    assert_eq!(serde_json::from_value::<JobOverview>(json).unwrap(), dto);
    let metrics = AtomicI64::new(0);
    metrics.inc(1);
    let stats = CheckpointStats {
        total: metrics.count() as u64,
        ..Default::default()
    };
    assert_eq!(serde_json::to_value(stats).unwrap()["total"], 1);
    assert_eq!(BufferPoolStats::default().used_segments, 0);
    assert!(ResultPartitionType::PipelinedBounded.is_bounded());
    assert!(ResultPartitionType::Blocking.is_reconsumable());

    let value = v1::ValueStateDescriptor::new("value", Arc::new(IntSerializer));
    let map = v2::MapStateDescriptor::new(
        "counts",
        Arc::new(StringSerializer),
        Arc::new(IntSerializer),
    );
    assert_eq!(value.name(), "value");
    assert_eq!(map.name(), "counts");
    assert_eq!(v2::MapStateDescriptor::<String, i32>::KIND, StateKind::Map);
    assert!(RocksDBOptions::default().local_db_paths.is_empty());
    ForStMemoryConfiguration::default().validate()?;
    Ok(())
}

#[test]
fn checkpoint_tracks_attempts_and_restores_only_intersecting_key_groups() -> Result<()> {
    use TaskAcknowledgeResult::*;
    let attempt = ExecutionAttemptID {
        execution_graph_id: ExecutionGraphID::new(),
        execution_vertex_id: ExecutionVertexID {
            job_vertex_id: JobVertexID::new(),
            subtask_index: SubtaskIndex(2),
        },
        attempt_number: AttemptNumber(1),
    };
    let old = ExecutionAttemptID {
        attempt_number: AttemptNumber(0),
        ..attempt
    };
    let operator = OperatorID::new();
    let mut state = OperatorSubtaskState::default();
    state
        .managed_keyed_state
        .push(Arc::new(KeyGroupsStateHandle {
            range: KeyGroupRange::new(4, 6)?,
            offsets: vec![0, 1, 2],
            delegate: StreamStateHandle::Inline(Bytes::from_static(b"abc")),
        }));
    let mut task = TaskStateSnapshot::default();
    task.subtask_states_by_operator_id.insert(operator, state);
    assert!(task
        .managed_keyed_state(&operator, KeyGroupRange::new(0, 3)?)
        .is_empty());
    assert_eq!(
        task.managed_keyed_state(&operator, KeyGroupRange::new(5, 9)?)[0].key_group_range(),
        KeyGroupRange::new(5, 6)?
    );

    let mut pending = PendingCheckpoint::new(JobID::new(), 8, 10, [attempt]);
    let metrics = CheckpointMetrics::default();
    let metadata = StreamStateHandle::Inline(Bytes::new());
    assert_eq!(
        pending.acknowledge_task(old, task.clone(), metrics),
        Unknown
    );
    assert!(pending
        .finalize(11, metadata.clone(), "file:///cp".into())
        .is_err());
    assert_eq!(pending.acknowledge_task(attempt, task, metrics), Success);
    assert_eq!(
        pending.acknowledge_task(attempt, TaskStateSnapshot::default(), metrics),
        Duplicate
    );
    let completed = pending.finalize(12, metadata, "file:///cp".into())?;
    assert_eq!(
        completed.operator_states[&operator][&SubtaskIndex(2)]
            .managed_keyed_state
            .len(),
        1
    );
    assert_eq!(
        pending.acknowledge_task(attempt, TaskStateSnapshot::default(), metrics),
        Discarded
    );
    Ok(())
}

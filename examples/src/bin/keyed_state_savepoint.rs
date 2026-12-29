use flink_core::{
    state::v1::ValueStateDescriptor, IntSerializer, JobID, KeyGroupRangeAssignment as Assignment,
    OperatorID, SubtaskIndex, ValueState,
};
use flink_state::{
    dispose_savepoint, load_checkpoint_metadata_with_type, load_savepoint, rescale_operator_states,
    runtime, BarrierOptions, CheckpointBarrier, CheckpointType, CompletedCheckpointPayload,
    FsCheckpointStreamFactory, FsCompletedCheckpointStore, HashMapKeyedStateBackend,
    HashMapStateBackend, KeyedBackendParameters, KeyedStateBackend, KeyedStateHandle,
    MemoryManager, OperatorStates, OperatorSubtaskState, SnapshotResult, SnapshotStrategy,
    StateBackend,
};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{
    collections::HashMap,
    env, fs,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const OPERATOR: OperatorID = OperatorID::from_bytes([1; 16]);
const MAX_PARALLELISM: u16 = 12;
const PARALLELISM: u16 = 2;
const KEYS: std::ops::Range<i32> = 0..24;

struct Subtask {
    backend: HashMapKeyedStateBackend<i32>,
    value: Arc<dyn ValueState<i32>>,
}

fn subtask(
    parallelism: u16,
    index: u16,
    restore_handles: Vec<Arc<dyn KeyedStateHandle>>,
) -> Result<Subtask> {
    let key_group_range = Assignment::compute_key_group_range_for_operator_index(
        MAX_PARALLELISM.into(),
        parallelism.into(),
        index.into(),
    )?;
    let mut backend =
        HashMapStateBackend::default().create_keyed_state_backend(KeyedBackendParameters {
            operator_id: OPERATOR,
            key_group_range,
            max_parallelism: MAX_PARALLELISM.into(),
            key_serializer: Arc::new(IntSerializer),
            memory_manager: Arc::new(MemoryManager::new(4096)),
            restore_handles,
        })?;
    let value = backend.get_value_state(
        0,
        Arc::new(IntSerializer),
        &ValueStateDescriptor::new("count", Arc::new(IntSerializer)),
    )?;
    Ok(Subtask { backend, value })
}

fn select_key(tasks: &mut [Subtask], key: i32) -> Result<&dyn ValueState<i32>> {
    let owner = Assignment::assign_key_to_parallel_operator(
        &key,
        MAX_PARALLELISM.into(),
        tasks.len().try_into()?,
    )?;
    let task = tasks.get_mut(owner as usize).ok_or("键没有对应的子任务")?;
    task.backend.set_current_key(key)?;
    Ok(task.value.as_ref())
}

fn now_ms() -> Result<i64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .try_into()?)
}

async fn snapshot(
    tasks: &mut [Subtask],
    job_id: JobID,
    id: u64,
    base: &FsPath,
) -> Result<CompletedCheckpointPayload> {
    let barrier = CheckpointBarrier {
        id,
        timestamp: now_ms()?,
        options: BarrierOptions::Aligned,
    };
    // 内联阈值为 0，确保淘汰检查点时会删除快照的原始数据文件。
    let factory = Arc::new(FsCheckpointStreamFactory::new(
        Arc::new(LocalFileSystem),
        base.join(format!("chk-{id}")),
        base.join("shared"),
        4096,
        0,
    ));
    let mut subtasks = HashMap::new();
    for (index, task) in tasks.iter_mut().enumerate() {
        let frozen = task.backend.sync_prepare_resources(id)?;
        let SnapshotResult::Snapshot {
            job_manager_owned_snapshot,
            ..
        } = task
            .backend
            .async_snapshot(frozen, barrier, factory.clone())
            .await?
        else {
            return Err(format!("子任务 {index} 的快照为空").into());
        };
        let state = OperatorSubtaskState {
            managed_keyed_state: vec![job_manager_owned_snapshot],
            ..Default::default()
        };
        subtasks.insert(SubtaskIndex(index.try_into()?), state);
    }
    Ok(CompletedCheckpointPayload {
        job_id,
        checkpoint_id: id,
        timestamp: barrier.timestamp,
        completion_timestamp: now_ms()?,
        operator_states: [(OPERATOR, subtasks)].into(),
    })
}

fn restore_and_verify(states: &OperatorStates, parallelism: u16) -> Result<()> {
    let targets =
        rescale_operator_states(states, MAX_PARALLELISM, &[(OPERATOR, parallelism)].into())?;
    let subtasks = targets.get(&OPERATOR).ok_or("缺少算子状态")?;
    let mut tasks = Vec::new();
    for index in 0..parallelism {
        let state = subtasks
            .get(&SubtaskIndex(index.into()))
            .ok_or("缺少子任务状态")?;
        tasks.push(subtask(
            parallelism,
            index,
            state.managed_keyed_state.clone(),
        )?);
    }
    for key in KEYS {
        let actual = select_key(&mut tasks, key)?.value()?;
        let expected = key * 10 + 1;
        if actual != Some(expected) {
            return Err(format!("键 {key} 的期望值为 {expected}，实际为 {actual:?}").into());
        }
    }
    println!(
        "并行度 {PARALLELISM} → {parallelism}，{} 个键的值全部一致",
        KEYS.len()
    );
    Ok(())
}

async fn run(job_id: JobID, root: &FsPath) -> Result<()> {
    let base = root.join("checkpoints");
    let target = root.join("savepoint-1");
    let store =
        FsCompletedCheckpointStore::new(Arc::new(LocalFileSystem), base.clone(), job_id, 1)?;
    let mut tasks = (0..PARALLELISM)
        .map(|index| subtask(PARALLELISM, index, vec![]))
        .collect::<Result<Vec<_>>>()?;
    for key in KEYS {
        select_key(&mut tasks, key)?.update(key * 10 + 1)?;
    }
    println!(
        "并行度 {PARALLELISM}，已写入 {} 个整数键的 ValueState",
        KEYS.len()
    );

    let first = snapshot(&mut tasks, job_id, 1, &base).await?;
    if store
        .add_checkpoint_and_subsume_oldest_one(first.clone())?
        .is_some()
    {
        return Err("首次写入时意外淘汰了检查点".into());
    }
    println!("已完成检查点 1，最多保留 1 个普通检查点");
    let index = base.join("_index");
    let before = fs::read(index.as_path())?;
    store.save_savepoint(first, &target)?;
    let (kind, _) =
        load_checkpoint_metadata_with_type(&LocalFileSystem, &target.join("_metadata"))?;
    if kind != CheckpointType::Savepoint || fs::read(index.as_path())? != before {
        return Err("保存点类型错误或普通检查点索引发生变化".into());
    }
    println!("已发布保存点 savepoint-1/_metadata，普通检查点索引未变");

    // 后续检查点使用不同的值，以便识别是否误读了最新状态。
    for id in 2..=3 {
        for key in KEYS {
            select_key(&mut tasks, key)?.update(key * 10 + i32::try_from(id)?)?;
        }
        let payload = snapshot(&mut tasks, job_id, id, &base).await?;
        let evicted = store.add_checkpoint_and_subsume_oldest_one(payload)?;
        let old = id - 1;
        if evicted.map(|c| c.checkpoint_id) != Some(old)
            || base.join(format!("chk-{old}")).as_path().try_exists()?
        {
            return Err(format!("检查点 {old} 未按预期淘汰").into());
        }
        println!("已完成检查点 {id}，检查点 {old} 已淘汰");
    }
    drop(tasks);
    store.shutdown(false)?;
    let saved = load_savepoint(&LocalFileSystem, &target)?;
    if saved.job_id != job_id || saved.checkpoint_id != 1 || index.as_path().try_exists()? {
        return Err("保存点标识不匹配或检查点索引未清理".into());
    }
    println!("清理普通检查点后，已独立加载保存点 1");
    restore_and_verify(&saved.operator_states, 3)?;
    restore_and_verify(&saved.operator_states, 1)?;
    dispose_savepoint(&LocalFileSystem, &target)?;
    if target.as_path().try_exists()? {
        return Err("保存点目录仍然存在".into());
    }
    println!("保存点 1 已删除");
    Ok(())
}

fn main() -> Result<()> {
    let runtime = runtime::Builder::new_current_thread().build()?;
    let job_id = JobID::new();
    let root = FsPath::new(env::temp_dir().join(format!("keyed-state-savepoint-{job_id}")));
    fs::create_dir(root.as_path())?;
    let result = runtime.block_on(run(job_id, &root));
    let cleanup = fs::remove_dir_all(root.as_path());
    result?;
    cleanup?;
    println!("临时目录已清理");
    Ok(())
}

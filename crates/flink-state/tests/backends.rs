mod support;

use flink_core::{
    state::v1, AggregateFunction, IntSerializer, KeyGroupRange, KeyGroupRangeAssignment,
    LongSerializer, OperatorID, Serializer, StringSerializer,
};
use flink_state::*;
use rh_common_error::{ErrorCode, Result};
use rh_common_fs::LocalFileSystem;
use std::{fs, sync::Arc};
use support::Directory;

const BARRIER: CheckpointBarrier = CheckpointBarrier {
    id: 7,
    timestamp: 100,
    options: BarrierOptions::Aligned,
};

fn int() -> Serializer<i32> {
    Arc::new(IntSerializer)
}

fn range(start: i32, end: i32) -> KeyGroupRange {
    KeyGroupRange::new(start, end).unwrap()
}

fn params(
    range: KeyGroupRange,
    restore_handles: Vec<Arc<dyn KeyedStateHandle>>,
) -> KeyedBackendParameters<i32> {
    KeyedBackendParameters {
        operator_id: OperatorID::from_bytes([1; 16]),
        key_group_range: range,
        max_parallelism: 8,
        key_serializer: int(),
        memory_manager: Arc::new(MemoryManager::new(1024)),
        restore_handles,
    }
}

fn heap(
    range: KeyGroupRange,
    handles: Vec<Arc<dyn KeyedStateHandle>>,
) -> Result<HashMapKeyedStateBackend<i32>> {
    HashMapStateBackend::new(Arc::new(LocalFileSystem))
        .create_keyed_state_backend(params(range, handles))
}

fn factory(dir: &Directory, threshold: usize) -> Arc<dyn CheckpointStreamFactory> {
    Arc::new(FsCheckpointStreamFactory::new(
        Arc::new(LocalFileSystem),
        dir.0.join("chk-7"),
        dir.0.join("shared"),
        16,
        threshold,
    ))
}

fn owned<T>(snapshot: SnapshotResult<T>) -> T {
    match snapshot {
        SnapshotResult::Snapshot {
            job_manager_owned_snapshot,
            ..
        } => job_manager_owned_snapshot,
        SnapshotResult::Empty => panic!("expected a non-empty snapshot"),
    }
}

fn key_for(group: i32) -> i32 {
    (0..1000)
        .find(|key| KeyGroupRangeAssignment::assign_to_key_group(key, 8).unwrap() == group)
        .unwrap()
}

struct Total;
impl AggregateFunction<i32, i64, String> for Total {
    fn create_accumulator(&self) -> i64 {
        0
    }
    fn add(&self, input: i32, acc: i64) -> Result<i64> {
        Ok(acc + i64::from(input))
    }
    fn get_result(&self, acc: i64) -> Result<String> {
        Ok(format!("total={acc}"))
    }
    fn merge(&self, a: i64, b: i64) -> Result<i64> {
        Ok(a + b)
    }
}

#[test]
fn key_group_ownership_current_key_and_namespaces() -> Result<()> {
    let mut state = heap(range(2, 4), vec![])?;
    let descriptor = v1::ValueStateDescriptor::new("first", int());
    let first = state.get_value_state(0, int(), &descriptor)?;
    let other_namespace = state.get_value_state(1, int(), &descriptor)?;
    let other_name =
        state.get_value_state(0, int(), &v1::ValueStateDescriptor::new("second", int()))?;
    assert!(first.value().is_err());
    assert!(state.set_current_key(key_for(1)).is_err());
    assert_eq!(state.current_key(), None);
    let mut same_group =
        (0..1000).filter(|key| KeyGroupRangeAssignment::assign_to_key_group(key, 8).unwrap() == 2);
    let a = same_group.next().unwrap();
    let b = same_group.next().unwrap();
    state.set_current_key(a)?;
    first.update(5)?;
    other_namespace.update(6)?;
    other_name.update(7)?;
    for key in [b, key_for(3), key_for(4)] {
        state.set_current_key(key)?;
        assert_eq!(first.value()?, None);
        first.update(key)?;
    }
    state.set_current_key(a)?;
    assert!(state.set_current_key(key_for(5)).is_err());
    assert_eq!(state.current_key(), Some(&a));
    assert_eq!(first.value()?, Some(5));
    assert_eq!(other_namespace.value()?, Some(6));
    assert_eq!(other_name.value()?, Some(7));
    first.clear()?;
    assert_eq!(first.value()?, None);
    assert_eq!(other_namespace.value()?, Some(6));
    state.set_current_key(b)?;
    assert_eq!(first.value()?, Some(b));
    assert!(state
        .get_list_state(0, int(), &v1::ListStateDescriptor::new("first", int()))
        .is_err());
    state.dispose()?;
    assert!(first.value().is_err());
    assert!(state.sync_prepare_resources(1).is_err());
    assert!(heap(range(0, 8), vec![]).is_err());
    Ok(())
}

#[tokio::test]
async fn all_five_states_freeze_to_disk_and_restore() -> Result<()> {
    let dir = Directory::new();
    let mut state = heap(range(0, 7), vec![])?;
    state.set_current_key(42)?;
    let value_desc = v1::ValueStateDescriptor::new("value", Arc::new(StringSerializer));
    let list_desc = v1::ListStateDescriptor::new("list", int());
    let map_desc = v1::MapStateDescriptor::new("map", int(), Arc::new(StringSerializer));
    let reduce_desc = v1::ReducingStateDescriptor::new("reduce", int(), Arc::new(|a, b| Ok(a + b)));
    let aggregate_desc =
        v1::AggregatingStateDescriptor::new("aggregate", Arc::new(LongSerializer), Arc::new(Total));
    let value = state.get_value_state(9, int(), &value_desc)?;
    let list = state.get_list_state(9, int(), &list_desc)?;
    let map = state.get_map_state(9, int(), &map_desc)?;
    let reduced = state.get_reducing_state(9, int(), &reduce_desc)?;
    let aggregate = state.get_aggregating_state(9, int(), &aggregate_desc)?;
    assert_eq!(reduced.get()?, None);
    assert_eq!(aggregate.get()?, None);
    value.update("水🌊".into())?;
    list.update(vec![3, 4])?;
    list.add(5)?;
    list.add_all(vec![6, 7])?;
    map.put(2, "two".into())?;
    map.put_all(vec![(1, "one".into()), (3, "three".into())])?;
    assert!(map.contains(&3)?);
    map.remove(&3)?;
    assert_eq!(map.get(&3)?, None);
    assert_eq!(map.keys()?, [1, 2]);
    assert_eq!(map.values()?, ["one", "two"]);
    for number in [10, 20] {
        reduced.add(number)?;
        aggregate.add(number)?;
    }
    let frozen = state.sync_prepare_resources(7)?;
    value.update("late".into())?;
    list.clear()?;
    map.clear()?;
    assert!(map.is_empty()?);
    reduced.add(90)?;
    aggregate.clear()?;
    let handle = owned(
        state
            .async_snapshot(frozen, BARRIER, factory(&dir, 0))
            .await?,
    );
    state.notify_checkpoint_complete(7)?;
    state.notify_checkpoint_aborted(8)?;
    let full = handle.as_key_groups().unwrap();
    assert_eq!(full.offsets.len(), 8);
    assert!(full.offsets.windows(2).all(|w| w[0] < w[1]));
    let StreamStateHandle::File { path, size } = &full.delegate else {
        panic!("expected a file")
    };
    let mut bytes = fs::read(path.as_path())?;
    assert_eq!(bytes.len() as u64, *size);
    for (i, offset) in full.offsets.iter().enumerate() {
        let start = 20 + i * 8;
        assert_eq!(bytes[start..start + 8], offset.to_be_bytes());
    }
    let mut restored = heap(range(0, 7), vec![handle.clone()])?;
    restored.set_current_key(42)?;
    assert_eq!(
        restored
            .get_value_state(9, int(), &value_desc)?
            .value()?
            .as_deref(),
        Some("水🌊")
    );
    assert_eq!(
        restored.get_list_state(9, int(), &list_desc)?.get()?,
        [3, 4, 5, 6, 7]
    );
    assert_eq!(
        restored.get_map_state(9, int(), &map_desc)?.entries()?,
        [(1, "one".into()), (2, "two".into())]
    );
    assert_eq!(
        restored.get_reducing_state(9, int(), &reduce_desc)?.get()?,
        Some(30)
    );
    let aggregate = restored.get_aggregating_state(9, int(), &aggregate_desc)?;
    assert_eq!(aggregate.get()?.as_deref(), Some("total=30"));
    aggregate.add(5)?;
    assert_eq!(aggregate.get()?.as_deref(), Some("total=35"));
    assert!(restored
        .get_list_state(10, int(), &list_desc)?
        .get()?
        .is_empty());
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(path.as_path(), bytes)?;
    let error = heap(range(0, 7), vec![handle]).err().unwrap();
    assert_eq!(error.code(), ErrorCode::Checkpoint);
    assert!(error.message.contains("CRC32"));
    Ok(())
}

async fn snapshot(
    backend: &mut HashMapKeyedStateBackend<i32>,
    dir: &Directory,
) -> Result<Arc<dyn KeyedStateHandle>> {
    let frozen = backend.sync_prepare_resources(7)?;
    Ok(owned(
        backend
            .async_snapshot(frozen, BARRIER, factory(dir, usize::MAX))
            .await?,
    ))
}

#[tokio::test]
async fn rescale_full_and_intersected_handles_split_then_merge_deterministically() -> Result<()> {
    let dir = Directory::new();
    let desc = v1::ValueStateDescriptor::new("counts", int());
    let mut backend = heap(range(0, 7), vec![])?;
    let value = backend.get_value_state(0, int(), &desc)?;
    for group in (0..8).rev() {
        backend.set_current_key(key_for(group))?;
        value.update(group)?;
    }
    let original = snapshot(&mut backend, &dir).await?;
    let mut shards = Vec::new();
    for target in [range(0, 2), range(3, 7)] {
        let source = if target.start() == 0 {
            original.clone()
        } else {
            original.clone().intersection(target).unwrap()
        };
        let mut split = heap(target, vec![source])?;
        let value = split.get_value_state(0, int(), &desc)?;
        for group in 0..8 {
            if target.contains(group) {
                split.set_current_key(key_for(group))?;
                assert_eq!(value.value()?, Some(group));
            } else {
                assert!(split.set_current_key(key_for(group)).is_err());
            }
        }
        shards.push(snapshot(&mut split, &dir).await?);
    }
    shards.reverse();
    let mut merged = heap(range(0, 7), shards)?;
    let value = merged.get_value_state(0, int(), &desc)?;
    for group in 0..8 {
        merged.set_current_key(key_for(group))?;
        assert_eq!(value.value()?, Some(group));
    }
    let rebuilt = snapshot(&mut merged, &dir).await?;
    let inline =
        |handle: &Arc<dyn KeyedStateHandle>| match &handle.as_key_groups().unwrap().delegate {
            StreamStateHandle::Inline(bytes) => bytes.clone(),
            _ => panic!("expected inline checkpoint"),
        };
    assert_eq!(inline(&original), inline(&rebuilt));
    let mut invalid = original.as_key_groups().unwrap().clone();
    invalid.offsets[0] += 1;
    assert!(heap(range(0, 7), vec![Arc::new(invalid)]).is_err());
    let mut damaged = original.as_key_groups().unwrap().clone();
    let mut bytes = inline(&original).to_vec();
    bytes[0] ^= 1;
    damaged.delegate = StreamStateHandle::Inline(bytes.into());
    assert!(heap(range(0, 7), vec![Arc::new(damaged)]).is_err());
    // The handle itself can restrict ownership even when restoring to a larger range.
    let mut subset = heap(
        range(0, 7),
        vec![original.intersection(range(2, 4)).unwrap()],
    )?;
    let value = subset.get_value_state(0, int(), &desc)?;
    subset.set_current_key(key_for(1))?;
    assert_eq!(value.value()?, None);
    subset.set_current_key(key_for(2))?;
    assert_eq!(value.value()?, Some(2));
    Ok(())
}

#[tokio::test]
async fn operator_modes_partition_selection_and_checksum() -> Result<()> {
    let dir = Directory::new();
    let mut backend = DefaultOperatorStateBackend::default();
    let split_desc = v1::ListStateDescriptor::new("split", int());
    let union_desc = v1::ListStateDescriptor::new("union", int());
    let broadcast_desc = v1::MapStateDescriptor::new("broadcast", int(), int());
    let split = backend.get_list_state(&split_desc)?;
    let union = backend.get_union_list_state(&union_desc)?;
    let broadcast = backend.get_broadcast_state(&broadcast_desc)?;
    assert!(backend.get_union_list_state(&split_desc).is_err());
    split.add_all(vec![10, 11, 12])?;
    union.update(vec![20, 21])?;
    broadcast.put_all(vec![(1, 2), (3, 4)])?;
    let frozen = backend.sync_prepare_resources(7)?;
    split.add(13)?;
    union.clear()?;
    broadcast.remove(&1)?;
    let handle = owned(
        backend
            .async_snapshot(frozen, BARRIER, factory(&dir, 0))
            .await?,
    );
    let meta = &handle.state_name_to_partition_offsets;
    for (name, count, mode) in [
        ("split", 3, DistributionMode::SplitDistribute),
        ("union", 2, DistributionMode::Union),
        ("broadcast", 1, DistributionMode::Broadcast),
    ] {
        assert_eq!(meta[name].offsets.len(), count);
        assert_eq!(meta[name].distribution_mode, mode);
    }
    let mut first = handle.clone();
    let mut second = handle.clone();
    first
        .state_name_to_partition_offsets
        .get_mut("split")
        .unwrap()
        .offsets
        .truncate(1);
    second
        .state_name_to_partition_offsets
        .retain(|name, _| name == "split");
    second
        .state_name_to_partition_offsets
        .get_mut("split")
        .unwrap()
        .offsets
        .remove(0);
    let mut restored =
        DefaultOperatorStateBackend::new(Arc::new(LocalFileSystem), vec![first, second])?;
    assert_eq!(restored.get_list_state(&split_desc)?.get()?, [10, 11, 12]);
    assert_eq!(restored.get_union_list_state(&union_desc)?.get()?, [20, 21]);
    assert_eq!(
        restored.get_broadcast_state(&broadcast_desc)?.entries()?,
        [(1, 2), (3, 4)]
    );
    let mut wrong = handle.clone();
    wrong
        .state_name_to_partition_offsets
        .get_mut("split")
        .unwrap()
        .offsets[0] += 1;
    assert!(DefaultOperatorStateBackend::new(Arc::new(LocalFileSystem), vec![wrong]).is_err());
    let StreamStateHandle::File { path, .. } = &handle.delegate else {
        panic!("expected file")
    };
    let mut bytes = fs::read(path.as_path())?;
    bytes[15] ^= 0x40;
    fs::write(path.as_path(), bytes)?;
    assert!(DefaultOperatorStateBackend::new(Arc::new(LocalFileSystem), vec![handle]).is_err());
    backend.dispose()?;
    assert!(broadcast.is_empty().is_err());
    Ok(())
}

#[tokio::test]
async fn operator_inline_restore_merges_union_partitions_from_different_subtasks() -> Result<()> {
    let dir = Directory::new();
    let desc = v1::ListStateDescriptor::new("union", int());
    let mut handles = Vec::new();
    for shard in [vec![1, 2], vec![3, 4]] {
        let mut backend = DefaultOperatorStateBackend::default();
        let empty = backend.sync_prepare_resources(7)?;
        assert!(matches!(
            backend
                .async_snapshot(empty, BARRIER, factory(&dir, 4096))
                .await?,
            SnapshotResult::Empty
        ));
        backend.get_union_list_state(&desc)?.add_all(shard)?;
        let resources = backend.sync_prepare_resources(7)?;
        let handle = owned(
            backend
                .async_snapshot(resources, BARRIER, factory(&dir, 4096))
                .await?,
        );
        assert!(matches!(&handle.delegate, StreamStateHandle::Inline(_)));
        handles.push(handle);
    }
    let mut restored = DefaultOperatorStateBackend::new(Arc::new(LocalFileSystem), handles)?;
    assert_eq!(restored.get_union_list_state(&desc)?.get()?, [1, 2, 3, 4]);
    assert!(!dir.0.as_path().exists());
    Ok(())
}

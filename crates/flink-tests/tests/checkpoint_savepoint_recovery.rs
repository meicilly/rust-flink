//! Recovery starts from published metadata in a fresh set of task directories.
use flink_core::SubtaskIndex;
use flink_state::{CheckpointType, StoredCompletedCheckpoint, StreamStateHandle};
use flink_tests::{BackendKind, ManagedShard, StateMatrixHarness};
use rh_common_error::{ErrorCode, Result};
use std::{fs, time::Duration};
use tokio::time::timeout;

const KEYS: std::ops::Range<i32> = -24..40;

async fn apply(matrix: &StateMatrixHarness, shards: &mut [ManagedShard], round: i32) -> Result<()> {
    let summary = timeout(
        Duration::from_secs(10),
        matrix.apply_and_verify_round(shards, KEYS, round),
    )
    .await
    .expect("state requests did not drain")?;
    assert_eq!(summary.parallelism as usize, shards.len());
    assert_eq!(summary.keys_updated, KEYS.len());
    assert_eq!(summary.balances_by_key.len(), KEYS.len());
    for key in KEYS {
        let total = 500 * round * (round + 1) + round * (3 * key + 7);
        assert_eq!(summary.balances_by_key[&key], total, "key {key}");
    }
    Ok(())
}

fn check_files(matrix: &StateMatrixHarness, saved: &StoredCompletedCheckpoint, incremental: bool) {
    assert_eq!(saved.job_id, matrix.job_id);
    let states = &saved.operator_states[&matrix.operator_id];
    assert_eq!(states.len(), 2);
    for state in states.values() {
        let [handle] = state.managed_keyed_state.as_slice() else {
            panic!("expected one keyed handle per subtask");
        };
        assert!(handle.state_size() > 0);
        let stream = if incremental {
            let remote = handle.as_incremental_remote().unwrap();
            assert_eq!(remote.checkpoint_id, saved.checkpoint_id);
            assert!(!remote.shared_state.is_empty());
            &remote.meta_state_handle
        } else {
            &handle.as_key_groups().unwrap().delegate
        };
        assert!(matches!(stream, StreamStateHandle::File { size, .. } if *size > 0));
    }
}

async fn recover_checkpoint(backend: BackendKind) -> Result<()> {
    let matrix = StateMatrixHarness::new("checkpoint_recovery", 16)?;
    let root = matrix.root().to_owned();
    let storage = matrix.storage("durable")?;
    let mut shards = matrix.open_shards(backend, "original", 2, None)?;
    apply(&matrix, &mut shards, 1).await?;
    let (directory, first) = matrix
        .snapshot_to_disk(&mut shards, &storage, 1, CheckpointType::Checkpoint, None)
        .await?;
    assert!(directory.join("_metadata").is_file());
    check_files(&matrix, &first, backend == BackendKind::RocksDb);
    apply(&matrix, &mut shards, 2).await?;
    let (_, second) = matrix
        .snapshot_to_disk(&mut shards, &storage, 2, CheckpointType::Checkpoint, None)
        .await?;
    check_files(&matrix, &second, backend == BackendKind::RocksDb);

    // Discard a speculative third round along with every local task file.
    apply(&matrix, &mut shards, 3).await?;
    for shard in &mut shards {
        shard.notify_aborted(3)?;
        if let ManagedShard::ForSt(db) = shard {
            assert_eq!(db.database().confirmed_checkpoints(), [1, 2]);
        }
        shard.dispose()?;
    }
    drop(shards);
    fs::remove_dir_all(root.join("original"))?;
    for (saved, parallelism) in [(&first, 2), (&second, 3)] {
        let (kind, loaded) = storage.restore_checkpoint(&saved.external_pointer)?;
        assert_eq!(kind, CheckpointType::Checkpoint);
        assert_eq!(loaded.checkpoint_id, saved.checkpoint_id);
        let mut recovered = matrix.open_shards(
            backend,
            &format!("restart_{parallelism}"),
            parallelism,
            Some((&loaded, kind)),
        )?;
        assert!(recovered.iter().all(|shard| shard.kind() == backend));
        apply(&matrix, &mut recovered, loaded.checkpoint_id as i32 + 1).await?;
    }
    drop(matrix);
    assert!(!root.exists());
    Ok(())
}

#[tokio::test]
async fn hashmap_checkpoints_rollback_and_rescale() -> Result<()> {
    recover_checkpoint(BackendKind::HashMap).await
}

#[tokio::test]
async fn rocksdb_incremental_checkpoints_rollback_and_rescale() -> Result<()> {
    recover_checkpoint(BackendKind::RocksDb).await
}

#[tokio::test]
async fn forst_async_checkpoints_rollback_and_rescale() -> Result<()> {
    recover_checkpoint(BackendKind::ForSt).await
}

async fn migrate_savepoint(source: BackendKind) -> Result<()> {
    let matrix = StateMatrixHarness::new("savepoint_migration", 16)?;
    let storage = matrix.storage("staging")?;
    let mut initial = matrix.open_shards(source, "original", 2, None)?;
    apply(&matrix, &mut initial, 1).await?;
    let (directory, saved) = matrix
        .snapshot_to_disk(
            &mut initial,
            &storage,
            7,
            CheckpointType::Savepoint,
            Some("export"),
        )
        .await?;
    assert_eq!(directory, matrix.root().join("export"));
    check_files(&matrix, &saved, false);
    drop(initial);
    fs::remove_dir_all(matrix.root().join("original"))?;
    fs::remove_dir_all(matrix.root().join("staging"))?;

    // Read the independent copy after the source and staging files are gone.
    let reader = matrix.storage("reader")?;
    let (kind, restored) = reader.restore_checkpoint(&saved.external_pointer)?;
    assert_eq!(
        (kind, restored.checkpoint_id),
        (CheckpointType::Savepoint, 7)
    );
    for target in BackendKind::ALL {
        let mut migrated =
            matrix.open_shards(target, target.label(), 3, Some((&restored, kind)))?;
        let groups: Vec<_> = migrated
            .iter()
            .flat_map(|s| s.key_group_range().iter())
            .collect();
        assert_eq!(groups, (0..16).collect::<Vec<_>>());
        apply(&matrix, &mut migrated, 2).await?;
        let (_, next) = matrix
            .snapshot_to_disk(&mut migrated, &reader, 8, kind, None)
            .await?;
        drop(migrated);
        let mut returned = matrix.open_shards(
            source,
            &format!("return_{}", target.label()),
            2,
            Some((&next, kind)),
        )?;
        apply(&matrix, &mut returned, 3).await?;
    }
    Ok(())
}

#[tokio::test]
async fn hashmap_savepoint_migrates_to_every_backend_and_back() -> Result<()> {
    migrate_savepoint(BackendKind::HashMap).await
}

#[tokio::test]
async fn rocksdb_savepoint_migrates_to_every_backend_and_back() -> Result<()> {
    migrate_savepoint(BackendKind::RocksDb).await
}

#[tokio::test]
async fn forst_savepoint_migrates_to_every_backend_and_back() -> Result<()> {
    migrate_savepoint(BackendKind::ForSt).await
}

#[tokio::test]
async fn incomplete_key_groups_never_fall_back_to_local_state() -> Result<()> {
    let matrix = StateMatrixHarness::new("missing_groups", 16)?;
    let mut shards = matrix.open_shards(BackendKind::HashMap, "data", 2, None)?;
    apply(&matrix, &mut shards, 1).await?;
    let kind = CheckpointType::Savepoint;
    let (_, mut saved) = matrix
        .snapshot_to_disk(&mut shards, &matrix.storage("store")?, 1, kind, None)
        .await?;
    let states = saved.operator_states.get_mut(&matrix.operator_id).unwrap();
    states.remove(&SubtaskIndex(1));
    for backend in BackendKind::ALL {
        let result = matrix.open_shards(backend, "data", 3, Some((&saved, kind)));
        assert_eq!(result.err().unwrap().code(), ErrorCode::Checkpoint);
    }
    Ok(())
}

#[tokio::test]
async fn corrupted_metadata_and_truncated_state_are_rejected() -> Result<()> {
    let matrix = StateMatrixHarness::new("damaged_checkpoint", 8)?;
    let storage = matrix.storage("store")?;
    let mut shards = matrix.open_shards(BackendKind::HashMap, "data", 1, None)?;
    apply(&matrix, &mut shards, 1).await?;
    let (dir, saved) = matrix
        .snapshot_to_disk(&mut shards, &storage, 3, CheckpointType::Checkpoint, None)
        .await?;
    let metadata = dir.join("_metadata");
    let mut data = fs::read(&metadata)?;
    let last = data.len() - 1;
    data[last] ^= 1;
    fs::write(&metadata, &data)?;
    assert!(storage.restore_checkpoint(&saved.external_pointer).is_err());
    data[last] ^= 1;
    fs::write(metadata, data)?;
    assert!(storage.restore_checkpoint(&saved.external_pointer).is_ok());
    let handle =
        &saved.operator_states[&matrix.operator_id][&SubtaskIndex(0)].managed_keyed_state[0];
    let StreamStateHandle::File { path, .. } = &handle.as_key_groups().unwrap().delegate else {
        panic!("state should be on disk");
    };
    fs::write(dir.join(path.as_path().file_name().unwrap()), b"short")?;
    assert!(storage.restore_checkpoint(&saved.external_pointer).is_err());
    Ok(())
}

mod m3;
mod m9;

use flink_core::{
    state::v2, AggregateFunction, AppendingStateV2, IntSerializer, KeyGroupRange,
    KeyGroupRangeAssignment, ListStateV2, LongSerializer, MapStateV2, OperatorID, Serializer,
    StateFuture, StateItems, ValueStateV2,
};
use flink_state::{
    runtime, storage::KeyedStore, AsyncKeyedStateBackend, AsyncStateBackend, BarrierOptions, Bytes,
    CheckpointBarrier, CheckpointListener, EpochId, FsCheckpointStreamFactory,
    IncrementalRemoteKeyedStateHandle, KeyedBackendParameters, KeyedStateHandle, MemoryManager,
    RecordContext, SnapshotResult, SnapshotStrategy, StateExecutor, StateRequest,
    StateRequestContainer, StateRequestHandler, StreamStateHandle,
};
use flink_state_forst::{
    ForStStateBackend, ForStStateExecutor, ForStStorage, LocalForStFactory,
    LocalForStKeyedStateBackend,
};
use rh_common_error::{ErrorCode, Result};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{
    fs,
    future::Future,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

type Backend = LocalForStKeyedStateBackend<i32>;
type Handle = Arc<dyn KeyedStateHandle>;

fn run(work: impl Future<Output = Result<()>>) -> Result<()> {
    runtime::Builder::new_current_thread()
        .build()?
        .block_on(work)
}

fn int() -> Serializer<i32> {
    Arc::new(IntSerializer)
}

fn range(start: i32, end: i32) -> KeyGroupRange {
    KeyGroupRange::new(start, end).unwrap()
}

fn select(db: &mut Backend, group: i32) {
    let key = (0..1000)
        .find(|k| KeyGroupRangeAssignment::assign_to_key_group(k, 8).unwrap() == group)
        .unwrap();
    db.switch_context(Some(Arc::new(RecordContext::new(
        Arc::new(()),
        key,
        group,
        EpochId(0),
        0,
    ))));
}

// Drive every asynchronous request through the real blocking batch executor,
// including the second half of accumulator read/modify/write operations.
struct Dispatch(ForStStateExecutor<i32>);

impl StateRequestHandler<i32> for Dispatch {
    fn handle_request(&self, request: StateRequest<i32>) -> Result<()> {
        assert!(!request.sync);
        let mut batch = self.0.create_state_request_container();
        batch.offer(request)?;
        drop(runtime::Handle::current().spawn(self.0.execute_batch_requests(batch)));
        Ok(())
    }

    fn handle_request_sync(&self, request: StateRequest<i32>) -> Result<()> {
        self.0.execute_request_sync(request)
    }

    fn set_current_namespace_for_state(&self, _: &str, _: Bytes) -> Result<()> {
        unreachable!("tests use descriptor namespaces")
    }
}

struct Fixture {
    root: PathBuf,
    operator: OperatorID,
}

impl Fixture {
    fn new() -> Self {
        let operator = OperatorID::new();
        Self {
            root: Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(".test-{operator}")),
            operator,
        }
    }

    fn factory(&self, dir: &str) -> ForStStateBackend<LocalForStFactory> {
        ForStStateBackend {
            storage: ForStStorage {
                local_base_path: FsPath::new(self.root.join(dir)),
                remote_base_path: FsPath::new(self.root.join("remote")),
                remote_fs: Arc::new(LocalFileSystem),
            },
            factory: LocalForStFactory,
            memory: Default::default(),
        }
    }

    fn params(&self, groups: KeyGroupRange, handles: Vec<Handle>) -> KeyedBackendParameters<i32> {
        KeyedBackendParameters {
            operator_id: self.operator,
            key_group_range: groups,
            max_parallelism: 8,
            key_serializer: int(),
            memory_manager: Arc::new(MemoryManager::new(4096)),
            restore_handles: handles,
        }
    }

    fn open(
        &self,
        dir: &str,
        groups: KeyGroupRange,
        incremental: bool,
        handles: Vec<Handle>,
    ) -> Result<Backend> {
        let mut db = self
            .factory(dir)
            .with_incremental_checkpoints(incremental)
            .create_async_keyed_state_backend(self.params(groups, handles))?;
        db.setup(Arc::new(Dispatch(db.create_state_executor()?)))?;
        select(&mut db, groups.start());
        Ok(db)
    }

    fn db(&self, dir: &str, handles: Vec<Handle>) -> Result<Backend> {
        self.open(dir, range(0, 7), true, handles)
    }

    fn finish(
        &self,
        db: &Backend,
        frozen: KeyedStore,
        id: u64,
        threshold: usize,
    ) -> StateFuture<Handle> {
        let factory = Arc::new(FsCheckpointStreamFactory::new(
            Arc::new(LocalFileSystem),
            FsPath::new(self.root.join(format!("chk-{id}"))),
            FsPath::new(self.root.join("shared")),
            64,
            threshold,
        ));
        let barrier = CheckpointBarrier {
            id,
            timestamp: 0,
            options: BarrierOptions::Aligned,
        };
        let pending = db.async_snapshot(frozen, barrier, factory);
        Box::pin(async move {
            let SnapshotResult::Snapshot {
                job_manager_owned_snapshot,
                ..
            } = pending.await?
            else {
                panic!("missing checkpoint")
            };
            Ok(job_manager_owned_snapshot)
        })
    }

    async fn snapshot(&self, db: &mut Backend, id: u64) -> Result<Handle> {
        let frozen = db.sync_prepare_resources(id)?;
        self.finish(db, frozen, id, 0).await
    }

    fn uploads(&self) -> usize {
        fs::read_dir(self.root.join("shared")).unwrap().count()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn remote(handle: &Handle) -> &IncrementalRemoteKeyedStateHandle {
    handle.as_incremental_remote().unwrap()
}

fn path(stream: &StreamStateHandle) -> &Path {
    let StreamStateHandle::File { path, .. } = stream else {
        panic!("expected file")
    };
    path.as_path()
}

fn value(db: &mut Backend, namespace: i32) -> Result<Arc<dyn ValueStateV2<i32>>> {
    db.get_value_state(namespace, int(), &v2::ValueStateDescriptor::new("v", int()))
}

async fn collect<T: Send + 'static>(items: StateItems<T>) -> Result<Vec<T>> {
    let data = Arc::new(Mutex::new(Vec::new()));
    let output = data.clone();
    items
        .on_next(Box::new(move |item| {
            output.lock().unwrap().push(item);
            Box::pin(async { Ok(()) })
        }))
        .await?;
    Ok(Arc::into_inner(data).unwrap().into_inner().unwrap())
}

struct Sum;

impl AggregateFunction<i32, i64, String> for Sum {
    fn create_accumulator(&self) -> i64 {
        0
    }
    fn add(&self, value: i32, acc: i64) -> Result<i64> {
        Ok(acc + i64::from(value))
    }
    fn get_result(&self, acc: i64) -> Result<String> {
        Ok(acc.to_string())
    }
    fn merge(&self, a: i64, b: i64) -> Result<i64> {
        Ok(a + b)
    }
}

struct Views {
    value: Arc<dyn ValueStateV2<i32>>,
    list: Arc<dyn ListStateV2<i32>>,
    map: Arc<dyn MapStateV2<i32, i32>>,
    reduce: Arc<dyn AppendingStateV2<i32, i32>>,
    aggregate: Arc<dyn AppendingStateV2<i32, String>>,
}

impl Views {
    fn new(db: &mut Backend) -> Result<Self> {
        Ok(Self {
            value: value(db, 1)?,
            list: db.get_list_state(1, int(), &v2::ListStateDescriptor::new("l", int()))?,
            map: db.get_map_state(1, int(), &v2::MapStateDescriptor::new("m", int(), int()))?,
            reduce: db.get_reducing_state(
                1,
                int(),
                &v2::ReducingStateDescriptor::new("r", int(), Arc::new(|x, y| Ok(x + y))),
            )?,
            aggregate: db.get_aggregating_state(
                1,
                int(),
                &v2::AggregatingStateDescriptor::new("a", Arc::new(LongSerializer), Arc::new(Sum)),
            )?,
        })
    }
}

#[test]
fn confirmed_chain_uploads_only_cell_deltas_and_round_trips_all_five_views() -> Result<()> {
    run(async {
        let f = Fixture::new();
        let mut db = f.db("db", vec![])?;
        let views = Views::new(&mut db)?;
        let history: Vec<_> = (0..2048).collect();
        views.value.async_update(10).await?;
        views.list.async_add_all(history.clone()).await?;
        views.map.async_put(1, 10).await?;
        views.reduce.async_add(2).await?;
        views.aggregate.async_add(5).await?;
        let one = f.snapshot(&mut db, 1).await?;
        db.notify_checkpoint_complete(1)?;
        assert_eq!(one.state_size(), one.checkpointed_size());
        assert_eq!(f.uploads(), 1);

        views.value.async_update(20).await?;
        views.value.async_update(21).await?;
        views.map.async_put(2, 20).await?;
        views.reduce.async_add(3).await?;
        let two = f.snapshot(&mut db, 2).await?;
        db.notify_checkpoint_complete(2)?;
        assert_eq!(f.uploads(), 2);

        views.value.async_clear().await?;
        views.map.async_remove(1).await?;
        views.aggregate.async_add(8).await?;
        let three = f.snapshot(&mut db, 3).await?;
        db.notify_checkpoint_complete(3)?;
        let unchanged = f.snapshot(&mut db, 4).await?;
        db.notify_checkpoint_complete(4)?;
        assert_eq!(f.uploads(), 3);
        assert_eq!(
            unchanged.checkpointed_size(),
            remote(&unchanged).meta_state_handle.state_size()
        );
        let original = &remote(&three).shared_state;
        assert!(original[0].handle.state_size() > 8192);
        assert!(original[1..]
            .iter()
            .all(|part| part.handle.state_size() < 512));

        for (id, handle) in [(1, &one), (2, &two), (3, &three)] {
            let checkpoint = remote(handle);
            assert_eq!(checkpoint.checkpoint_id, id);
            assert_eq!(
                checkpoint.backend_identifier,
                remote(&one).backend_identifier
            );
            assert_eq!(checkpoint.shared_state.len(), id as usize);
            assert!(checkpoint.private_state.is_empty());
            assert!(
                path(&checkpoint.meta_state_handle).starts_with(f.root.join(format!("chk-{id}")))
            );
            assert_eq!(
                checkpoint.persisted_size_of_this_checkpoint,
                checkpoint.meta_state_handle.state_size()
                    + checkpoint.shared_state.last().unwrap().handle.state_size()
            );
            for (part, shared) in checkpoint.shared_state.iter().zip(original) {
                assert_eq!(part.local_path, shared.local_path);
                assert_eq!(path(&part.handle), path(&shared.handle));
                assert!(path(&part.handle).starts_with(f.root.join("shared")));
            }
            let mut restored = f.db(&format!("restore-{id}"), vec![handle.clone()])?;
            let v = Views::new(&mut restored)?;
            assert_eq!(
                v.value.async_value().await?,
                [Some(10), Some(21), None][id as usize - 1]
            );
            assert_eq!(collect(v.list.async_get().await?).await?, history);
            assert_eq!(v.map.async_get(1).await?, (id < 3).then_some(10));
            assert_eq!(v.map.async_get(2).await?, (id > 1).then_some(20));
            assert_eq!(
                v.reduce.async_get().await?,
                Some(if id == 1 { 2 } else { 5 })
            );
            assert_eq!(
                v.aggregate.async_get().await?.as_deref(),
                Some(if id == 3 { "13" } else { "5" })
            );
            let next = f.snapshot(&mut restored, id + 10).await?;
            assert_eq!(
                next.checkpointed_size(),
                remote(&next).meta_state_handle.state_size()
            );
            assert_eq!(f.uploads(), 3);
        }
        Ok(())
    })
}

#[test]
fn retained_inflight_and_live_references_survive_eviction_and_local_restart() -> Result<()> {
    run(async {
        let f = Fixture::new();
        let mut db = f.db("db", vec![])?;
        let a = value(&mut db, 1)?;
        let b = value(&mut db, 2)?;
        a.async_update(10).await?;
        let one = f.snapshot(&mut db, 1).await?;
        db.notify_checkpoint_complete(1)?;
        let original = &remote(&one).shared_state[0];
        let dir = db.local_db_path().to_owned();
        let local = dir.join(&original.local_path);
        let shared = path(&original.handle);

        b.async_update(20).await?;
        let two = f.snapshot(&mut db, 2).await?;
        db.notify_checkpoint_complete(2)?;
        a.async_update(30).await?;
        let three = f.snapshot(&mut db, 3).await?;
        db.subsume_checkpoint(1)?;
        assert!(local.exists() && shared.exists());
        assert!(!path(&remote(&one).meta_state_handle).exists());
        assert_eq!(path(&remote(&two).shared_state[0].handle), shared);
        assert_eq!(path(&remote(&three).shared_state[0].handle), shared);
        db.notify_checkpoint_complete(3)?;
        db.dispose()?;

        // The old version is now outside the live manifest. Checkpoints 2
        // and 3 still own it, including after the process reopens its index.
        let mut db = f.db("db", vec![])?;
        fs::write(dir.join("seg-orphan.fst"), b"orphan")?;
        fs::write(dir.join("partial.tmp"), b"partial")?;
        fs::write(dir.join("keep.txt"), b"unrelated")?;
        assert_eq!(db.cleanup_expired_files()?, 2);
        assert!(dir.join("keep.txt").exists());
        value(&mut db, 1)?.async_update(99).await?;
        db.dispose()?;
        let mut db = f.db("db", vec![three])?;
        assert_eq!(value(&mut db, 1)?.async_value().await?, Some(30));
        let four = f.snapshot(&mut db, 4).await?;
        assert_eq!(remote(&four).shared_state.len(), 2);
        assert_eq!(
            four.checkpointed_size(),
            remote(&four).meta_state_handle.state_size()
        );
        db.notify_checkpoint_complete(4)?;
        db.subsume_checkpoint(3)?;
        assert!(local.exists() && shared.exists());
        db.subsume_checkpoint(2)?;
        assert!(!local.exists() && !shared.exists());
        assert_eq!(f.uploads(), 2);
        db.subsume_checkpoint(4)?;
        db.subsume_checkpoint(4)?;
        assert_eq!(db.cleanup_expired_files()?, 0);
        for part in &remote(&four).shared_state {
            assert!(dir.join(&part.local_path).exists());
            assert!(path(&part.handle).exists());
        }
        assert_eq!(value(&mut db, 1)?.async_value().await?, Some(30));
        assert_eq!(value(&mut db, 2)?.async_value().await?, Some(20));
        Ok(())
    })
}

#[test]
fn abort_and_out_of_order_completion_do_not_publish_unconfirmed_uploads_or_lose_writes(
) -> Result<()> {
    run(async {
        let f = Fixture::new();
        let mut db = f.db("db", vec![])?;
        let v = value(&mut db, 1)?;
        v.async_update(10).await?;
        let one = f.snapshot(&mut db, 1).await?;
        db.notify_checkpoint_complete(1)?;
        v.async_update(20).await?;
        let two = f.snapshot(&mut db, 2).await?;
        let cut = db.sync_prepare_resources(3)?;
        v.async_update(30).await?;
        let three = f.finish(&db, cut, 3, 0).await?;
        let pending = remote(&two).shared_state.last().unwrap();
        let retry = remote(&three).shared_state.last().unwrap();
        assert_ne!(pending.local_path, retry.local_path);
        assert_ne!(path(&pending.handle), path(&retry.handle));
        assert_eq!(f.uploads(), 3);
        assert_eq!(
            three.checkpointed_size(),
            retry.handle.state_size() + remote(&three).meta_state_handle.state_size()
        );
        db.notify_checkpoint_aborted(2)?;
        assert!(!path(&pending.handle).exists());
        assert!(!path(&remote(&two).meta_state_handle).exists());
        assert!(!db.local_db_path().join(&pending.local_path).exists());
        assert!(path(&retry.handle).exists());
        assert!(db.local_db_path().join(&retry.local_path).exists());
        assert_eq!(v.async_value().await?, Some(30));
        db.notify_checkpoint_complete(3)?;
        db.notify_checkpoint_complete(2)?;
        db.notify_checkpoint_aborted(3)?;
        db.dispose()?;

        let mut db = f.db("db", vec![])?;
        let v = value(&mut db, 1)?;
        assert_eq!(v.async_value().await?, Some(30));
        let four = f.snapshot(&mut db, 4).await?;
        db.notify_checkpoint_complete(4)?;
        for (checkpoint, expected) in [(one, 10), (three, 20), (four, 30)] {
            let mut restored = f.db(&format!("cut-{expected}"), vec![checkpoint])?;
            assert_eq!(
                value(&mut restored, 1)?.async_value().await?,
                Some(expected)
            );
        }
        v.async_clear().await?;
        let five = f.snapshot(&mut db, 5).await?;
        db.notify_checkpoint_aborted(5)?;
        let six = f.snapshot(&mut db, 6).await?;
        let seven = f.snapshot(&mut db, 7).await?;
        db.notify_checkpoint_complete(7)?;
        db.notify_checkpoint_complete(6)?;
        for abandoned in [five, six] {
            let part = remote(&abandoned).shared_state.last().unwrap();
            assert!(!path(&part.handle).exists());
            assert!(!db.local_db_path().join(&part.local_path).exists());
        }
        let mut restored = f.db("cleared", vec![seven])?;
        assert_eq!(value(&mut restored, 1)?.async_value().await?, None);
        Ok(())
    })
}

#[test]
fn remote_restart_rescale_and_full_import_only_keep_owned_groups() -> Result<()> {
    run(async {
        let f = Fixture::new();
        let mut db = f.db("db", vec![])?;
        let v = value(&mut db, 1)?;
        for group in 0..8 {
            select(&mut db, group);
            v.async_update(group).await?;
        }
        f.snapshot(&mut db, 1).await?;
        db.notify_checkpoint_complete(1)?;
        select(&mut db, 3);
        v.async_update(33).await?;
        select(&mut db, 5);
        v.async_clear().await?;
        let handle = f.snapshot(&mut db, 2).await?;
        db.notify_checkpoint_complete(2)?;
        db.dispose()?;
        fs::remove_dir_all(f.root.join("db"))?;

        let mut restarted = f.db("fresh", vec![handle.clone()])?;
        let v = value(&mut restarted, 1)?;
        select(&mut restarted, 3);
        assert_eq!(v.async_value().await?, Some(33));
        v.async_update(333).await?;
        let continued = f.snapshot(&mut restarted, 3).await?;
        restarted.notify_checkpoint_complete(3)?;
        assert_eq!(
            remote(&continued).backend_identifier,
            remote(&handle).backend_identifier
        );
        assert_eq!(f.uploads(), 3);
        assert_eq!(
            continued.checkpointed_size(),
            remote(&continued).meta_state_handle.state_size()
                + remote(&continued)
                    .shared_state
                    .last()
                    .unwrap()
                    .handle
                    .state_size()
        );

        let mut source = remote(&continued).clone();
        source.private_state.push(source.shared_state.remove(0));
        source.shared_state.reverse();
        let mut split = f.open("split", range(2, 5), true, vec![Arc::new(source)])?;
        let v = value(&mut split, 1)?;
        for (group, expected) in [(2, Some(2)), (3, Some(333)), (4, Some(4)), (5, None)] {
            select(&mut split, group);
            assert_eq!(v.async_value().await?, expected);
        }
        select(&mut split, 1);
        assert_eq!(
            v.async_update(42).await.unwrap_err().code(),
            ErrorCode::State
        );
        select(&mut split, 2);
        v.async_clear().await?;
        select(&mut split, 4);
        v.async_update(44).await?;
        let narrowed = f.snapshot(&mut split, 4).await?;
        split.notify_checkpoint_complete(4)?;
        let mut expanded = f.db("expanded", vec![narrowed])?;
        let v = value(&mut expanded, 1)?;
        for group in 0..8 {
            select(&mut expanded, group);
            assert_eq!(
                v.async_value().await?,
                match group {
                    3 => Some(333),
                    4 => Some(44),
                    _ => None,
                }
            );
        }

        // Both directions of mode switching, including a merged rescale.
        let mut left = f.open("left", range(0, 3), true, vec![handle.clone()])?;
        let mut right = f.open("right", range(4, 7), false, vec![handle])?;
        let left = f.snapshot(&mut left, 5).await?;
        let right = f.snapshot(&mut right, 5).await?;
        assert!(right.as_key_groups().is_some());
        let mut merged = f.db("merged", vec![left.clone(), right])?;
        let v = value(&mut merged, 1)?;
        for group in 0..8 {
            select(&mut merged, group);
            assert_eq!(
                v.async_value().await?,
                match group {
                    3 => Some(33),
                    5 => None,
                    _ => Some(group),
                }
            );
        }
        assert!(f.db("invalid", vec![left.clone(), left]).is_err());
        Ok(())
    })
}

fn tamper(file: &Path) -> Result<Vec<u8>> {
    let original = fs::read(file)?;
    let mut damaged = original.clone();
    damaged[0] ^= 0x80;
    fs::write(file, damaged)?;
    Ok(original)
}

#[test]
fn local_and_remote_crc_failures_cannot_replace_a_good_commit() -> Result<()> {
    run(async {
        let f = Fixture::new();
        let mut db = f.db("db", vec![])?;
        let v = value(&mut db, 1)?;
        v.async_update(7).await?;
        let handle = f.snapshot(&mut db, 1).await?;
        db.notify_checkpoint_complete(1)?;
        v.async_update(8).await?;
        let dir = db.local_db_path().to_owned();
        db.dispose()?;
        let checkpoint = remote(&handle);
        let part = &checkpoint.shared_state[0];
        for file in [dir.join("MANIFEST"), dir.join(&part.local_path)] {
            let bytes = tamper(&file)?;
            let err = f.db("db", vec![]).err().unwrap();
            assert_eq!(err.code(), ErrorCode::Checkpoint);
            assert!(err.message.contains("CRC32"));
            fs::write(file, bytes)?;
        }
        for file in [path(&checkpoint.meta_state_handle), path(&part.handle)] {
            let bytes = tamper(file)?;
            let err = f.db("db", vec![handle.clone()]).err().unwrap();
            assert_eq!(err.code(), ErrorCode::Checkpoint);
            assert!(err.message.contains("CRC32"));
            fs::write(file, bytes)?;
            let mut reopened = f.db("db", vec![])?;
            assert_eq!(value(&mut reopened, 1)?.async_value().await?, Some(8));
        }
        let mut invalid = checkpoint.clone();
        invalid.shared_state[0].local_path = "../MANIFEST".into();
        assert!(f.db("db", vec![Arc::new(invalid)]).is_err());
        let mut invalid = checkpoint.clone();
        invalid.checkpoint_id += 1;
        assert!(f.db("db", vec![Arc::new(invalid)]).is_err());
        Ok(())
    })
}

#[test]
fn failed_commits_and_partial_uploads_leave_the_journal_retryable() -> Result<()> {
    run(async {
        let f = Fixture::new();
        let mut db = f.db("db", vec![])?;
        let v = value(&mut db, 1)?;
        v.async_update(7).await?;
        let dir = db.local_db_path().to_owned();
        let moved = f.root.join("moved");
        fs::rename(&dir, &moved)?;
        assert_eq!(v.async_update(8).await.unwrap_err().code(), ErrorCode::Io);
        assert_eq!(v.async_value().await?, Some(7));
        fs::rename(moved, &dir)?;
        // Shared upload succeeds, then exclusive metadata creation fails.
        fs::write(f.root.join("chk-1"), b"file")?;
        assert!(f.snapshot(&mut db, 1).await.is_err());
        assert_eq!(f.uploads(), 0);
        assert!(db.notify_checkpoint_complete(1).is_err());
        db.notify_checkpoint_aborted(1)?;
        assert_eq!(fs::read_dir(&dir)?.count(), 1);
        let two = f.snapshot(&mut db, 2).await?;
        db.dispose()?;
        // The upload was registered on disk but never confirmed.
        let mut db = f.db("db", vec![])?;
        assert_eq!(value(&mut db, 1)?.async_value().await?, Some(7));
        let three = f.snapshot(&mut db, 3).await?;
        assert_eq!(three.state_size(), three.checkpointed_size());
        assert_eq!(f.uploads(), 2);
        db.notify_checkpoint_complete(3)?;
        assert_eq!(f.uploads(), 1);
        assert!(!path(&remote(&two).shared_state[0].handle).exists());
        let mut restored = f.db("fresh", vec![three])?;
        assert_eq!(value(&mut restored, 1)?.async_value().await?, Some(7));
        Ok(())
    })
}

#[test]
fn empty_and_inline_snapshots_reopen_without_shared_uploads() -> Result<()> {
    run(async {
        let f = Fixture::new();
        let mut db = f.db("db", vec![])?;
        let empty = f.snapshot(&mut db, 1).await?;
        assert!(remote(&empty).shared_state.is_empty());
        db.notify_checkpoint_complete(1)?;
        value(&mut db, 1)?.async_update(7).await?;
        let frozen = db.sync_prepare_resources(2)?;
        let inline = f.finish(&db, frozen, 2, 4096).await?;
        assert!(matches!(
            remote(&inline).meta_state_handle,
            StreamStateHandle::Inline(_)
        ));
        db.notify_checkpoint_complete(2)?;
        db.dispose()?;
        let mut reopened = f.db("db", vec![])?;
        let next = f.snapshot(&mut reopened, 3).await?;
        assert_eq!(
            next.checkpointed_size(),
            remote(&next).meta_state_handle.state_size()
        );
        assert!(matches!(
            remote(&next).shared_state[0].handle,
            StreamStateHandle::Inline(_)
        ));
        assert!(!f.root.join("shared").exists());
        let mut restored = f.db("fresh", vec![next])?;
        assert_eq!(value(&mut restored, 1)?.async_value().await?, Some(7));
        Ok(())
    })
}

#[test]
fn delayed_snapshot_future_cannot_claim_a_retry_or_overwrite_a_reopened_database() -> Result<()> {
    run(async {
        let f = Fixture::new();
        let mut db = f.db("db", vec![])?;
        let v = value(&mut db, 1)?;
        v.async_update(1).await?;
        let first = db.sync_prepare_resources(1)?;
        let delayed = f.finish(&db, first, 1, 0);
        db.notify_checkpoint_aborted(1)?;
        v.async_update(2).await?;
        let retry = db.sync_prepare_resources(1)?;
        assert!(delayed.await.is_err());
        let handle = f.finish(&db, retry, 1, 0).await?;
        db.notify_checkpoint_complete(1)?;
        let mut restored = f.db("fresh", vec![handle])?;
        assert_eq!(value(&mut restored, 1)?.async_value().await?, Some(2));

        let second = db.sync_prepare_resources(2)?;
        let delayed = f.finish(&db, second, 2, 0);
        db.dispose()?;
        let mut reopened = f.db("db", vec![])?;
        value(&mut reopened, 1)?.async_update(3).await?;
        assert!(delayed.await.is_err());
        reopened.dispose()?;
        let mut reopened = f.db("db", vec![])?;
        assert_eq!(value(&mut reopened, 1)?.async_value().await?, Some(3));
        Ok(())
    })
}

#[test]
fn completion_after_reopen_reuses_the_cut_and_preserves_later_mutations() -> Result<()> {
    run(async {
        let f = Fixture::new();
        let mut db = f.db("db", vec![])?;
        let views = Views::new(&mut db)?;
        views.list.async_update((0..2048).collect()).await?;
        views.value.async_update(1).await?;
        let one = f.snapshot(&mut db, 1).await?;
        views.value.async_update(2).await?;
        db.dispose()?;

        let mut db = f.db("db", vec![])?;
        db.notify_checkpoint_complete(1)?;
        let two = f.snapshot(&mut db, 2).await?;
        assert_eq!(remote(&two).shared_state.len(), 2);
        assert_eq!(
            path(&remote(&two).shared_state[0].handle),
            path(&remote(&one).shared_state[0].handle)
        );
        assert!(two.checkpointed_size() < 512);
        db.dispose()?;

        let mut db = f.db("db", vec![])?;
        db.notify_checkpoint_complete(2)?;
        let three = f.snapshot(&mut db, 3).await?;
        assert_eq!(f.uploads(), 2);
        assert_eq!(
            three.checkpointed_size(),
            remote(&three).meta_state_handle.state_size()
        );
        let mut restored = f.db("fresh", vec![three])?;
        let views = Views::new(&mut restored)?;
        assert_eq!(views.value.async_value().await?, Some(2));
        assert_eq!(
            collect(views.list.async_get().await?).await?,
            (0..2048).collect::<Vec<_>>()
        );
        Ok(())
    })
}

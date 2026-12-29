use flink_core::{
    state::v2, AggregateFunction, IntSerializer, KeyGroupRange, KeyGroupRangeAssignment,
    LongSerializer, OperatorID, Serializer, StateFuture, StateItems,
};
use flink_state::{
    runtime, AsyncKeyedStateBackend, AsyncStateBackend, BarrierOptions, Bytes, CheckpointBarrier,
    EpochId, FsCheckpointStreamFactory, KeyedBackendParameters, KeyedStateHandle, MemoryManager,
    RecordContext, SnapshotResult, SnapshotStrategy, StateExecutor, StateRequest,
    StateRequestContainer, StateRequestHandler, StateRequestType, StreamStateHandle,
};
use flink_state_forst::{
    ForStKeyedStateBackend, ForStStateBackend, ForStStateExecutor, ForStStateRequestClassifier,
    ForStStorage, LocalForStFactory, LocalForStKeyedStateBackend,
};
use rh_common_error::{ErrorCode, Result};
use rh_common_fs::{FileSystem, FsPath, LocalFileSystem};
use std::{
    fs,
    future::poll_fn,
    sync::{Arc, Mutex},
    task::Poll,
};

fn int() -> Serializer<i32> {
    Arc::new(IntSerializer)
}

fn record(key: i32) -> Arc<RecordContext<i32>> {
    Arc::new(RecordContext::new(
        Arc::new(()),
        key,
        KeyGroupRangeAssignment::assign_to_key_group(&key, 8).unwrap(),
        EpochId(0),
        0,
    ))
}

struct Fixture {
    root: FsPath,
    operator: OperatorID,
}

impl Fixture {
    fn new() -> Self {
        let operator = OperatorID::new();
        Self {
            root: FsPath::new(env!("CARGO_MANIFEST_DIR")).join(format!(".test-{operator}")),
            operator,
        }
    }

    fn open(
        &self,
        restore_handles: Vec<Arc<dyn KeyedStateHandle>>,
    ) -> Result<LocalForStKeyedStateBackend<i32>> {
        self.open_range(KeyGroupRange::new(0, 7)?, restore_handles)
    }

    fn open_range(
        &self,
        key_group_range: KeyGroupRange,
        restore_handles: Vec<Arc<dyn KeyedStateHandle>>,
    ) -> Result<LocalForStKeyedStateBackend<i32>> {
        let backend = ForStStateBackend {
            storage: ForStStorage {
                local_base_path: self.root.join("local"),
                remote_base_path: self.root.join("remote"),
                remote_fs: Arc::new(LocalFileSystem),
            },
            memory: Default::default(),
            factory: LocalForStFactory,
        };
        backend.create_async_keyed_state_backend(KeyedBackendParameters {
            operator_id: self.operator,
            key_group_range,
            max_parallelism: 8,
            key_serializer: int(),
            memory_manager: Arc::new(MemoryManager::new(4096)),
            restore_handles,
        })
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = LocalFileSystem.delete(&self.root, true);
    }
}

struct Handler {
    executor: ForStStateExecutor<i32>,
    pending: Mutex<ForStStateRequestClassifier<i32>>,
    current: Mutex<Arc<RecordContext<i32>>>,
    submitted: Mutex<Vec<StateRequestType>>,
}

impl Handler {
    fn bind(backend: &mut LocalForStKeyedStateBackend<i32>, key: i32) -> Result<Arc<Self>> {
        let context = record(key);
        backend.switch_context(Some(context.clone()));
        let handler = Arc::new(Self {
            executor: backend.create_state_executor()?,
            pending: Mutex::default(),
            current: Mutex::new(context),
            submitted: Mutex::default(),
        });
        backend.setup(handler.clone())?;
        Ok(handler)
    }

    fn switch(&self, backend: &mut LocalForStKeyedStateBackend<i32>, key: i32) {
        let context = record(key);
        backend.switch_context(Some(context.clone()));
        *self.current.lock().unwrap() = context;
    }

    async fn flush(&self) -> Result<()> {
        let batch = std::mem::take(&mut *self.pending.lock().unwrap());
        assert!(
            !batch.is_empty(),
            "pending response did not enqueue a request"
        );
        self.executor.execute_batch_requests(batch).await
    }

    // Polling a composed future may immediately enqueue another request.
    async fn drive<T>(&self, mut response: StateFuture<T>) -> Result<T> {
        loop {
            let polled = poll_fn(|cx| Poll::Ready(response.as_mut().poll(cx))).await;
            if let Poll::Ready(reply) = polled {
                return reply;
            }
            self.flush().await?;
        }
    }
}

impl StateRequestHandler<i32> for Handler {
    fn handle_request(&self, request: StateRequest<i32>) -> Result<()> {
        assert!(!request.sync);
        self.submitted.lock().unwrap().push(request.request_type);
        self.pending.lock().unwrap().offer(request)
    }
    fn handle_request_sync(&self, request: StateRequest<i32>) -> Result<()> {
        assert!(request.sync);
        self.executor.execute_request_sync(request)
    }
    fn set_current_namespace_for_state(&self, state_id: &str, namespace: Bytes) -> Result<()> {
        self.current
            .lock()
            .unwrap()
            .set_namespace(state_id, namespace);
        Ok(())
    }
}

async fn collect<T: Send + 'static>(items: StateItems<T>) -> Result<Vec<T>> {
    let data = Arc::new(Mutex::new(Vec::new()));
    let target = data.clone();
    items
        .on_next(Box::new(move |item| {
            target.lock().unwrap().push(item);
            Box::pin(async { Ok(()) })
        }))
        .await?;
    Ok(Arc::into_inner(data).unwrap().into_inner().unwrap())
}

#[test]
fn async_crud_batch_order_and_sync_views() -> Result<()> {
    runtime::Builder::new_current_thread()
        .build()?
        .block_on(async {
            let fixture = Fixture::new();
            let mut backend = fixture.open(vec![])?;
            let desc = v2::ValueStateDescriptor::new("v", int());
            let value = backend.get_value_state(1, int(), &desc)?;
            assert!(value.async_value().await.is_err());
            let handler = Handler::bind(&mut backend, 42)?;
            let other = backend.get_value_state(2, int(), &desc)?;
            let list =
                backend.get_list_state(1, int(), &v2::ListStateDescriptor::new("l", int()))?;
            let map =
                backend.get_map_state(1, int(), &v2::MapStateDescriptor::new("m", int(), int()))?;

            let missing = value.async_value();
            let update = value.async_update(10);
            let read = value.async_value();
            let add = list.async_add(11);
            let insert = map.async_put(2, 20);
            let view = map.async_entries();
            handler.switch(&mut backend, 43);
            handler.flush().await?;
            assert_eq!(missing.await?, None);
            update.await?;
            assert_eq!(read.await?, Some(10));
            add.await?;
            insert.await?;
            assert_eq!(collect(view.await?).await?, [(2, 20)]);
            assert_eq!(value.value()?, None);
            assert!(list.get()?.is_empty());
            assert!(map.is_empty()?);
            handler.switch(&mut backend, 42);
            assert_eq!(other.value()?, None);
            other.update(22)?;
            let before = value.async_value();
            handler.set_current_namespace_for_state(
                "v",
                Bytes::copy_from_slice(&2i32.to_be_bytes()),
            )?;
            assert_eq!(handler.drive(before).await?, Some(10));
            assert_eq!(handler.drive(value.async_value()).await?, Some(22));
            handler.drive(value.async_clear()).await?;
            assert_eq!(other.value()?, None);
            handler.switch(&mut backend, 42);
            assert_eq!(value.value()?, Some(10));
            value.update(15)?;
            assert_eq!(handler.drive(value.async_value()).await?, Some(15));

            assert_eq!(list.get()?, [11]);
            handler.drive(list.async_add_all(vec![12, 13])).await?;
            assert_eq!(
                collect(handler.drive(list.async_get()).await?).await?,
                [11, 12, 13]
            );
            handler.drive(list.async_update(vec![7, 8])).await?;
            assert_eq!(list.get()?, [7, 8]);
            list.add(9)?;
            list.add_all(vec![10, 11])?;
            assert_eq!(list.get()?, [7, 8, 9, 10, 11]);
            list.update(vec![3])?;
            handler.drive(list.async_clear()).await?;
            assert!(handler.drive(list.async_get()).await?.is_empty());

            handler
                .drive(map.async_put_all(vec![(1, 10), (3, 30)]))
                .await?;
            assert!(!handler.drive(map.async_is_empty()).await?);
            assert!(handler.drive(map.async_contains(2)).await?);
            assert_eq!(handler.drive(map.async_get(1)).await?, Some(10));
            assert_eq!(
                collect(handler.drive(map.async_keys()).await?).await?,
                [1, 2, 3]
            );
            assert_eq!(
                collect(handler.drive(map.async_values()).await?).await?,
                [10, 20, 30]
            );
            handler.drive(map.async_remove(2)).await?;
            assert_eq!(handler.drive(map.async_get(2)).await?, None);
            assert_eq!(map.entries()?, [(1, 10), (3, 30)]);
            assert!(!map.contains(&2)?);
            map.put(2, 20)?;
            map.put_all(vec![(4, 40)])?;
            map.remove(&1)?;
            assert_eq!(map.get(&2)?, Some(20));
            assert_eq!(map.keys()?, [2, 3, 4]);
            assert_eq!(map.values()?, [20, 30, 40]);
            handler.drive(map.async_clear()).await?;
            assert!(map.is_empty()?);
            backend.switch_context(None);
            assert!(value.value().is_err());
            assert!(value.async_update(99).await.is_err());
            backend.dispose()?;
            assert!(value.async_value().await.is_err());
            Ok(())
        })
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

#[test]
fn appending_pipeline_keeps_the_initial_record_and_namespace() -> Result<()> {
    runtime::Builder::new_current_thread()
        .build()?
        .block_on(async {
            let fixture = Fixture::new();
            let mut backend = fixture.open(vec![])?;
            let handler = Handler::bind(&mut backend, 42)?;
            let reduce = backend.get_reducing_state(
                1,
                int(),
                &v2::ReducingStateDescriptor::new("reduce", int(), Arc::new(|a, b| Ok(a + b))),
            )?;
            let aggregate = backend.get_aggregating_state(
                1,
                int(),
                &v2::AggregatingStateDescriptor::new(
                    "sum",
                    Arc::new(LongSerializer),
                    Arc::new(Sum),
                ),
            )?;
            assert_eq!(reduce.get()?, None);
            reduce.add(1)?;
            let add = reduce.async_add(2);
            handler.set_current_namespace_for_state(
                "reduce",
                Bytes::copy_from_slice(&3i32.to_be_bytes()),
            )?;
            handler.switch(&mut backend, 43);
            handler.drive(add).await?;
            assert_eq!(reduce.get()?, None);
            handler.switch(&mut backend, 42);
            assert_eq!(handler.drive(reduce.async_get()).await?, Some(3));
            assert_eq!(aggregate.get()?, None);
            handler.drive(aggregate.async_add(100)).await?;
            aggregate.add(-30)?;
            assert_eq!(
                handler.drive(aggregate.async_get()).await?.as_deref(),
                Some("70")
            );
            use StateRequestType::*;
            assert_eq!(
                *handler.submitted.lock().unwrap(),
                [
                    ReducingGet,
                    ReducingAdd,
                    ReducingGet,
                    AggregatingGet,
                    AggregatingAdd,
                    AggregatingGet
                ]
            );
            reduce.clear()?;
            handler.drive(aggregate.async_clear()).await?;
            assert_eq!(reduce.get()?, None);
            assert_eq!(aggregate.get()?, None);
            Ok(())
        })
}

#[test]
fn durable_reopen_and_explicit_snapshot_restore_replace_later_writes() -> Result<()> {
    runtime::Builder::new_current_thread()
        .build()?
        .block_on(async {
            let fixture = Fixture::new();
            let desc = v2::ValueStateDescriptor::new("v", int());
            let list_desc = v2::ListStateDescriptor::new("l", int());
            let map_desc = v2::MapStateDescriptor::new("m", int(), int());
            let mut backend = fixture.open(vec![])?;
            let handler = Handler::bind(&mut backend, 42)?;
            let value = backend.get_value_state(0, int(), &desc)?;
            let list = backend.get_list_state(0, int(), &list_desc)?;
            let map = backend.get_map_state(0, int(), &map_desc)?;
            handler.drive(value.async_update(10)).await?;
            list.add_all(vec![3, 4])?;
            map.put(1, 2)?;
            let frozen = backend.sync_prepare_resources(5)?;
            value.update(20)?;
            map.remove(&1)?;
            list.clear()?;
            let storage = backend.storage();
            let factory = Arc::new(FsCheckpointStreamFactory::new(
                storage.remote_fs.clone(),
                storage.remote_base_path.join("chk-5"),
                storage.remote_base_path.join("shared"),
                32,
                0,
            ));
            let barrier = CheckpointBarrier {
                id: 5,
                timestamp: 0,
                options: BarrierOptions::Aligned,
            };
            let SnapshotResult::Snapshot {
                job_manager_owned_snapshot: handle,
                ..
            } = backend.async_snapshot(frozen, barrier, factory).await?
            else {
                panic!("missing snapshot")
            };
            let StreamStateHandle::File { path, .. } = &handle.as_key_groups().unwrap().delegate
            else {
                panic!("missing remote file")
            };
            assert!(path
                .as_path()
                .starts_with(storage.remote_base_path.as_path()));
            backend.dispose()?;
            let mut restarted = fixture.open(vec![])?;
            Handler::bind(&mut restarted, 42)?;
            assert_eq!(
                restarted.get_value_state(0, int(), &desc)?.value()?,
                Some(20)
            );
            assert!(restarted.get_map_state(0, int(), &map_desc)?.is_empty()?);
            restarted.dispose()?;
            let mut restored = fixture.open(vec![handle.clone()])?;
            let handler = Handler::bind(&mut restored, 42)?;
            let value = restored.get_value_state(0, int(), &desc)?;
            assert_eq!(handler.drive(value.async_value()).await?, Some(10));
            assert_eq!(
                restored.get_list_state(0, int(), &list_desc)?.get()?,
                [3, 4]
            );
            assert_eq!(
                restored.get_map_state(0, int(), &map_desc)?.entries()?,
                [(1, 2)]
            );
            restored.dispose()?;
            let group = record(42).key_group;
            let mut split =
                fixture.open_range(KeyGroupRange::new(group, group)?, vec![handle.clone()])?;
            let handler = Handler::bind(&mut split, 42)?;
            let value = split.get_value_state(0, int(), &desc)?;
            assert_eq!(value.value()?, Some(10));
            let other = (0..100)
                .find(|key| record(*key).key_group != group)
                .unwrap();
            handler.switch(&mut split, other);
            assert!(value.update(99).is_err());
            let mut bytes = fs::read(path.as_path())?;
            *bytes.last_mut().unwrap() ^= 0x80;
            fs::write(path.as_path(), bytes)?;
            assert_eq!(
                fixture.open(vec![handle]).err().unwrap().code(),
                ErrorCode::Checkpoint
            );
            // A rejected remote restore cannot invalidate the last committed local image.
            let mut reopened = fixture.open(vec![])?;
            Handler::bind(&mut reopened, 42)?;
            assert_eq!(
                reopened.get_value_state(0, int(), &desc)?.value()?,
                Some(10)
            );
            Ok(())
        })
}

#[test]
fn executor_completes_individual_errors_and_does_not_publish_failed_commits() -> Result<()> {
    runtime::Builder::new_current_thread()
        .build()?
        .block_on(async {
            let fixture = Fixture::new();
            let mut backend = fixture.open(vec![])?;
            let handler = Handler::bind(&mut backend, 42)?;
            let value =
                backend.get_value_state(0, int(), &v2::ValueStateDescriptor::new("v", int()))?;
            value.update(7)?;
            let (malformed, error) = StateRequest::new(
                record(42),
                Some("map".into()),
                StateRequestType::MapPut,
                Some(Bytes::from_static(&[0])),
            );
            handler.handle_request(malformed)?;
            let other = value.async_value();
            assert!(handler.flush().await.is_err());
            assert!(error.await.is_err());
            assert_eq!(other.await?, Some(7));

            let invalid_context = Arc::new(RecordContext::new(Arc::new(()), 42, -1, EpochId(0), 0));
            let (request, error) = StateRequest::new(
                invalid_context,
                Some("v".into()),
                StateRequestType::ValueGet,
                None,
            );
            assert!(handler.executor.execute_request_sync(request).is_err());
            assert_eq!(error.await.unwrap_err().code(), ErrorCode::State);

            // Remove the directory so creating the temporary image fails.
            LocalFileSystem.delete(&backend.storage().local_base_path, true)?;
            let failed = value.async_update(99);
            assert!(handler.flush().await.is_err());
            assert_eq!(failed.await.unwrap_err().code(), ErrorCode::Io);
            assert_eq!(value.value()?, Some(7));
            handler.executor.shutdown()?;
            let after_shutdown = value.async_value();
            assert!(handler.flush().await.is_err());
            assert_eq!(after_shutdown.await.unwrap_err().code(), ErrorCode::State);
            Ok(())
        })
}

#[test]
fn inline_checkpoint_interoperates_with_heap_state_in_both_directions() -> Result<()> {
    use flink_core::state::v1;
    use flink_state::{HashMapStateBackend, KeyedStateBackend, StateBackend};

    runtime::Builder::new_current_thread()
        .build()?
        .block_on(async {
            let fixture = Fixture::new();
            let mut backend = fixture.open(vec![])?;
            let handler = Handler::bind(&mut backend, 42)?;
            let desc = v2::ListStateDescriptor::new("events", int());
            let events = backend.get_list_state(3, int(), &desc)?;
            handler.drive(events.async_add_all(vec![1, 2])).await?;
            let factory = Arc::new(FsCheckpointStreamFactory::new(
                Arc::new(LocalFileSystem),
                fixture.root.join("chk"),
                fixture.root.join("shared"),
                0,
                4096,
            ));
            let barrier = CheckpointBarrier {
                id: 1,
                timestamp: 0,
                options: BarrierOptions::Aligned,
            };
            let frozen = backend.sync_prepare_resources(1)?;
            let SnapshotResult::Snapshot {
                job_manager_owned_snapshot: handle,
                ..
            } = backend
                .async_snapshot(frozen, barrier, factory.clone())
                .await?
            else {
                panic!("missing ForSt checkpoint")
            };
            assert!(matches!(
                handle.as_key_groups().unwrap().delegate,
                StreamStateHandle::Inline(_)
            ));
            backend.dispose()?;
            let mut heap = HashMapStateBackend::default().create_keyed_state_backend(
                KeyedBackendParameters {
                    operator_id: fixture.operator,
                    key_group_range: KeyGroupRange::new(0, 7)?,
                    max_parallelism: 8,
                    key_serializer: int(),
                    memory_manager: Arc::new(MemoryManager::new(4096)),
                    restore_handles: vec![handle],
                },
            )?;
            heap.set_current_key(42)?;
            let events =
                heap.get_list_state(3, int(), &v1::ListStateDescriptor::new("events", int()))?;
            assert_eq!(events.get()?, [1, 2]);
            events.add(3)?;
            let frozen = heap.sync_prepare_resources(2)?;
            let SnapshotResult::Snapshot {
                job_manager_owned_snapshot: handle,
                ..
            } = heap
                .async_snapshot(frozen, CheckpointBarrier { id: 2, ..barrier }, factory)
                .await?
            else {
                panic!("missing heap checkpoint")
            };
            let mut restored = fixture.open(vec![handle])?;
            let handler = Handler::bind(&mut restored, 42)?;
            let events = restored.get_list_state(3, int(), &desc)?;
            assert_eq!(
                collect(handler.drive(events.async_get()).await?).await?,
                [1, 2, 3]
            );
            Ok(())
        })
}

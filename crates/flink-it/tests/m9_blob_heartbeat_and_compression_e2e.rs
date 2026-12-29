//! M9 acceptance over WebHDFS, fenced TCP RPC and the TCP shuffle wire format.
mod m7;

use flink_core::JobID;
use flink_filesystems::{crypto::sha256, FileSystemRegistry, WebHdfsConfig};
use flink_runtime_control::{
    BlobServer, BlobServerConfig, BlobStore, BlobType, DistributedJobSpec, FileSystemBlobStore,
};
use m7::remote_fs_mock_server::{http_request, MockServer, Protocol};
use rh_common_error::ErrorCode;
use std::{fs, path::PathBuf, sync::Arc, time::Duration};
use tokio::time::timeout;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

struct CacheDir(PathBuf);

impl Drop for CacheDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn counter_job() -> DistributedJobSpec {
    DistributedJobSpec {
        job_id: JobID::new(),
        name: "m9-checkpointed-counter".into(),
        parallelism: 1,
        target_count: 200,
        step_delay_ms: 5,
    }
}

#[tokio::test]
async fn webhdfs_blob_restart_lru_and_job_cleanup() -> TestResult {
    let hdfs = MockServer::start(Protocol::WebHdfs).await?;
    let registry = FileSystemRegistry::new();
    registry.register_hdfs(WebHdfsConfig {
        endpoint: format!("http://{}", hdfs.addr),
        delegation_token: Some("m9-test".into()),
        ..Default::default()
    })?;
    let cache = CacheDir(std::env::temp_dir().join(format!("m9-blob-{}", JobID::new())));
    let config = BlobServerConfig::new(&cache.0, 2 << 20, 2);
    let open_store =
        || FileSystemBlobStore::new(&registry, "hdfs://namenode/m9/blobs").map(Arc::new);
    let graph = counter_job().job_graph();
    let job = graph.job_id;
    let graph_bytes = serde_json::to_vec(&graph)?;
    let jar = b"PK\x03\x04user-dependency.jar".repeat(512);
    let metadata = b"operator=counter;key-group=0123;offset=00064000\n".repeat(24 * 1024);

    let server = BlobServer::new(config.clone(), open_store()?)?;
    let graph_key = server.put_job_graph(&graph).await?;
    let jar_key = server.put_permanent(job, jar.clone()).await?;
    let local_jar = server.get_file(job, jar_key).await?;
    // Touch the oldest entry. FIFO would evict the graph instead of the jar.
    let local_graph = server.get_file(job, graph_key).await?;
    let state_key = server.put_permanent(job, metadata.clone()).await?;
    assert_eq!(server.cache_entries(), 2);
    assert_eq!(
        server.cache_bytes(),
        (graph_bytes.len() + metadata.len()) as u64
    );
    assert!(local_graph.exists() && !local_jar.exists());
    let opens = || {
        hdfs.requests()
            .iter()
            .filter(|r| {
                r.path.ends_with(&jar_key.path_segment())
                    && r.query.get("op").is_some_and(|v| v == "OPEN")
            })
            .count()
    };
    let before = opens();
    assert_eq!(server.get_bytes(job, jar_key).await?, jar);
    assert_eq!(opens(), before + 1);
    assert!(local_jar.exists() && !local_graph.exists());
    server.close().await?;
    drop(server);
    fs::remove_dir_all(&cache.0)?;

    let store = open_store()?;
    let restarted = BlobServer::new(config, store.clone())?;
    assert_eq!(restarted.cache_entries(), 0);
    let blobs = [
        (graph_key, &graph_bytes),
        (jar_key, &jar),
        (state_key, &metadata),
    ];
    for (key, original) in blobs {
        let restored = restarted.get_bytes(job, key).await?;
        assert_eq!(key.blob_type, BlobType::Permanent);
        assert_eq!(key.hash, sha256(original));
        assert_eq!(sha256(&restored), key.hash);
        assert_eq!(&restored, original);
    }
    assert_eq!(
        serde_json::to_vec(&restarted.get_job_graph(job, graph_key).await?)?,
        graph_bytes
    );

    // Identical key in a second namespace catches cleanup keyed by digest alone.
    let other = JobID::new();
    store.put(Some(other), jar_key.into(), &jar).await?;
    let other_file = restarted.get_file(other, jar_key).await?;
    let job_file = restarted.get_file(job, jar_key).await?;
    assert!(job_file.exists() && other_file.exists());
    restarted.cleanup_job(job).await?;
    assert!(!job_file.parent().unwrap().exists());
    assert_eq!(restarted.cache_entries(), 1);
    let status = http_request(
        hdfs.addr,
        "GET",
        &format!("/webhdfs/v1/m9/blobs/job_{job}?op=GETFILESTATUS&delegation=m9-test"),
        &[],
        &[],
    )
    .await?;
    assert_eq!(status.status, 404);
    for (key, _) in blobs {
        assert!(store.get(Some(job), key.into()).await.is_err());
        assert!(restarted.get_bytes(job, key).await.is_err());
    }
    assert_eq!(fs::read(&other_file)?, jar);
    assert_eq!(store.get(Some(other), jar_key.into()).await?, jar);
    assert_eq!(restarted.get_bytes(other, jar_key).await?, jar);
    restarted.close().await?;
    hdfs.shutdown().await?;
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn sigstop_taskmanager_recovers_from_checkpoint() -> TestResult {
    if let Ok(id) = std::env::var("FLINK_M9_TM_ID") {
        return heartbeat::worker(id).await;
    }
    timeout(Duration::from_secs(15), heartbeat::run()).await?
}

#[cfg(unix)]
mod heartbeat {
    use super::*;
    use flink_core::ResourceID;
    use flink_rpc::{RpcAction, RpcFaultInjector, RpcService, TcpRpcService};
    use flink_runtime_control::{
        ClusterLeaders, DistributedClusterClient, DistributedJobMaster, DistributedResourceManager,
        DistributedTaskExecutor, HeartbeatServicesImpl, JobMasterId, JobStatus, LeaderSessionID,
        ResourceManagerId, StandaloneCompletedCheckpointStore, FAILED_RPC_DETECTION_DISABLED,
    };
    use rh_common_error::{Result as FlinkResult, RhError};
    use std::{
        env,
        process::{Child, Command, Stdio},
        sync::atomic::{AtomicBool, Ordering},
    };
    use tokio::{
        sync::Notify,
        time::{interval, Instant},
    };

    const PERIOD: Duration = Duration::from_millis(30);
    const DEADLINE: Duration = Duration::from_millis(600);

    struct Worker(Child);

    impl Worker {
        fn launch(id: &ResourceID, port: u16) -> TestResult<Self> {
            Ok(Self(
                Command::new(env::current_exe()?)
                    .args([
                        "--exact",
                        "sigstop_taskmanager_recovers_from_checkpoint",
                        "--nocapture",
                    ])
                    .env("FLINK_M9_TM_ID", &id.resource_id)
                    .env("FLINK_M9_JM_PORT", port.to_string())
                    .stdout(Stdio::null())
                    .spawn()?,
            ))
        }

        fn signal(&self, signal: &str) -> std::io::Result<std::process::ExitStatus> {
            Command::new("kill")
                .arg(signal)
                .arg(self.0.id().to_string())
                .status()
        }
    }

    impl Drop for Worker {
        fn drop(&mut self) {
            let _ = self.signal("-CONT");
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    pub(super) async fn worker(id: String) -> TestResult {
        let rpc = Arc::new(TcpRpcService::bind("127.0.0.1", 0).await?);
        let addr = (
            [127, 0, 0, 1],
            env::var("FLINK_M9_JM_PORT")?.parse::<u16>()?,
        )
            .into();
        let leaders = ClusterLeaders::discover(&rpc, addr).await?;
        let _tm =
            DistributedTaskExecutor::start(rpc, ResourceID::new(id), 1, &leaders, PERIOD).await?;
        std::future::pending().await
    }

    // The JobMaster allocates a slot immediately on loss. Apply backpressure to
    // that notification until the new slot registers. All probes pass untouched.
    #[derive(Default)]
    struct Recovery {
        lost: Notify,
        registered: AtomicBool,
    }

    impl RpcFaultInjector for Recovery {
        fn before_call(&self, _: &str, method: &str) -> FlinkResult<RpcAction> {
            if method == "notify_task_executor_lost" && !self.registered.load(Ordering::Acquire) {
                self.lost.notify_one();
                return Err(RhError::new(
                    ErrorCode::Backpressure,
                    "waiting for replacement slot",
                ));
            }
            Ok(RpcAction::Pass)
        }
    }

    async fn wait_for_load(
        client: &DistributedClusterClient,
        id: &ResourceID,
        tasks: u32,
    ) -> TestResult {
        let mut poll = interval(PERIOD);
        loop {
            poll.tick().await;
            if let Some(report) = client.task_executor_heartbeat(id).await? {
                assert_eq!(&report.resource_id, id);
                if report.deployed_tasks == tasks {
                    return Ok(());
                }
            }
        }
    }

    pub(super) async fn run() -> TestResult {
        let recovery = Arc::new(Recovery::default());
        let mut rpc = TcpRpcService::bind("127.0.0.1", 0).await?;
        rpc.set_fault_injector(Some(recovery.clone()));
        let rpc = Arc::new(rpc);
        let rm = DistributedResourceManager::start_with_heartbeat_services(
            rpc.clone(),
            ResourceManagerId(LeaderSessionID([1; 16])),
            HeartbeatServicesImpl::new(PERIOD, DEADLINE, FAILED_RPC_DETECTION_DISABLED)?,
        )?;
        let jm = DistributedJobMaster::start(
            rpc.clone(),
            JobMasterId(LeaderSessionID([2; 16])),
            &rm.address,
            rm.id,
            Arc::new(StandaloneCompletedCheckpointStore::new(2)?),
        )
        .await?;
        let client = DistributedClusterClient::connect(&rpc, &jm.leaders).await?;
        let first = ResourceID::new("tm-1");
        let second = ResourceID::new("tm-2");
        let mut frozen = Worker::launch(&first, rpc.port())?;
        wait_for_load(&client, &first, 0).await?;
        let spec = counter_job();
        let expected = spec.target_count * (spec.target_count + 1) / 2;
        let job = client.submit_job(spec).await?;
        wait_for_load(&client, &first, 1).await?;
        let checkpoint = client.trigger_checkpoint(job).await?;
        assert_eq!(client.query_job_status(job).await?.failover_count, 0);
        assert!(frozen.signal("-STOP")?.success());
        let stopped = Instant::now();
        timeout(
            DEADLINE + Duration::from_millis(500),
            recovery.lost.notified(),
        )
        .await?;
        let elapsed = stopped.elapsed();
        assert!(frozen.0.try_wait()?.is_none());
        assert!(client.task_executor_heartbeat(&first).await?.is_none());
        assert!(client.list_task_executors().await?.is_empty());

        let replacement = Worker::launch(&second, rpc.port())?;
        assert_ne!(frozen.0.id(), replacement.0.id());
        wait_for_load(&client, &second, 0).await?;
        recovery.registered.store(true, Ordering::Release);
        wait_for_load(&client, &second, 1).await?;
        let mut poll = interval(PERIOD);
        let report = loop {
            poll.tick().await;
            let report = client.query_job_status(job).await?;
            if report.status.is_terminal() {
                break report;
            }
        };
        assert_eq!(report.status, JobStatus::Finished);
        assert_eq!(report.restored_from_checkpoint, Some(checkpoint));
        assert_eq!(report.failover_count, 1);
        assert_eq!(report.outputs, [(0, expected)].into());
        wait_for_load(&client, &second, 0).await?;
        let workers = client.list_task_executors().await?;
        assert_eq!(workers.len(), 1);
        assert_eq!(workers[0].resource_id, second);
        eprintln!("SIGSTOP pid={} eviction={elapsed:?} replacement={} checkpoint={checkpoint} output={expected}", frozen.0.id(), replacement.0.id());
        jm.shutdown().await?;
        rm.shutdown().await?;
        rpc.close().await?;
        Ok(())
    }
}

mod compression {
    use super::*;
    use flink_core::{
        AttemptNumber, Buffer, ExecutionAttemptID, ExecutionGraphID, ExecutionVertexID,
        IntermediateDataSetID, IntermediateResultPartitionID, JobVertexID, MemorySegment,
        ResultPartitionID, SubtaskIndex,
    };
    use flink_network::{
        BufferCompressor, BufferDataType, BufferDecompressor, CompressionCodec, CompressionConfig,
        InputChannelInfo, PartitionDescriptor, PartitionRequest, ResultPartitionType,
        ShuffleDescriptor, ShuffleEnvironment, TcpFrame, TcpShuffleEnvironment,
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    const LOCAL: &str = "127.0.0.1:0";

    // Capture the production BufferCompressor output before TcpFrame decodes it.
    async fn transfer(
        codec: CompressionCodec,
        data: &[u8],
        compressed: bool,
    ) -> TestResult<Vec<u8>> {
        let config = CompressionConfig {
            min_compression_ratio: 0.40,
            ..CompressionConfig::new(codec)
        };
        let env = TcpShuffleEnvironment::bind_with_compression(LOCAL, 1, data.len() + 4, 1, config)
            .await?;
        let producer_id = ExecutionAttemptID {
            execution_graph_id: ExecutionGraphID::new(),
            execution_vertex_id: ExecutionVertexID {
                job_vertex_id: JobVertexID::new(),
                subtask_index: SubtaskIndex(0),
            },
            attempt_number: AttemptNumber(0),
        };
        let partition_id = ResultPartitionID {
            producer_id,
            partition_id: IntermediateResultPartitionID {
                intermediate_data_set_id: IntermediateDataSetID::new(),
                partition_number: 0,
            },
        };
        let descriptor = ShuffleDescriptor {
            partition: PartitionDescriptor {
                partition_id,
                partition_type: ResultPartitionType::PipelinedBounded,
                num_subpartitions: 1,
                max_parallelism: 1,
            },
            producer: env.resource_id(),
            address: Some(env.local_addr()),
        };
        let mut writer = env
            .create_result_partition_writers(producer_id, &[descriptor])?
            .remove(0);
        writer.setup()?;
        writer.emit_record(data.to_vec().into(), 0)?;
        writer.finish()?;

        let receiver_id = InputChannelInfo {
            gate_index: 0,
            channel_index: 0,
        };
        let request = TcpFrame::PartitionRequest(PartitionRequest {
            partition_id,
            subpartition_index: 0,
            receiver_id,
            credit: 1,
        })
        .encode()?;
        let mut socket = TcpStream::connect(env.local_addr()).await?;
        socket.write_all(&request).await?;
        let mut wire = Vec::new();
        socket.read_to_end(&mut wire).await?;
        drop(socket);
        let stats = env.compression_stats();
        env.shutdown().await?;
        assert_eq!(wire.len() as u64, stats.compressed_bytes);
        let size = u32::from_be_bytes(wire[..4].try_into()?) as usize + 4;
        let (frame, end) = wire.split_at(size);
        let TcpFrame::BufferResponse(received) = TcpFrame::decode(frame)? else {
            panic!("missing data response");
        };
        assert_eq!(received.receiver_id, receiver_id);
        assert_eq!(received.sequence_number, 0);
        assert_eq!(received.data_type, BufferDataType::DataBuffer);
        assert_eq!(&received.payload[..4], &(data.len() as u32).to_be_bytes());
        assert_eq!(&received.payload[4..], data);
        let TcpFrame::BufferResponse(last) = TcpFrame::decode(end)? else {
            panic!("missing terminal response");
        };
        assert_eq!(last.data_type, BufferDataType::EndOfPartition);
        assert_eq!(last.sequence_number, 1);
        if compressed {
            assert_eq!((stats.compressed_buffers, stats.skipped_buffers), (1, 0));
            let bytes = request.len() + wire.len();
            let saved = 1.0 - bytes as f64 / data.len() as f64;
            eprintln!(
                "{codec:?} TCP {bytes}/{} bytes, saved {:.3}%",
                data.len(),
                saved * 100.0
            );
            assert!(saved >= 0.40);
        } else {
            assert_eq!((stats.compressed_buffers, stats.skipped_buffers), (0, 1));
            assert_eq!(stats.original_bytes, stats.compressed_bytes);
            assert_eq!(frame, TcpFrame::BufferResponse(received).encode()?.as_ref());
        }
        Ok(frame.to_vec())
    }

    async fn reject_corruption(frame: &[u8]) -> TestResult {
        let relay = TcpListener::bind(LOCAL).await?;
        // Flip a payload byte before the CRC, the block length and the TCP length.
        const BLOCK_LENGTH: usize = 4 + 1 + 8 + 4 + 4 + 1 + 1;
        for index in [frame.len() - 5, BLOCK_LENGTH, 3] {
            let mut damaged = frame.to_vec();
            damaged[index] ^= 1;
            let mut sender = TcpStream::connect(relay.local_addr()?).await?;
            let (mut receiver, _) = relay.accept().await?;
            sender.write_all(&damaged).await?;
            sender.shutdown().await?;
            let error = TcpFrame::read_from(&mut receiver).await.unwrap_err();
            assert_eq!(error.code(), ErrorCode::Network, "{error}");
        }
        Ok(())
    }

    async fn verify(codec: CompressionCodec) -> TestResult {
        let logs = b"ts=1700000000 level=INFO region=west operator=counter count=42\n".repeat(1024);
        let frame = transfer(codec, &logs, true).await?;
        reject_corruption(&frame).await?;
        // Deterministic xorshift32 keeps failures reproducible.
        let mut seed = 0x91ad_28c7_u32;
        let entropy: Vec<_> = (0..logs.len())
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 17;
                seed ^= seed << 5;
                seed as u8
            })
            .collect();
        transfer(codec, &entropy, false).await?;
        // Separate the ratio cutoff from the unconditional no-expansion rule.
        let mut mixed = entropy;
        let tail = mixed.len() * 3 / 4;
        mixed[tail..].fill(0);
        let input = Buffer::new(MemorySegment::from_vec(mixed.clone()), Arc::new(drop));
        let config = CompressionConfig::new(codec);
        let compressor = BufferCompressor::new(config)?;
        let block = compressor.compress(input)?;
        assert!(block.compressed);
        assert!(compressor.compression_stats().savings_ratio() < 0.40);
        assert_eq!(
            BufferDecompressor::new(config)
                .decompress(block)?
                .as_slice(),
            mixed
        );
        transfer(codec, &mixed, false).await?;
        Ok(())
    }

    #[tokio::test]
    async fn lz4_tcp_savings_passthrough_and_corruption() -> TestResult {
        timeout(Duration::from_secs(5), verify(CompressionCodec::Lz4)).await?
    }

    #[tokio::test]
    async fn zstd_tcp_savings_passthrough_and_corruption() -> TestResult {
        timeout(Duration::from_secs(5), verify(CompressionCodec::Zstd)).await?
    }
}

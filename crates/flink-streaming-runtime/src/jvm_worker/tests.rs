use super::*;
use flink_core::{KeyGroupRange, OperatorID, StringSerializer};
use flink_state::{HashMapStateBackend, KeyedBackendParameters, MemoryManager, StateBackend};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::{BTreeMap, HashMap},
    env, fs,
    path::{Path, PathBuf},
    process::Command,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, OnceLock,
    },
    time::Duration,
};
use tokio::{io::AsyncWriteExt, net::UnixStream};

fn wire(tag: u8, payload: &[u8]) -> Vec<u8> {
    let mut bytes = (1 + payload.len() as u32).to_be_bytes().to_vec();
    bytes.push(tag);
    bytes.extend_from_slice(payload);
    bytes
}

#[test]
fn java_wire_vectors_for_all_message_types() -> Result<()> {
    let record = JvmRecord {
        key: Some(vec![0, 255]),
        value: vec![42],
        timestamp: -2,
        output_tag: None,
    };
    let batch = b"\0\0\0\x01\x01\0\0\0\x02\0\xff\0\0\0\x01\x2a\xff\xff\xff\xff\xff\xff\xff\xfe";
    let state_key = b"\0\0\0\x02\xc3\xa9\0\0\0\x01K";
    let snapshot = b"\0\0\0\0\0\0\0\x09\0\0\0\x02\x80\0";
    let init_json = concat!(
        r#"{"jar_path":"a.jar","operator_kind":"map","operator_class":"C","#,
        r#""serialized_udf_b64":"AA==","keyed":true,"task_name":"t","#,
        r#""subtask_index":1,"parallelism":2}"#,
    );
    let mut tagged = batch.to_vec();
    tagged.extend_from_slice(b"\0\0\0\x01\0\0\0\0\0\0\0\x02\xc3\xa9");
    let cases: [(u8, JvmFrame, &[u8]); 20] = [
        (
            0x01,
            JvmFrame::InitOperator(JvmOperatorMetadata {
                jar_path: "a.jar".into(),
                operator_kind: "map".into(),
                operator_class: "C".into(),
                serialized_udf_b64: "AA==".into(),
                keyed: true,
                task_name: "t".into(),
                subtask_index: 1,
                parallelism: 2,
                options: BTreeMap::new(),
            }),
            init_json.as_bytes(),
        ),
        (
            0x02,
            JvmFrame::InitAck(JvmInitAck {
                ok: true,
                operator_class: "C".into(),
                has_state: false,
            }),
            br#"{"ok":true,"operator_class":"C","has_state":false}"#,
        ),
        (0x03, JvmFrame::ProcessBatch(vec![record.clone()]), batch),
        (0x04, JvmFrame::BatchResult(vec![record.clone()]), batch),
        (
            0x10,
            JvmFrame::AdvanceTime {
                current_watermark: i64::MIN,
                current_processing_time: 9,
            },
            b"\x80\0\0\0\0\0\0\0\0\0\0\0\0\0\0\x09",
        ),
        (
            0x11,
            JvmFrame::ProcessBroadcastBatch(vec![record.clone()]),
            batch,
        ),
        (
            0x12,
            JvmFrame::BatchResult(vec![JvmRecord {
                output_tag: Some("é".into()),
                ..record
            }]),
            &tagged,
        ),
        (
            0x05,
            JvmFrame::StateGet {
                state_name: "é".into(),
                key: vec![b'K'],
            },
            state_key,
        ),
        (0x06, JvmFrame::StateValue(None), b"\0"),
        (0x06, JvmFrame::StateValue(Some(vec![])), b"\x01\0\0\0\0"),
        (
            0x07,
            JvmFrame::StatePut {
                state_name: "é".into(),
                key: vec![b'K'],
                value: vec![0, 1],
            },
            b"\0\0\0\x02\xc3\xa9\0\0\0\x01K\0\0\0\x02\0\x01",
        ),
        (
            0x08,
            JvmFrame::StateClear {
                state_name: "é".into(),
                key: vec![b'K'],
            },
            state_key,
        ),
        (0x09, JvmFrame::StateAck, b""),
        (
            0x0a,
            JvmFrame::CheckpointBarrier {
                checkpoint_id: 9,
                timestamp: i64::MIN,
            },
            b"\0\0\0\0\0\0\0\x09\x80\0\0\0\0\0\0\0",
        ),
        (
            0x0b,
            JvmFrame::CheckpointAck {
                checkpoint_id: 9,
                state_bytes: vec![128, 0],
            },
            snapshot,
        ),
        (
            0x0c,
            JvmFrame::RestoreCheckpoint {
                checkpoint_id: 9,
                state_bytes: vec![128, 0],
            },
            snapshot,
        ),
        (
            0x0d,
            JvmFrame::RestoreAck { checkpoint_id: 9 },
            b"\0\0\0\0\0\0\0\x09",
        ),
        (0x0e, JvmFrame::Shutdown, b""),
        (0x0f, JvmFrame::ShutdownAck, b""),
        (
            0xff,
            JvmFrame::Error(JvmWorkerError {
                code: "X".into(),
                message: "bad".into(),
                recoverable: false,
            }),
            br#"{"code":"X","message":"bad","recoverable":false}"#,
        ),
    ];
    for (tag, frame, payload) in cases {
        let expected = wire(tag, payload);
        let len = payload.len() + 1;
        assert_eq!(frame.encode(len)?, expected);
        assert_eq!(JvmFrame::decode(&expected, len)?, frame);
        assert!(frame.encode(len - 1).is_err());
        assert!(JvmFrame::decode(&expected, len - 1).is_err());
        for end in 0..payload.len() {
            assert!(JvmFrame::decode(&wire(tag, &payload[..end]), len).is_err());
        }
        let mut extra = payload.to_vec();
        extra.push(0);
        assert!(JvmFrame::decode(&wire(tag, &extra), len + 1).is_err());
    }
    Ok(())
}

#[test]
fn malformed_frames_are_rejected_before_dispatch() {
    let invalid = [
        vec![],
        vec![0; 3],
        vec![0; 4],
        vec![0xff; 4],
        vec![0, 0, 0, 1],
        vec![0, 0, 0, 1, 0x0f, 0],
        wire(0, b""),
        wire(0x10, b""),
        wire(1, b"null"),
        wire(2, br#"[true,"C",false]"#),
        wire(0xff, b"{}{}"),
        wire(3, &[0xff; 4]),
        wire(4, &[0x7f, 255, 255, 255]),
        wire(3, b"\0\0\0\x01\x02\0\0\0\0\0\0\0\0\0\0\0\0"),
        wire(4, b"\0\0\0\x01\0\xff\xff\xff\xff\0\0\0\0\0\0\0\0"),
        wire(5, b"\0\0\0\x01\xff\0\0\0\0"),
        wire(6, &[2]),
        wire(6, b"\x01\x7f\xff\xff\xff"),
        wire(7, b"\0\0\0\0\0\0\0\0\xff\xff\xff\xff"),
        wire(0x0c, b"\0\0\0\0\0\0\0\0\0\0\0\x01"),
    ];
    for bytes in invalid {
        assert!(JvmFrame::decode(&bytes, usize::MAX).is_err(), "{bytes:?}");
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = env::temp_dir().join(format!("m16-worker-{}-{id}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn config(&self) -> JvmWorkerConfig {
        JvmWorkerConfig {
            socket_dir: self.0.clone(),
            ..JvmWorkerConfig::default()
        }
    }

    fn assert_no_sockets(&self) {
        for item in fs::read_dir(&self.0).unwrap() {
            let path = item.unwrap().path();
            assert_ne!(path.extension(), Some("sock".as_ref()), "leaked {path:?}");
        }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn native_vertices_bypass_worker_and_worker_construction_is_lazy() -> Result<()> {
    let dir = TempDir::new();
    let mut map = HashMap::from([(META_KEYED.to_owned(), "ignore-on-native".to_owned())]);
    assert_eq!(JvmOperatorMetadata::from_metadata(&map)?, None);
    map.insert(
        META_EXECUTION_MODE.into(),
        EXECUTION_MODE_RUST_NATIVE.into(),
    );
    assert_eq!(JvmOperatorMetadata::from_metadata(&map)?, None);
    map.insert(META_EXECUTION_MODE.into(), "unknown".into());
    assert!(JvmOperatorMetadata::from_metadata(&map).is_err());
    map.insert(META_EXECUTION_MODE.into(), EXECUTION_MODE_JVM_WORKER.into());
    assert!(JvmOperatorMetadata::from_metadata(&map).is_err());
    map.insert(META_KEYED.into(), "true".into());
    assert!(JvmOperatorMetadata::from_metadata(&map).is_err());
    map.insert(META_OPERATOR_CLASS.into(), "Example".into());
    let metadata = JvmOperatorMetadata::from_metadata(&map)?.unwrap();
    assert!(metadata.keyed);
    assert_eq!(metadata.operator_class, "Example");
    let sorted = BTreeMap::from_iter(map);
    assert_eq!(
        JvmOperatorMetadata::from_metadata(&sorted)?,
        Some(metadata.clone())
    );
    let mut config = dir.config();
    config.java_bin = dir.0.join("no-java");
    let operator = JvmWorkerOperator::new(config, metadata);
    assert!(!operator.is_started());
    assert_eq!(operator.worker_pid(), None);
    assert_eq!(fs::read_dir(&dir.0)?.count(), 0);
    Ok(())
}

#[tokio::test]
async fn uds_limits_timeouts_fragmentation_and_listener_cleanup() -> Result<()> {
    let dir = TempDir::new();
    let mut config = dir.config();
    config.max_frame_bytes = 5;
    config.request_timeout = Duration::from_millis(100);
    let listener = UdsFrameListener::bind(&config)?;
    let other = UdsFrameListener::bind(&config)?;
    assert_ne!(listener.path(), other.path());
    assert!(other
        .accept_with_timeout(Duration::from_millis(5))
        .await
        .is_err());
    drop(other);
    let mut peer = UnixStream::connect(listener.path()).await?;
    let mut transport = listener.accept_with_timeout(config.connect_timeout).await?;
    drop(listener);
    dir.assert_no_sockets();
    let frame = JvmFrame::BatchResult(vec![]);
    let bytes = frame.encode(5)?;
    let (wrote, read) = tokio::join!(
        async {
            for byte in bytes {
                peer.write_u8(byte).await?;
                tokio::task::yield_now().await;
            }
            std::io::Result::Ok(())
        },
        transport.recv_frame()
    );
    wrote?;
    assert_eq!(read?, frame);
    assert!(transport
        .send_frame(&JvmFrame::StateValue(Some(vec![0])))
        .await
        .is_err());
    peer.write_u32(6).await?;
    assert_eq!(
        transport.recv_frame().await.unwrap_err().code(),
        ErrorCode::Serialization
    );
    for prefix in [0, u32::MAX, i32::MAX as u32 + 1] {
        let (mut peer, io) = UnixStream::pair()?;
        let mut socket = UdsFrameTransport::new(io, usize::MAX, config.request_timeout);
        peer.write_u32(prefix).await?;
        assert_eq!(
            socket.recv_frame().await.unwrap_err().code(),
            ErrorCode::Serialization
        );
    }
    let (mut peer, io) = UnixStream::pair()?;
    let mut socket = UdsFrameTransport::new(io, 16, config.request_timeout);
    peer.write_u32(8).await?;
    peer.write_u8(0x03).await?;
    assert_eq!(
        socket.recv_frame().await.unwrap_err().code(),
        ErrorCode::Network
    );
    let (mut peer, io) = UnixStream::pair()?;
    let mut socket = UdsFrameTransport::new(io, 16, config.request_timeout);
    peer.write_u32(8).await?;
    drop(peer);
    assert_eq!(socket.recv_frame().await.unwrap_err().code(), ErrorCode::Io);
    Ok(())
}

#[tokio::test]
async fn uds_send_times_out_when_worker_stops_reading() -> Result<()> {
    let (_peer, io) = UnixStream::pair()?;
    io.writable().await?;
    // Fill the OS send queue without assuming its capacity.
    while let Ok(n) = io.try_write(&[0; 8192]) {
        assert_ne!(n, 0);
    }
    let mut socket = UdsFrameTransport::new(io, 1024, Duration::from_millis(30));
    let error = socket.send_frame(&JvmFrame::Shutdown).await.unwrap_err();
    assert_eq!(error.code(), ErrorCode::Network);
    assert!(error.message.contains("write timed out"));
    Ok(())
}

#[test]
fn keyed_snapshots_keep_binary_keys_empty_values_and_namespaces() -> Result<()> {
    let mut store = InMemoryJvmStateStore::default();
    store.put("a", &[0, 255], &[])?;
    store.put("b", &[0, 255], b"value")?;
    let bytes = store.snapshot()?;
    let mut restored = InMemoryJvmStateStore::default();
    restored.restore(&bytes)?;
    assert_eq!(restored, store);
    assert!(restored.restore(&bytes[..bytes.len() / 2]).is_err());
    assert_eq!(restored.get("a", &[0, 255])?, Some(vec![]));
    restored.clear("a", &[0, 255])?;
    assert_eq!(restored.get("a", &[0, 255])?, None);
    assert_eq!(restored.get("b", &[0, 255])?, Some(b"value".to_vec()));
    Ok(())
}

// javac sees this source only in a temporary directory, outside the workspace.
const USER_CODE: &str = r#"
import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.util.Base64;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public final class WorkerFixture {
    public static final class Prefix implements MapFunction<String, String> {
        private final String prefix;
        public Prefix(String prefix) { this.prefix = prefix; }
        public String map(String value) { return prefix + value; }
    }

    // This UDF has no default constructor. Only the serialized instance works.
    public static void main(String[] args) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(new Prefix("mapped:"));
        }
        System.out.print(Base64.getEncoder().encodeToString(bytes.toByteArray()));
    }

    public static final class Expand implements FlatMapFunction<String, String> {
        public void flatMap(String value, Collector<String> out) {
            out.collect("left:" + value);
            out.collect("right:" + value);
        }
    }

    public static final class Even implements FilterFunction<Integer> {
        public boolean filter(Integer value) { return value % 2 == 0; }
    }

    private static int accumulate(ValueState<Integer> state, int delta) throws Exception {
        Integer prior = state.value();
        if (delta == 0) {
            state.clear();
            if (state.value() != null) throw new IllegalStateException("clear failed");
            return 0;
        }
        int sum = (prior == null ? 0 : prior) + delta;
        state.update(sum);
        return state.value();
    }

    public static final class RichSum extends RichMapFunction<Integer, Integer> {
        private transient ValueState<Integer> state;
        public void open(OpenContext context) {
            var task = getRuntimeContext().getTaskInfo();
            if (!task.getTaskName().equals("sum") || task.getIndexOfThisSubtask() != 1
                    || task.getNumberOfParallelSubtasks() != 3) {
                throw new IllegalArgumentException("wrong task metadata");
            }
            state = getRuntimeContext().getState(new ValueStateDescriptor<>("总计", Integer.class));
        }
        public Integer map(Integer value) throws Exception { return accumulate(state, value); }
    }

    public static final class KeyedSum extends KeyedProcessFunction<String, Integer, String> {
        private transient ValueState<Integer> state;
        public void open(OpenContext context) {
            state = getRuntimeContext().getState(new ValueStateDescriptor<>("总计", Integer.class));
        }
        public void processElement(Integer value, Context ctx, Collector<String> out) throws Exception {
            out.collect(ctx.getCurrentKey() + ":" + accumulate(state, value) + "@" + ctx.timestamp());
        }
    }

    public static final class Counter implements MapFunction<Integer, Long>, CheckpointedFunction {
        private transient ListState<Long> totals;
        private transient long total;
        public Long map(Integer value) { return total += value; }
        public void initializeState(FunctionInitializationContext ctx) throws Exception {
            totals = ctx.getOperatorStateStore().getListState(new ListStateDescriptor<>("totals", Long.class));
            if (ctx.isRestored()) {
                if (ctx.getRestoredCheckpointId().orElseThrow() != 47L) {
                    throw new IllegalStateException("wrong restore id");
                }
                for (Long prior : totals.get()) total += prior;
            }
        }
        public void snapshotState(FunctionSnapshotContext ctx) throws Exception {
            if (ctx.getCheckpointId() != 47L || ctx.getCheckpointTimestamp() != 1234567891234L) {
                throw new IllegalArgumentException("bad barrier");
            }
            totals.clear();
            totals.add(total);
        }
    }

    public static final class Faults extends RichMapFunction<String, String> {
        private boolean slowClose;
        public String map(String value) throws Exception {
            switch (value) {
                case "oom": throw new OutOfMemoryError("test-oom");
                case "exception": throw new RuntimeException("test-exception");
                case "hang": Thread.sleep(60000); break;
                case "slow-close": slowClose = true; break;
                case "halt":
                    System.err.println("x".repeat(20000) + "end-of-stderr");
                    System.err.flush();
                    Runtime.getRuntime().halt(27);
            }
            return "ok:" + value;
        }
        public void close() throws Exception {
            if (slowClose) Thread.sleep(60000);
        }
    }
}
"#;

fn run(command: &mut Command) -> Vec<u8> {
    let output = command
        .output()
        .unwrap_or_else(|e| panic!("{command:?}: {e}"));
    assert!(
        output.status.success(),
        "{command:?}: {}\n{}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

fn build_user_jar() -> (Vec<u8>, String) {
    let dir = TempDir::new();
    let config = dir.config();
    let bin = config.java_bin.parent().unwrap();
    fs::write(dir.0.join("WorkerFixture.java"), USER_CODE).unwrap();
    fs::create_dir(dir.0.join("classes")).unwrap();
    run(Command::new(bin.join("javac"))
        .current_dir(&dir.0)
        .args(["--release", "17", "-encoding", "UTF-8", "-proc:none", "-cp"])
        .arg(config.flink_lib_dir.join("*"))
        .args(["-d", "classes", "WorkerFixture.java"]));
    run(Command::new(bin.join("jar"))
        .current_dir(&dir.0)
        .args(["--create", "--file", "user.jar", "-C", "classes", "."]));
    let jar = dir.0.join("user.jar");
    let classpath = env::join_paths([jar.clone(), config.flink_lib_dir.join("*")]).unwrap();
    let serialized = run(Command::new(config.java_bin)
        .current_dir(&dir.0)
        .arg("-cp")
        .arg(classpath)
        .arg("WorkerFixture"));
    (
        fs::read(jar).unwrap(),
        String::from_utf8(serialized).unwrap(),
    )
}

impl TempDir {
    fn metadata(&self, class: &str, kind: &str) -> JvmOperatorMetadata {
        // Cache the bytes only. Every test owns its jar and socket lifetimes.
        static FIXTURE: OnceLock<(Vec<u8>, String)> = OnceLock::new();
        let (jar, serialized) = FIXTURE.get_or_init(build_user_jar);
        let path = self.0.join("user.jar");
        if !path.exists() {
            fs::write(&path, jar).unwrap();
        }
        let mut map = BTreeMap::from([
            (META_EXECUTION_MODE.into(), EXECUTION_MODE_JVM_WORKER.into()),
            (META_JAR_PATH.into(), path.to_str().unwrap().into()),
            (META_OPERATOR_KIND.into(), kind.into()),
            (META_OPERATOR_CLASS.into(), format!("WorkerFixture${class}")),
            (
                META_KEYED.into(),
                matches!(class, "RichSum" | "KeyedSum").to_string(),
            ),
        ]);
        if class == "Prefix" {
            map.insert(META_SERIALIZED_UDF_B64.into(), serialized.clone());
        }
        let mut metadata = JvmOperatorMetadata::from_metadata(&map).unwrap().unwrap();
        metadata.task_name = "sum".into();
        metadata.subtask_index = 1;
        metadata.parallelism = 3;
        metadata
    }

    fn operator(&self, class: &str, kind: &str) -> JvmWorkerOperator {
        JvmWorkerOperator::new(self.config(), self.metadata(class, kind))
    }

    fn assert_reaped(&self, pid: u32) {
        self.assert_no_sockets();
        #[cfg(target_os = "linux")]
        assert!(
            !Path::new(&format!("/proc/{pid}")).exists(),
            "JVM {pid} still present"
        );
    }
}

fn record(key: Option<&str>, value: &str, timestamp: i64) -> JvmRecord {
    JvmRecord {
        key: key.map(|s| s.as_bytes().to_vec()),
        value: value.as_bytes().to_vec(),
        timestamp,
        output_tag: None,
    }
}

fn with_value(record: &JvmRecord, value: impl Into<Vec<u8>>) -> JvmRecord {
    JvmRecord {
        key: record.key.clone(),
        value: value.into(),
        timestamp: record.timestamp,
        output_tag: None,
    }
}

#[tokio::test]
async fn real_jvm_map_flat_map_and_filter_preserve_batch_order_keys_and_times() -> Result<()> {
    let dir = TempDir::new();
    let mut store = InMemoryJvmStateStore::default();
    let batch: Vec<_> = (0..768)
        .map(|i| JvmRecord {
            key: match i % 3 {
                0 => None,
                1 => Some(vec![]),
                _ => Some(vec![0, 255, i as u8]),
            },
            value: i.to_string().into_bytes(),
            timestamp: i64::MIN + i,
            output_tag: None,
        })
        .collect();
    let mut map = dir.operator("Prefix", "map");
    assert!(!map.is_started());
    let expected: Vec<_> = batch
        .iter()
        .enumerate()
        .map(|(i, input)| with_value(input, format!("mapped:{i}")))
        .collect();
    assert_eq!(map.process_batch(&batch, &mut store).await?, expected);
    let pid = map.worker_pid().unwrap();
    map.start().await?;
    assert_eq!(map.worker_pid(), Some(pid));
    assert!(map.process_batch(&[], &mut store).await?.is_empty());
    map.shutdown().await?;
    dir.assert_reaped(pid);

    let mut expand = dir.operator("Expand", "flat_map");
    let expected: Vec<_> = batch
        .iter()
        .enumerate()
        .flat_map(|(i, input)| {
            [
                with_value(input, format!("left:{i}")),
                with_value(input, format!("right:{i}")),
            ]
        })
        .collect();
    assert_eq!(expand.process_batch(&batch, &mut store).await?, expected);
    expand.shutdown().await?;

    let mut filter = dir.operator("Even", "filter");
    let expected: Vec<_> = batch.iter().step_by(2).cloned().collect();
    // The whole operator, including the callback future, can run on a Tokio task.
    let actual = tokio::spawn(async move {
        let result = filter.process_batch(&batch, &mut store).await?;
        filter.shutdown().await?;
        Result::Ok(result)
    })
    .await
    .unwrap()?;
    assert_eq!(actual, expected);
    dir.assert_no_sockets();
    Ok(())
}

async fn verify_value_state(
    mut operator: JvmWorkerOperator,
    store: &mut dyn JvmStateStore,
    keyed_process: bool,
) -> Result<()> {
    store.put("总计", b"a", &10_i32.to_be_bytes())?;
    let batches = [
        [("a", 2, 12), ("b", 7, 7), ("a", -3, 9), ("b", 1, 8)],
        [("a", 0, 0), ("a", 4, 4), ("b", 0, 0), ("水", -9, -9)],
    ];
    for (index, rows) in batches.into_iter().enumerate() {
        let mut batch = Vec::new();
        let mut expected = Vec::new();
        for (i, (key, delta, sum)) in rows.into_iter().enumerate() {
            let timestamp = i as i64 - 5;
            batch.push(record(Some(key), &delta.to_string(), timestamp));
            let output = if keyed_process {
                format!("{key}:{sum}@{timestamp}")
            } else {
                sum.to_string()
            };
            expected.push(record(Some(key), &output, timestamp));
        }
        assert_eq!(operator.process_batch(&batch, store).await?, expected);
        if index == 0 {
            assert_eq!(store.get("总计", b"a")?, Some(9_i32.to_be_bytes().to_vec()));
            assert_eq!(store.get("总计", b"b")?, Some(8_i32.to_be_bytes().to_vec()));
        }
    }
    assert_eq!(store.get("总计", b"a")?, Some(4_i32.to_be_bytes().to_vec()));
    assert_eq!(store.get("总计", b"b")?, None);
    assert_eq!(
        store.get("总计", "水".as_bytes())?,
        Some((-9_i32).to_be_bytes().to_vec())
    );
    operator.shutdown().await
}

#[tokio::test]
async fn real_jvm_value_state_round_trips_through_rust_and_flink_backends() -> Result<()> {
    let dir = TempDir::new();
    let mut memory = InMemoryJvmStateStore::default();
    verify_value_state(dir.operator("RichSum", "map"), &mut memory, false).await?;
    let mut expected = InMemoryJvmStateStore::default();
    expected.put("总计", b"a", &4_i32.to_be_bytes())?;
    expected.put("总计", "水".as_bytes(), &(-9_i32).to_be_bytes())?;
    assert_eq!(memory, expected);

    let mut backend =
        HashMapStateBackend::default().create_keyed_state_backend(KeyedBackendParameters {
            operator_id: OperatorID::new(),
            key_group_range: KeyGroupRange::new(0, 7)?,
            max_parallelism: 8,
            key_serializer: Arc::new(StringSerializer),
            memory_manager: Arc::new(MemoryManager::new(1 << 20)),
            restore_handles: vec![],
        })?;
    let decode_key = |key: &[u8]| {
        String::from_utf8(key.to_vec()).map_err(|e| RhError::new(ErrorCode::State, e.to_string()))
    };
    let mut store = FlinkJvmStateStore::new(&mut backend, decode_key);
    let mut keyed = dir.operator("KeyedSum", "process");
    keyed.start().await?;
    let pid = keyed.worker_pid().unwrap();
    // A failed Rust callback leaves the JVM waiting for a reply. The next
    // batch must start a fresh worker with no outstanding state request.
    let invalid_key = JvmRecord {
        key: Some(vec![255]),
        value: b"1".to_vec(),
        timestamp: 0,
        output_tag: None,
    };
    let error = keyed
        .process_batch(&[invalid_key], &mut store)
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::State);
    assert!(!keyed.is_started());
    dir.assert_reaped(pid);
    verify_value_state(keyed, &mut store, true).await?;
    // Reopen the backend to check that state survived the worker and adapter.
    let mut reopened = FlinkJvmStateStore::new(&mut backend, decode_key);
    for key in ["a", "b", "水"] {
        assert_eq!(
            reopened.get("总计", key.as_bytes())?,
            expected.get("总计", key.as_bytes())?
        );
    }
    dir.assert_no_sockets();
    Ok(())
}

#[tokio::test]
async fn real_jvm_checkpointed_function_restores_managed_list_state_in_new_process() -> Result<()> {
    let dir = TempDir::new();
    let mut store = InMemoryJvmStateStore::default();
    let mut first = dir.operator("Counter", "map");
    let batch = [record(None, "17", 1), record(None, "25", 2)];
    assert_eq!(
        first.process_batch(&batch, &mut store).await?,
        [record(None, "17", 1), record(None, "42", 2)]
    );
    let state = first.checkpoint_barrier(47, 1_234_567_891_234).await?;
    assert!(!state.is_empty());
    // Work after the barrier must not leak into the saved image.
    assert_eq!(
        first.process_batch(&batch[..1], &mut store).await?,
        [record(None, "59", 1)]
    );
    let pid = first.worker_pid().unwrap();
    first.shutdown().await?;
    dir.assert_reaped(pid);

    let mut second = dir.operator("Counter", "map");
    second.restore_checkpoint(47, &state).await?;
    assert_ne!(second.worker_pid().unwrap(), pid);
    assert_eq!(
        second.process_batch(&batch, &mut store).await?,
        [record(None, "59", 1), record(None, "84", 2)]
    );
    second.shutdown().await?;
    dir.assert_no_sockets();
    Ok(())
}

async fn run_fault(operator: &mut JvmWorkerOperator, input: &str) -> Result<Vec<JvmRecord>> {
    operator
        .process_batch(
            &[record(Some("k"), input, 77)],
            &mut InMemoryJvmStateStore::default(),
        )
        .await
}

async fn verify_restart(dir: &TempDir, operator: &mut JvmWorkerOperator, pid: u32) -> Result<()> {
    assert!(!operator.is_started());
    assert_eq!(operator.worker_pid(), None);
    dir.assert_reaped(pid);
    assert_eq!(
        run_fault(operator, "retry").await?,
        [record(Some("k"), "ok:retry", 77)]
    );
    assert_ne!(operator.worker_pid().unwrap(), pid);
    Ok(())
}

#[tokio::test]
async fn real_jvm_sigkill_oom_exception_and_abrupt_exit_are_recoverable() -> Result<()> {
    let dir = TempDir::new();
    let mut operator = dir.operator("Faults", "map");
    operator.start().await?;
    let pid = operator.worker_pid().unwrap();
    let (failed, killed) = tokio::join!(run_fault(&mut operator, "hang"), async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        Command::new("kill").args(["-9", &pid.to_string()]).status()
    });
    assert!(killed?.success());
    assert!(failed.is_err());
    verify_restart(&dir, &mut operator, pid).await?;

    for (input, code, detail) in [
        ("oom", "OutOfMemoryError", "test-oom"),
        ("exception", "RuntimeException", "test-exception"),
        ("halt", "end-of-stderr", "27"),
    ] {
        let pid = operator.worker_pid().unwrap();
        let error = run_fault(&mut operator, input).await.unwrap_err();
        assert!(error.message.contains(code), "{error}");
        assert!(error.message.contains(detail), "{error}");
        assert!(error.message.len() < 9 * 1024);
        verify_restart(&dir, &mut operator, pid).await?;
    }
    let last = operator.worker_pid().unwrap();
    drop(operator);
    dir.assert_reaped(last);
    Ok(())
}

#[tokio::test]
async fn real_jvm_timeouts_and_cancelled_rpc_discard_partial_sessions() -> Result<()> {
    let dir = TempDir::new();
    let mut config = dir.config();
    config.request_timeout = Duration::from_secs(4);
    config.shutdown_timeout = Duration::from_millis(150);
    let mut operator = JvmWorkerOperator::new(config, dir.metadata("Faults", "map"));
    operator.start().await?;
    let pid = operator.worker_pid().unwrap();
    let error = run_fault(&mut operator, "hang").await.unwrap_err();
    assert!(error.message.contains("timed out"), "{error}");
    verify_restart(&dir, &mut operator, pid).await?;

    let pid = operator.worker_pid().unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), run_fault(&mut operator, "hang"))
            .await
            .is_err()
    );
    verify_restart(&dir, &mut operator, pid).await?;

    let pid = operator.worker_pid().unwrap();
    run_fault(&mut operator, "slow-close").await?;
    let error = operator.shutdown().await.unwrap_err();
    assert!(error.message.contains("timed out"), "{error}");
    verify_restart(&dir, &mut operator, pid).await?;
    drop(operator);
    dir.assert_no_sockets();
    Ok(())
}

#[tokio::test]
async fn startup_failure_cleans_up_socket_and_reports_jvm_diagnostics() -> Result<()> {
    let dir = TempDir::new();
    let mut config = dir.config();
    config.extra_jvm_args.push("-XX:NoSuchM16Option".into());
    let mut operator = JvmWorkerOperator::new(config, JvmOperatorMetadata::default());
    let error = operator.start().await.unwrap_err();
    assert!(error.message.contains("NoSuchM16Option"), "{error}");
    assert!(!operator.is_started());
    dir.assert_no_sockets();
    operator.shutdown().await?;
    Ok(())
}

mod m17;

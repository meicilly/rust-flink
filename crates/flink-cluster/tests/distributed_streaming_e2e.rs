//! Exercise independent standalone processes using only HTTP as the client transport.
use flink_core::{JobID, KeyGroupRangeAssignment};
use flink_runtime_web::http::read_response;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fs, io,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Child, Command},
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    net::TcpStream,
    time::{sleep, timeout},
};

const JM: &str = env!("CARGO_BIN_EXE_flink-jobmanager");
const TM: &str = env!("CARGO_BIN_EXE_flink-taskmanager");
const POLL: Duration = Duration::from_millis(20);

struct Cluster {
    root: PathBuf,
    processes: Vec<Child>,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for child in self.processes.iter_mut().rev() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

impl Cluster {
    fn start(slots_per_worker: u32, heartbeat_timeout_ms: u64) -> io::Result<Self> {
        let root = std::env::temp_dir().join(format!("distributed-streaming-{}", JobID::new()));
        fs::create_dir(&root)?;
        let mut cluster = Self {
            root,
            processes: Vec::new(),
        };
        // A private leader file lets the OS allocate both ports without races
        // against other tests. Drop owns each child from the moment it starts.
        for (bin, name) in [(JM, "jm"), (TM, "tm-a"), (TM, "tm-b")] {
            let root = &cluster.root;
            let child = Command::new(bin)
                .env_clear()
                .args([
                    "--serve",
                    "-Djobmanager.rpc.port=0",
                    "-Drest.port=0",
                    "-Dheartbeat.interval=50",
                    "-Djobmanager.memory.process.size=256m",
                    "-Dtaskmanager.memory.process.size=256m",
                    "-Dexecution.step-delay-ms=0",
                    "-Dstate.backend.rocksdb.write.sync-wal=false",
                ])
                .arg(format!("-Dheartbeat.timeout={heartbeat_timeout_ms}"))
                .arg(format!(
                    "-Dtaskmanager.numberOfTaskSlots={slots_per_worker}"
                ))
                .arg(format!(
                    "-Dhigh-availability.storageDir={}",
                    root.join("ha").display()
                ))
                .arg(format!(
                    "-Dcheckpoint.dir={}",
                    root.join("checkpoints").display()
                ))
                .arg(format!("-Dtaskmanager.resource-id={name}"))
                .arg(format!(
                    "-Dstate.backend.rocksdb.localdir={}",
                    root.join(name).display()
                ))
                .spawn()?;
            cluster.processes.push(child);
        }
        Ok(cluster)
    }

    async fn ready(&mut self) -> io::Result<SocketAddr> {
        let path = self.root.join("ha/leader.json");
        loop {
            for child in &mut self.processes {
                assert!(child.try_wait()?.is_none(), "cluster process exited early");
            }
            if path.try_exists()? {
                let lease: Value = serde_json::from_slice(&fs::read(&path)?)?;
                let addr = serde_json::from_value(lease["rest_addr"].clone())?;
                let overview = request(addr, "GET", "/v1/overview", "", 200).await?;
                if overview["taskmanagers"] == 2 {
                    assert_eq!(overview["slots-available"], overview["slots-total"]);
                    return Ok(addr);
                }
            }
            sleep(POLL).await;
        }
    }

    fn verify_workers(&self, sink: &Value, job: &str) -> io::Result<()> {
        let subtasks = sink["subtasks"].as_array().unwrap();
        assert_eq!(subtasks.len(), 2);
        // Independently reconstruct source placement and key groups. A record
        // frame is a u32 body length followed by key, timestamp and count.
        let mut received = [0_u64; 2];
        let mut remote = [0_u64; 2];
        for seq in 0..20_000 {
            let key = (seq % 2048) as i64;
            let target = KeyGroupRangeAssignment::assign_to_key_group(&key, 2).unwrap() as usize;
            received[target] += 1;
            if target != seq % 2 {
                remote[seq % 2] += 28;
            }
        }
        assert!(remote.iter().all(|&bytes| bytes > 0));
        let mut indices = Vec::new();
        for (name, child) in ["tm-a", "tm-b"].into_iter().zip(&self.processes[1..]) {
            let subtask = subtasks
                .iter()
                .find(|s| s["taskmanager_id"] == name)
                .unwrap();
            assert_eq!(subtask["process_id"], child.id());
            let index = subtask["subtask_index"].as_u64().unwrap() as usize;
            indices.push(index);
            assert_eq!(subtask["records_out"], 10_000);
            assert_eq!(subtask["records_in"], received[index]);
            assert_eq!(subtask["shuffle_bytes_sent"], remote[index]);
            assert_eq!(subtask["shuffle_bytes_received"], remote[1 - index]);
            let local = self
                .root
                .join(name)
                .join(job)
                .join(format!("subtask-{index}.state"));
            assert!(fs::metadata(local)?.len() >= 512 * 1024);
        }
        indices.sort_unstable();
        assert_eq!(indices, [0, 1]);
        assert_eq!(sink["shuffle_bytes_sent"], remote.iter().sum::<u64>());
        Ok(())
    }
}

async fn request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: &str,
    expected: u16,
) -> io::Result<Value> {
    let mut socket = TcpStream::connect(addr).await?;
    let raw = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(raw.as_bytes()).await?;
    let (status, bytes) = read_response(&mut socket, 1024 * 1024).await?;
    assert_eq!(
        status,
        expected,
        "{path}: {}",
        String::from_utf8_lossy(&bytes)
    );
    Ok(serde_json::from_slice(&bytes)?)
}

fn graph(path: &Path, workload: &str, records: u64, keys: u64) -> Value {
    json!({
        "schema_version": 1, "job_name": workload, "parallelism": 2,
        "vertices": [{"id":"s","name":"source"}, {"id":"k","name":"keyed sink"}],
        "edges": [{"source":"s","target":"k","distribution_pattern":"ALL_TO_ALL"}],
        "streaming_pipeline": {
            "workload": workload, "record_count": records, "num_keys": keys,
            "value_size_bytes":1024, "checkpoint_interval_records":10_000,
            "shuffle_buffer_bytes":1024, "sink_path":path
        }
    })
}

async fn submit(addr: SocketAddr, graph: &Value) -> io::Result<String> {
    let reply = request(addr, "POST", "/v1/jobs", &graph.to_string(), 202).await?;
    Ok(reply["job_id"].as_str().unwrap().to_owned())
}

async fn finished(addr: SocketAddr, id: &str, graph: &Value) -> io::Result<Value> {
    let path = format!("/v1/jobs/{id}");
    let streaming = loop {
        let details = request(addr, "GET", &path, "", 200).await?;
        match details["state"].as_str() {
            Some("FINISHED") => break details["streaming"].clone(),
            Some("RUNNING" | "CREATED" | "RESTARTING") => sleep(POLL).await,
            _ => panic!("unexpected status: {details}"),
        }
    };
    // FINISHED must imply that the complete merged file is already visible.
    let pipeline = &graph["streaming_pipeline"];
    let sink: Value = serde_json::from_slice(&fs::read(pipeline["sink_path"].as_str().unwrap())?)?;
    for key in [
        "records_in",
        "records_out",
        "shuffle_bytes_sent",
        "shuffle_bytes_received",
        "checkpoint_id",
        "checkpoint_state_bytes",
        "subtasks",
    ] {
        assert_eq!(streaming[key], sink[key], "REST and sink disagree on {key}");
    }
    let n = pipeline["record_count"].as_u64().unwrap();
    let keys = pipeline["num_keys"].as_u64().unwrap();
    assert_eq!(sink["total_records"], n);
    assert_eq!(sink["unique_keys"], keys);
    assert_eq!(sink["total_count"], n);
    assert!(sink["shuffle_bytes_sent"].as_u64().unwrap() > 0);
    assert_eq!(sink["shuffle_bytes_received"], sink["shuffle_bytes_sent"]);
    let mut counts = BTreeMap::new();
    let mut windows = BTreeMap::<u64, BTreeMap<u64, u64>>::new();
    for i in 0..n {
        *counts.entry(i % keys).or_insert(0_u64) += 1;
        if pipeline["workload"] == "keyed_window" {
            *windows
                .entry(i / 1024 * 1024)
                .or_default()
                .entry(i % keys)
                .or_default() += 1;
        }
    }
    assert_eq!(sink["counts"], json!(counts));
    if !windows.is_empty() {
        assert_eq!(sink["windows"], json!(windows));
    }
    Ok(sink)
}

#[tokio::test]
async fn real_tcp_shuffle_checkpoint_restore_and_sink() -> io::Result<()> {
    timeout(Duration::from_secs(60), exercise()).await?
}

async fn exercise() -> io::Result<()> {
    let mut cluster = Cluster::start(1, 3000)?;
    let addr = cluster.ready().await?;
    let root = &cluster.root;
    let mut keyed = graph(&root.join("sink.out"), "keyed_state", 20_000, 2048);
    let id = submit(addr, &keyed).await?;
    let sink = finished(addr, &id, &keyed).await?;
    cluster.verify_workers(&sink, &id)?;
    let path = format!("/v1/jobs/{id}/checkpoints");
    let stats = request(addr, "GET", &path, "", 200).await?;
    let latest = &stats["latest"]["completed"];
    assert!(stats["counts"]["completed"].as_u64().unwrap() >= 2);
    assert_eq!(latest["id"], sink["checkpoint_id"]);
    assert_eq!(latest["state_size"], sink["checkpoint_state_bytes"]);
    assert!(latest["state_size"].as_u64().unwrap() >= 2 * 1024 * 1024);
    let dir = root.join(format!("checkpoints/{id}/chk-{}", latest["id"]));
    let bytes = fs::read(dir.join("_metadata"))?;
    assert!(bytes.len() >= 1024 * 1024);
    let saved = flink_state::decode_checkpoint_metadata(&bytes).unwrap();
    assert_eq!(saved.job_id.to_string(), id);
    assert_eq!(saved.checkpoint_id, latest["id"]);
    assert_eq!(saved.operator_states.values().next().unwrap().len(), 2);

    // Resume a non-divisible suffix with a new job ID. Assert both recovery
    // metadata and the full frequency table to catch lost or replayed records.
    keyed["restore_savepoint_path"] = json!(dir);
    keyed["streaming_pipeline"]["record_count"] = json!(20_137);
    keyed["streaming_pipeline"]["sink_path"] = json!(root.join("restored.out"));
    let restored = submit(addr, &keyed).await?;
    finished(addr, &restored, &keyed).await?;
    let path = format!("/v1/jobs/{restored}/checkpoints");
    let stats = request(addr, "GET", &path, "", 200).await?;
    assert_eq!(stats["latest"]["restored"]["id"], saved.checkpoint_id);
    assert_eq!(stats["latest"]["restored"]["is_savepoint"], false);

    let mut words = graph(&root.join("words.out"), "word_count", 513, 31);
    words["step_delay_ms"] = json!(2);
    let id = submit(addr, &words).await?;
    let path = format!("/v1/jobs/{id}/checkpoints");
    let reply = request(addr, "POST", &path, "{}", 200).await?;
    let manual = reply["checkpoint_id"].as_u64().unwrap();
    assert!(root
        .join(format!("checkpoints/{id}/chk-{manual}/_metadata"))
        .is_file());
    let sink = finished(addr, &id, &words).await?;
    assert!(sink["checkpoint_id"].as_u64().unwrap() > manual);

    let windows = graph(&root.join("windows.out"), "keyed_window", 2173, 31);
    let id = submit(addr, &windows).await?;
    finished(addr, &id, &windows).await?;
    Ok(())
}

#[tokio::test]
async fn lost_worker_restores_the_whole_shuffle_on_the_surviving_worker() -> io::Result<()> {
    timeout(Duration::from_secs(30), async {
        // Initial deployment spreads across both TMs. A spare slot allows the
        // survivor to take over both key groups after the first TM is killed.
        let mut cluster = Cluster::start(2, 750)?;
        let addr = cluster.ready().await?;
        let sink = cluster.root.join("resumed.out");
        let mut job = graph(&sink, "keyed_window", 1200, 31);
        job["step_delay_ms"] = json!(2);
        job["streaming_pipeline"]["checkpoint_interval_records"] = json!(200);
        let id = submit(addr, &job).await?;
        let path = format!("/v1/jobs/{id}/checkpoints");
        let observed = loop {
            let stats = request(addr, "GET", &path, "", 200).await?;
            if let Some(checkpoint) = stats["latest"]["completed"]["id"].as_u64() {
                break checkpoint;
            }
            sleep(POLL).await;
        };
        assert!(!sink.try_exists()?);
        cluster.processes[1].kill()?;
        cluster.processes[1].wait()?;

        let output = finished(addr, &id, &job).await?;
        let subtasks = output["subtasks"].as_array().unwrap();
        assert_eq!(subtasks.len(), 2);
        for task in subtasks {
            assert_eq!(task["taskmanager_id"], "tm-b");
            assert_eq!(task["process_id"], cluster.processes[2].id());
        }
        let stats = request(addr, "GET", &path, "", 200).await?;
        assert_eq!(stats["counts"]["restored"], 1);
        let restored = stats["latest"]["restored"]["id"].as_u64().unwrap();
        assert!(restored >= observed);
        assert!(restored < output["checkpoint_id"].as_u64().unwrap());
        Ok(())
    })
    .await?
}

//! Exercise real leader election, task registration and checkpoint recovery.
#![cfg(target_os = "linux")]

use flink_cluster::JobGraphLoader;
use flink_core::JobID;
use flink_rpc::{RpcService, TcpRpcService};
use flink_runtime_control::{
    ClusterLeaders, DistributedClusterClient, JobMasterId, JobStatus, LeaderSessionID,
};
use flink_runtime_web::http::read_response;
use rh_common_error::Result;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    fs,
    net::{SocketAddr, TcpListener},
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

struct Directory(PathBuf);

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Process {
    child: Child,
    log: PathBuf,
}

impl Process {
    fn start(dir: &Path, binary: &str, name: &str, config: &str) -> Result<Self> {
        let path = dir.join(format!("{name}.toml"));
        fs::write(&path, config)?;
        let log = dir.join(format!("{name}.log"));
        let writer = fs::File::create(&log)?;
        let child = Command::new(binary)
            .env_clear()
            .arg("--serve")
            .arg(path)
            .stdout(writer.try_clone()?)
            .stderr(writer)
            .spawn()?;
        Ok(Self { child, log })
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        eprintln!(
            "{:?}\n{}",
            self.log,
            fs::read_to_string(&self.log).unwrap_or_default()
        );
    }
}

#[derive(Deserialize)]
struct Lease {
    leader_id: String,
    pid: u32,
    session_id: JobID,
    rpc_addr: SocketAddr,
    rest_addr: SocketAddr,
    updated_at_ms: u64,
    lease_ttl_ms: u64,
}

async fn wait_for_leader(dir: &Path, ready: impl Fn(&Lease) -> bool) -> Lease {
    let path = dir.join("ha/leader.json");
    loop {
        if let Ok(bytes) = fs::read(&path) {
            let lease = serde_json::from_slice(&bytes).expect("partially published lease");
            if ready(&lease) {
                return lease;
            }
        }
        sleep(POLL).await;
    }
}

async fn registered(
    rpc: &TcpRpcService,
    lease: &Lease,
    tm: SocketAddr,
) -> Result<DistributedClusterClient> {
    let leaders = ClusterLeaders::discover(rpc, lease.rpc_addr).await?;
    let JobMasterId(LeaderSessionID(session)) = leaders.job_master_id;
    assert_eq!(lease.session_id, JobID::from_bytes(session));
    let client = DistributedClusterClient::connect(rpc, &leaders).await?;
    while client.cluster_overview().await?.slots_total != 2 {
        sleep(POLL).await;
    }
    let workers = client.list_task_executors().await?;
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0].resource_id.resource_id, "ha-worker");
    assert_eq!(workers[0].rpc_address, format!("tcp://{tm}/taskexecutor"));
    Ok(client)
}

async fn submit(addr: SocketAddr) -> Result<JobID> {
    let body = json!({
        "schema_version": 1, "job_name": "ha-counter", "parallelism": 2,
        "vertices": [{"id": "source", "name": "counter"}],
        "target_count": 150, "step_delay_ms": 10
    })
    .to_string();
    let mut socket = TcpStream::connect(addr).await?;
    let request = format!(
        "POST /v1/jobs HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(request.as_bytes()).await?;
    let (status, reply) = read_response(&mut socket, 65536).await?;
    let job: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!(status, 202, "{job}");
    assert_eq!(job["status"], "RUNNING");
    Ok(serde_json::from_value(job["job_id"].clone()).unwrap())
}

#[tokio::test]
async fn sigkill_promotes_standby_and_restores_both_subtasks() -> Result<()> {
    timeout(Duration::from_secs(15), exercise_failover())
        .await
        .expect("filesystem HA recovery timed out")
}

async fn exercise_failover() -> Result<()> {
    let root = Directory(std::env::temp_dir().join(format!("ha-{}", JobID::new())));
    let dir = &root.0;
    fs::create_dir(dir)?;
    let common = format!(
        r#"high-availability.storageDir = {:?}
        state.checkpoints.dir = {:?}
        state.backend.type = "rocksdb"
        state.backend.rocksdb.localdir = {:?}
        "#,
        dir.join("ha"),
        dir.join("checkpoints"),
        dir.join("local")
    );
    let reserved = [(); 5].map(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    let [rpc_a, rest_a, rpc_b, rest_b, tm_addr] =
        reserved.each_ref().map(|s| s.local_addr().unwrap());
    drop(reserved);
    // Start before election, with no static JM address and a fixed TM port
    // that must be released before the next registration.
    let config = format!(
        r#"{common}
        jobmanager.rpc.port = 0
        taskmanager.rpc.port = {}
        taskmanager.resource-id = "ha-worker"
        taskmanager.numberOfTaskSlots = 2"#,
        tm_addr.port()
    );
    let mut tm = Process::start(dir, TM, "tm", &config)?;
    let start = |name: &str, rpc: SocketAddr, rest: SocketAddr| {
        let config = format!(
            r#"{common}
            high-availability.jobmanager-id = "{name}"
            jobmanager.rpc.port = {}
            rest.port = {}"#,
            rpc.port(),
            rest.port()
        );
        Process::start(dir, JM, name, &config)
    };
    let a = start("a", rpc_a, rest_a)?;
    let b = start("b", rpc_b, rest_b)?;
    let first = wait_for_leader(dir, |_| true).await;
    let (mut active, mut standby, rpc_addr, rest_addr) = match first.leader_id.as_str() {
        "a" => (a, b, rpc_b, rest_b),
        "b" => (b, a, rpc_a, rest_a),
        other => panic!("unknown leader {other}"),
    };
    assert_eq!(first.pid, active.child.id());
    assert_eq!(first.lease_ttl_ms, 2000);
    while !fs::read_to_string(&standby.log)?.contains("Flink JobManager standing by") {
        assert!(standby.child.try_wait()?.is_none());
        sleep(POLL).await;
    }
    assert!(TcpStream::connect(rpc_addr).await.is_err());
    assert!(TcpStream::connect(rest_addr).await.is_err());
    let renewed = wait_for_leader(dir, |l| l.updated_at_ms > first.updated_at_ms).await;
    assert_eq!(renewed.session_id, first.session_id);
    assert!(dir.join("local").is_dir());

    let rpc = TcpRpcService::bind("127.0.0.1", 0).await?;
    let client = registered(&rpc, &first, tm_addr).await?;
    let id = submit(first.rest_addr).await?;
    let file = dir.join(format!("ha/jobs/{id}.json"));
    let persisted = JobGraphLoader::from_file(&file)?;
    assert_eq!(persisted.job_id, Some(id));
    assert_eq!(persisted.target_count, Some(150));
    assert_eq!(persisted.step_delay_ms, Some(10));
    while client.query_source_position(id).await?.unwrap_or_default() < 10 {
        sleep(POLL).await;
    }
    let checkpoint = client.trigger_checkpoint(id).await?;
    assert!(dir
        .join(format!("checkpoints/{id}/chk-{checkpoint}/_metadata"))
        .is_file());

    active.child.kill()?;
    active.child.wait()?;
    let second = timeout(
        Duration::from_secs(2),
        wait_for_leader(dir, |l| l.session_id != first.session_id),
    )
    .await
    .expect("dead leader was not replaced within two seconds");
    assert_eq!(second.pid, standby.child.id());
    assert_eq!((second.rpc_addr, second.rest_addr), (rpc_addr, rest_addr));
    let client = registered(&rpc, &second, tm_addr).await?;
    assert!(tm.child.try_wait()?.is_none());
    while client.list_jobs().await?.is_empty() {
        sleep(POLL).await;
    }
    loop {
        let report = client.query_job_status(id).await?;
        assert_eq!(report.restored_from_checkpoint, Some(checkpoint));
        if report.status.is_terminal() {
            assert_eq!(report.status, JobStatus::Finished);
            let sum = 150 * 151 / 2;
            assert_eq!(report.outputs, [(0, sum), (1, sum)].into());
            break;
        }
        sleep(POLL).await;
    }
    while file.try_exists()? {
        sleep(POLL).await;
    }
    assert!(fs::read_to_string(&standby.log)?.contains("Flink JobManager promoted to Active"));

    // Check cleanup for a canceled job submitted to the new REST endpoint.
    let canceled = submit(second.rest_addr).await?;
    let file = dir.join(format!("ha/jobs/{canceled}.json"));
    assert!(file.is_file());
    client.cancel_job(canceled).await?;
    while file.try_exists()? {
        sleep(POLL).await;
    }
    assert_eq!(
        client.query_job_status(canceled).await?.status,
        JobStatus::Canceled
    );
    rpc.close().await
}

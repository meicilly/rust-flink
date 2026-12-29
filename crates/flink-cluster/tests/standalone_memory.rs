//! Exercise the real bootstrap, registration and external JVM launch together.
use flink_core::JobID;
use std::{fs, io, path::PathBuf, process::Command};

const JM: &str = env!("CARGO_BIN_EXE_flink-jobmanager");
const TM: &str = env!("CARGO_BIN_EXE_flink-taskmanager");

struct Directory(PathBuf);

impl Directory {
    fn new() -> io::Result<Self> {
        let path = std::env::temp_dir().join(format!("standalone-memory-{}", JobID::new()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn invalid_settings_fail_even_without_serve() -> io::Result<()> {
    for (bin, args) in [
        (JM, vec!["-Dexecution.step-delay-ms=-1"]),
        (TM, vec!["-D", "state.backend.rocksdb.write.sync-wal=1"]),
        (JM, vec!["-Djobmanager.memory.process.size=63m"]),
        (TM, vec!["-D", "taskmanager.memory.process.size=0"]),
        (TM, vec!["--config", "taskmanager.memory.process.size=1tb"]),
        (JM, vec!["--config", "jvm.worker.memory.max=31m"]),
        (
            JM,
            vec![
                "-Dtaskmanager.memory.process.size=64m",
                "-Djvm.worker.memory.max=49m",
            ],
        ),
        (TM, vec!["-D", "taskmanager.memory.process.size"]),
        (JM, vec!["--config"]),
    ] {
        let output = Command::new(bin).args(&args).output()?;
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.contains("Config"),
            "{args:?} {output:?}"
        );
    }
    Ok(())
}

#[test]
fn command_line_overrides_toml_in_order_for_both_roles() -> io::Result<()> {
    let dir = Directory::new()?;
    let file = dir.0.join("flink.toml");
    fs::write(
        &file,
        "taskmanager.memory.process.size = '1m'\njvm.worker.memory.max = '40m'",
    )?;
    for bin in [JM, TM] {
        let output = Command::new(bin)
            .env_remove("RUST_LOG")
            .args(["-Dtaskmanager.memory.process.size=64 MiB", "--config"])
            .arg(&file)
            .args([
                "-D",
                "jvm.worker.memory.max=99m",
                "--config",
                "jvm.worker.memory.max=46m",
                "-Djvm.worker.memory.max=48m",
            ])
            .output()?;
        let logs = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{output:?}");
        assert!(logs.contains("-Xms48m -Xmx48m"), "{logs}");
        assert!(logs.contains("Flink M0 bootstrap complete"), "{logs}");
    }
    Ok(())
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use flink_cluster::memory::TaskManagerMemoryBudget;
    use flink_runtime_web::http::read_response;
    use serde_json::{json, Value};
    use std::{net::SocketAddr, process::Child, time::Duration};
    use tokio::{
        io::AsyncWriteExt,
        net::TcpStream,
        time::{sleep, timeout},
    };

    struct Process(Child);
    impl Drop for Process {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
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
            "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        socket.write_all(raw.as_bytes()).await?;
        let (status, bytes) = read_response(&mut socket, 1024 * 1024).await?;
        assert_eq!(status, expected, "{}", String::from_utf8_lossy(&bytes));
        Ok(serde_json::from_slice(&bytes)?)
    }

    // Java is launched from the operator supervisor thread, not the main thread.
    fn worker_args(jm: u32) -> Option<Vec<String>> {
        for thread in fs::read_dir(format!("/proc/{jm}/task")).ok()?.flatten() {
            let children = fs::read_to_string(thread.path().join("children")).unwrap_or_default();
            for pid in children.split_whitespace() {
                let cmdline = fs::read(format!("/proc/{pid}/cmdline")).unwrap_or_default();
                let args = String::from_utf8_lossy(&cmdline);
                if args.contains("org.apache.flink.rustbridge.JvmOperatorWorkerMain") {
                    return Some(args.split('\0').map(str::to_owned).collect());
                }
            }
        }
        None
    }

    #[tokio::test]
    async fn standalone_registers_the_budget_and_uses_the_derived_heap() -> io::Result<()> {
        timeout(Duration::from_secs(20), run_cluster(None)).await?
    }

    #[tokio::test]
    async fn explicit_worker_heap_also_caps_the_initial_heap() -> io::Result<()> {
        timeout(Duration::from_secs(20), run_cluster(Some(48))).await?
    }

    async fn run_cluster(explicit_max_mib: Option<u64>) -> io::Result<()> {
        let dir = Directory::new()?;
        let config = dir.0.join("flink.toml");
        // Use the filesystem leader record to discover OS-assigned ports.
        fs::write(
            &config,
            format!(
                r#"
            high-availability.storageDir = {:?}
            jobmanager.rpc.port = 0
            rest.port = 0
            jobmanager.memory.process.size = "128m"
            taskmanager.memory.process.size = "384m"
            execution.step-delay-ms = 10
        "#,
                dir.0
            ),
        )?;
        let start = |bin| {
            let mut command = Command::new(bin);
            command.env_clear().arg("--serve").arg(&config);
            if let Some(max) = explicit_max_mib {
                command.arg(format!("-Djvm.worker.memory.max={max}m"));
            }
            command.spawn().map(Process)
        };
        let jm = start(JM)?;
        let _tm = start(TM)?;
        let poll = Duration::from_millis(25);
        let leader = dir.0.join("leader.json");
        while !leader.exists() {
            sleep(poll).await;
        }
        let lease: Value = serde_json::from_slice(&fs::read(&leader)?)?;
        let addr: SocketAddr = serde_json::from_value(lease["rest_addr"].clone())?;
        let tm = loop {
            let list = request(addr, "GET", "/v1/taskmanagers", "", 200).await?;
            if let Some(worker) = list["taskmanagers"].get(0) {
                break worker.clone();
            }
            sleep(poll).await;
        };
        let budget = TaskManagerMemoryBudget::from_process_size(
            384 << 20,
            explicit_max_mib.map(|mib| mib << 20),
        )
        .unwrap();
        assert_eq!(tm["hardware"]["physicalMemory"], 384 << 20);
        assert_eq!(
            tm["memoryConfiguration"]["taskHeap"],
            budget.memory_configuration.task_heap
        );
        let config = request(addr, "GET", "/v1/jobmanager/config", "", 200).await?;
        assert!(config.as_array().unwrap().contains(&json!({
            "key":"jobmanager.memory.process.size", "value": (128 << 20).to_string()
        })));
        let graph = json!({
            "schema_version":1, "job_name":"heap probe",
            "vertices":[{"id":"s","name":"source"},{"id":"t","name":"sink","metadata":{
                "m16.execution_mode":"jvm_worker","m16.operator_kind":"sink",
                "m16.operator_class":"org.apache.flink.streaming.api.functions.sink.legacy.DiscardingSink"
            }}],
            "edges":[{"source":"s","target":"t"}]
        });
        let job = request(addr, "POST", "/v1/jobs", &graph.to_string(), 202).await?;
        let args = loop {
            if let Some(args) = worker_args(jm.0.id()) {
                break args;
            }
            sleep(poll).await;
        };
        let (min, max) = budget.jvm_worker_heap_mb();
        assert!(args.contains(&format!("-Xms{min}m")), "{args:?}");
        assert!(args.contains(&format!("-Xmx{max}m")), "{args:?}");
        let cancel = format!("/jobs/{}?mode=cancel", job["job_id"].as_str().unwrap());
        request(addr, "PATCH", &cancel, "", 202).await?;
        while worker_args(jm.0.id()).is_some() {
            sleep(poll).await;
        }
        Ok(())
    }
}

//! Like flink-cluster's submission listener, intercept the POST and forward
//! reads to the real runtime-web router. Job transitions are driven by reads,
//! never by racing a background timer against the client.
use flink_core::JobID;
use flink_runtime_web::{
    CheckpointInfo, CheckpointingStatistics, ClusterOverview, InMemoryBackend, JobDetailsInfo,
    JobStatus, JobSummary, WebMonitorBackend, WebMonitorServer,
};
use rh_common_error::Result;
use serde_json::{json, Value};
use std::{
    fs,
    future::Future,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::timeout,
};

pub struct Files(pub PathBuf);

impl Files {
    pub fn new() -> Result<Self> {
        let root = std::env::temp_dir().join(format!("flink-run-{}", JobID::new()));
        fs::create_dir(&root)?;
        Ok(Self(root))
    }

    pub fn write(&self, name: &str, doc: &Value) -> Result<String> {
        let path = self.0.join(name);
        fs::write(&path, doc.to_string())?;
        Ok(path.to_str().unwrap().into())
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub fn graph() -> Value {
    json!({
        "schema_version": 1, "job_name": "measurements", "parallelism": 2,
        "vertices": [
            {"id":"source", "name":"input", "values":[2,5,3], "max_parallelism": 8},
            {"id":"sink", "name":"minimum", "operator":"min", "parallelism":1}
        ],
        "edges":[{"source":"source","target":"sink","partition_type":"BLOCKING"}]
    })
}

struct ScriptedBackend {
    jobs: InMemoryBackend,
    reads: AtomicUsize,
    terminal: JobStatus,
}

impl WebMonitorBackend for ScriptedBackend {
    async fn overview(&self) -> Result<ClusterOverview> {
        self.jobs.overview().await
    }
    async fn list_jobs(&self) -> Result<Vec<JobSummary>> {
        self.jobs.list_jobs().await
    }
    async fn job_details(&self, id: JobID) -> Result<Option<JobDetailsInfo>> {
        let mut result = self.jobs.job_details(id).await?;
        if let Some(job) = &mut result {
            if self.reads.fetch_add(1, Ordering::SeqCst) >= 2 {
                job.state = self.terminal;
            }
        }
        Ok(result)
    }
    async fn job_checkpoints(&self, id: JobID) -> Result<Option<CheckpointingStatistics>> {
        self.jobs.job_checkpoints(id).await
    }
    async fn trigger_savepoint(
        &self,
        id: JobID,
        path: Option<String>,
        cancel: bool,
        drain: bool,
    ) -> Result<Option<CheckpointInfo>> {
        self.jobs.trigger_savepoint(id, path, cancel, drain).await
    }
    async fn cancel_job(&self, id: JobID) -> Result<Option<()>> {
        self.jobs.cancel_job(id).await
    }
}

pub struct Cluster {
    listener: TcpListener,
    monitor: WebMonitorServer,
    jobs: InMemoryBackend,
    pub address: String,
    pub id: JobID,
    pub diagnostics: bool,
}

#[derive(Default, Debug)]
pub struct Capture {
    pub requests: Vec<String>,
    pub configuration: Value,
    pub graph: Value,
}

impl Cluster {
    pub async fn new(terminal: JobStatus) -> Result<Self> {
        let jobs = InMemoryBackend::new(1, 32);
        let monitor = WebMonitorServer::bind(
            "127.0.0.1:0",
            ScriptedBackend {
                jobs: jobs.clone(),
                reads: AtomicUsize::new(0),
                terminal,
            },
        )
        .await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = format!("http://{}/v1", listener.local_addr()?);
        Ok(Self {
            listener,
            monitor,
            jobs,
            address,
            id: JobID::new(),
            diagnostics: true,
        })
    }

    pub async fn bind_application(&self) -> Result<()> {
        self.jobs.add_job(self.id, "bound", 4).await
    }

    pub async fn drive<T>(self, operation: impl Future<Output = T>) -> Result<(T, Capture)> {
        let mut captured = Capture::default();
        let output = timeout(Duration::from_secs(5), async {
            tokio::select! {
                output = operation => Ok(output),
                result = self.serve(&mut captured) => result.map(|()| unreachable!()),
            }
        })
        .await
        .expect("run did not complete")?;
        self.monitor.shutdown().await?;
        Ok((output, captured))
    }

    async fn serve(&self, captured: &mut Capture) -> Result<()> {
        let mut log_reads = 0;
        loop {
            let (socket, _) = self.listener.accept().await?;
            let mut stream = BufReader::new(socket);
            let mut headers = String::new();
            let mut length = 0;
            loop {
                let mut line = String::new();
                assert_ne!(stream.read_line(&mut line).await?, 0);
                if let Some(size) = line.strip_prefix("Content-Length: ") {
                    length = size.trim().parse().unwrap();
                }
                if let Some(config) = line.strip_prefix("X-Flink-Configuration: ") {
                    captured.configuration = serde_json::from_str(config).unwrap();
                }
                headers.push_str(&line);
                if line == "\r\n" {
                    break;
                }
            }
            let request = headers.split(" HTTP/").next().unwrap();
            captured.requests.push(request.to_string());
            let body = if request == "POST /v1/jobs" {
                assert!(captured.graph.is_null(), "second submission");
                let mut bytes = vec![0; length];
                stream.read_exact(&mut bytes).await?;
                captured.graph = serde_json::from_slice(&bytes).unwrap();
                let p = captured.graph["parallelism"].as_u64().unwrap_or(1);
                let id = captured.graph["job_id"]
                    .as_str()
                    .map_or(self.id, |s| s.parse().unwrap());
                self.jobs
                    .add_job(id, captured.graph["job_name"].as_str().unwrap(), p as u32)
                    .await?;
                json!({"job_id":id,"status":"CREATED"})
            } else if self.diagnostics && request.ends_with("/logs") {
                log_reads += 1;
                if log_reads == 1 {
                    json!({"logs":["source started"]})
                } else {
                    json!({"logs":["source started","sink flushed"]})
                }
            } else if self.diagnostics && request.ends_with("/exceptions") {
                json!({"exceptionHistory":{"entries":[{"stacktrace":"Failed to read partition 7"}]}})
            } else {
                let mut upstream = TcpStream::connect(self.monitor.local_addr()).await?;
                upstream.write_all(headers.as_bytes()).await?;
                tokio::io::copy(&mut upstream, stream.get_mut()).await?;
                continue;
            };
            let body = body.to_string();
            let response = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len());
            stream.get_mut().write_all(response.as_bytes()).await?;
        }
    }
}

use flink_cluster::{RestServer, StandaloneRpcCluster};
use flink_core::JobID;
use flink_runtime_control::DistributedJobReport;
use flink_runtime_web::http::read_response;
use rh_common_error::Result;
use serde_json::Value;
use std::{env, fs, path::PathBuf, time::Duration};
use tokio::{
    io::AsyncWriteExt,
    net::TcpStream,
    time::{sleep, timeout},
};

pub struct TestCluster {
    pub rpc: StandaloneRpcCluster,
    pub rest: RestServer,
    pub dir: TempDir,
}

pub struct TempDir(pub PathBuf);

impl TempDir {
    pub fn new() -> Result<Self> {
        let root = env::temp_dir().join(format!("m16-{}", JobID::new()));
        fs::create_dir(&root)?;
        Ok(Self(root))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

impl TestCluster {
    pub async fn start(slots: u32) -> Result<Self> {
        Self::with_workers(&[slots]).await
    }

    pub async fn with_workers(slots_per_worker: &[u32]) -> Result<Self> {
        let dir = TempDir::new()?;
        let rpc = StandaloneRpcCluster::bind(
            "127.0.0.1",
            0,
            Duration::from_secs(10),
            Some(dir.0.join("checkpoints")),
            None,
        )
        .await?;
        for &slots in slots_per_worker {
            rpc.start_local_worker(slots).await?;
        }
        let rest = rpc.bind_rest("127.0.0.1:0").await?;
        Ok(Self { rpc, rest, dir })
    }

    pub async fn request(
        &self,
        method: &str,
        path: &str,
        body: &str,
        expected: u16,
    ) -> Result<Value> {
        self.request_bytes(method, path, "application/json", body.as_bytes(), expected)
            .await
    }

    pub async fn request_bytes(
        &self,
        method: &str,
        path: &str,
        content_type: &str,
        body: &[u8],
        expected: u16,
    ) -> Result<Value> {
        let mut stream = TcpStream::connect(self.rest.local_addr()).await?;
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        stream.write_all(request.as_bytes()).await?;
        stream.write_all(body).await?;
        let (code, data) = timeout(
            Duration::from_secs(15),
            read_response(&mut stream, 1024 * 1024),
        )
        .await
        .expect("REST request timed out")?;
        assert_eq!(code, expected, "{}", String::from_utf8_lossy(&data));
        Ok(serde_json::from_slice(&data).unwrap())
    }

    pub async fn submit(&self, graph: &Value) -> Result<JobID> {
        let response = self
            .request("POST", "/v1/jobs", &graph.to_string(), 202)
            .await?;
        Ok(serde_json::from_value(response["job_id"].clone()).unwrap())
    }

    pub async fn terminal(&self, id: JobID) -> Result<DistributedJobReport> {
        timeout(Duration::from_secs(30), async {
            loop {
                let report = self.rest.job_report(id).await?;
                if report.status.is_terminal() {
                    return Ok(report);
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("cluster job timed out")
    }

    pub async fn shutdown(self) -> Result<()> {
        self.rest.shutdown().await.and(self.rpc.shutdown().await)
    }
}

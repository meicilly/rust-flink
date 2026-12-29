//! Session cluster with a registered local worker, filesystem state and REST v1.

use crate::{fixtures::run_scenario, TestResult};
use flink_clients::{JobStatus, RestClusterClient};
use flink_cluster::{RestServer, StandaloneRpcCluster};
use flink_core::JobID;
use flink_test_utils::{MiniClusterConfig, MiniClusterFixture};
use std::{future::Future, path::PathBuf, sync::Arc, time::Duration};
use tokio::{net::TcpListener, time::sleep};

pub struct Cluster {
    pub client: RestClusterClient,
    pub server: Arc<RestServer>,
    pub savepoints: PathBuf,
}

impl Cluster {
    pub async fn wait_for_finish(&self, id: JobID) -> TestResult {
        let id = id.to_string();
        loop {
            let job = self.client.get_job_details(&id).await?;
            if job.state.is_terminal() {
                assert_eq!(job.state, JobStatus::Finished, "{job:?}");
                return Ok(());
            }
            sleep(Duration::from_millis(10)).await;
        }
    }
}

pub async fn with_cluster<F>(test: impl FnOnce(Cluster) -> F) -> TestResult
where
    F: Future<Output = TestResult> + Send + 'static,
{
    let config = MiniClusterConfig {
        temp_dir_prefix: "flink_e2e_cluster".into(),
        ..Default::default()
    };
    let slots = config.task_slots;
    let mut fixture = MiniClusterFixture::new(config);
    fixture.start()?;
    let root = fixture.work_dir().unwrap().to_owned();
    let ports = fixture.ports().unwrap();
    let rpc = StandaloneRpcCluster::bind(
        "127.0.0.1",
        ports.jobmanager_rpc,
        Duration::from_secs(10),
        Some(root.join("checkpoints")),
        None,
    )
    .await?;
    let rpc_address = rpc.rpc_addr();
    let result = async {
        rpc.start_local_worker(slots).await?;
        let client = RestClusterClient::new(format!("http://127.0.0.1:{}/v1", ports.rest))?;
        // bind_rest shares the JobManager's pending savepoint restores.
        let server = Arc::new(rpc.bind_rest(("127.0.0.1", ports.rest)).await?);
        let result = run_scenario(test(Cluster {
            client,
            server: server.clone(),
            savepoints: root.join("savepoints"),
        }))
        .await;
        let server = Arc::into_inner(server).expect("scenario retained the REST server");
        server.shutdown().await?;
        result
    }
    .await;
    rpc.shutdown().await?;
    drop(TcpListener::bind(rpc_address).await?);
    drop(TcpListener::bind(("127.0.0.1", ports.rest)).await?);
    fixture.stop()?;
    assert!(!root.try_exists()?);
    result
}

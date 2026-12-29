use super::*;
use crate::memory::{spawn_rss_guard_with_hooks, RssGuardConfig, TaskManagerMemoryBudget};
use crate::{ProcessRole, StandaloneRpcCluster};
use flink_core::{JobID, ResourceID};
use flink_rpc::{RpcService, TcpRpcService};
use flink_runtime_control::{
    ClusterLeaders, DistributedJobMaster, DistributedJobSpec, DistributedResourceManager,
    DistributedTaskExecutor, JobMasterId, JobStatus, LeaderSessionID, ResourceManagerId,
    StandaloneCompletedCheckpointStore, StopMode,
};
use flink_state::{dispose_savepoint, load_savepoint};
use rh_common_error::ErrorCode;
use rh_common_fs::{FsPath, LocalFileSystem};
use serde_json::{json, Value};
use std::{
    path::PathBuf,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

struct Cluster {
    rpc: Arc<TcpRpcService>,
    leaders: ClusterLeaders,
    client: DistributedClusterClient,
    rest: RestServer,
}

impl Cluster {
    async fn start() -> Result<Self> {
        Self::start_with_settings(SessionSettings::default()).await
    }

    async fn start_with_settings(settings: SessionSettings) -> Result<Self> {
        let rpc = Arc::new(TcpRpcService::bind("127.0.0.1", 0).await?);
        let rm = DistributedResourceManager::start(
            rpc.clone(),
            ResourceManagerId(LeaderSessionID([1; 16])),
            Duration::from_secs(5),
        )?;
        let jm = DistributedJobMaster::start_with_store_factory(
            rpc.clone(),
            JobMasterId(LeaderSessionID([2; 16])),
            &rm.address,
            rm.id,
            |_| Ok(Arc::new(StandaloneCompletedCheckpointStore::new(1)?)),
        )
        .await?;
        DistributedTaskExecutor::start(
            rpc.clone(),
            ResourceID::new("tm-alpha"),
            3,
            &jm.leaders,
            Duration::from_millis(100),
        )
        .await?;
        let client = DistributedClusterClient::connect(&rpc, &jm.leaders).await?;
        let rest = RestServer::configured(
            TcpListener::bind("127.0.0.1:0").await?,
            client.clone(),
            None,
            None,
            true,
            settings,
        )
        .await?;
        assert_ne!(rest.local_addr().port(), 0);
        Ok(Self {
            rpc,
            leaders: jm.leaders,
            client,
            rest,
        })
    }

    async fn submit(&self) -> Result<JobID> {
        self.client
            .submit_job(DistributedJobSpec {
                job_id: JobID::new(),
                name: "REST counter".into(),
                parallelism: 2,
                target_count: 100_000,
                step_delay_ms: 10,
            })
            .await
    }

    async fn exchange(&self, raw: &str, status: &str) -> Result<Value> {
        let mut socket = TcpStream::connect(self.rest.local_addr()).await?;
        // Exercise arbitrary TCP fragmentation without closing the write side.
        for chunk in raw.as_bytes().chunks(11) {
            socket.write_all(chunk).await?;
        }
        let mut response = String::new();
        timeout(Duration::from_secs(5), socket.read_to_string(&mut response))
            .await
            .expect("REST response stalled")?;
        let (headers, body) = response
            .split_once("\r\n\r\n")
            .expect("HTTP header separator");
        assert_eq!(
            headers.lines().next().unwrap(),
            format!("HTTP/1.1 {status}"),
            "{body}"
        );
        assert!(headers.contains("Connection: close"));
        assert!(headers
            .lines()
            .any(|h| h == format!("Content-Length: {}", body.len())));
        if status.starts_with("405") {
            assert!(headers.contains("Allow: "));
        }
        if headers.contains("Content-Type: text/html; charset=utf-8") {
            assert!(body.contains("<!DOCTYPE html>"));
            assert!(headers.contains("Cache-Control: no-cache"));
            return Ok(Value::String(body.into()));
        }
        if status == "200 OK" && headers.contains("Content-Type: text/plain; charset=utf-8") {
            return Ok(Value::String(body.into()));
        }
        assert!(headers.contains("Content-Type: application/json"));
        let response: Value = serde_json::from_str(body).unwrap();
        if !status.starts_with('2') {
            assert!(response["errors"][0].is_string());
        }
        Ok(response)
    }

    async fn request(&self, method: &str, path: &str, body: &str, status: &str) -> Result<Value> {
        self.exchange(
            &format!(
                "{method} {path} HTTP/1.1\r\nHost: localhost\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            ),
            status,
        )
        .await
    }

    async fn close(self) -> Result<()> {
        self.rest.shutdown().await?;
        self.rpc.close().await
    }
}

fn manual_guard() -> Arc<RssGuardHandle> {
    // Drive the flag directly so the test never races a sampling interval.
    let guard = spawn_rss_guard_with_hooks(
        RssGuardConfig::new(ProcessRole::JobManager, 128 * 1024 * 1024),
        || Some(0),
        |_, _| unreachable!(),
    );
    guard.stop();
    Arc::new(guard)
}

#[tokio::test]
async fn memory_pressure_fences_direct_rpc_submissions_and_releases_no_running_slots() -> Result<()>
{
    let guard = manual_guard();
    let cluster = StandaloneRpcCluster::bind_with_guard(
        "127.0.0.1",
        0,
        Duration::from_secs(5),
        None,
        None,
        Some(guard.clone()),
    )
    .await?;
    cluster.start_local_worker(2).await?;
    let client = cluster.client();
    let spec = DistributedJobSpec {
        job_id: JobID::new(),
        name: "guarded".into(),
        parallelism: 1,
        target_count: 100_000,
        step_delay_ms: 10,
    };
    let first = client.submit_job(spec.clone()).await?;
    let next = DistributedJobSpec {
        job_id: JobID::new(),
        ..spec
    };
    guard.pressure_flag().store(true, Ordering::Release);
    let error = client.submit_job(next.clone()).await.unwrap_err();
    assert_eq!(error.code(), ErrorCode::Backpressure);
    assert!(error.message.contains("memory pressure"));
    assert_eq!(client.cluster_overview().await?.slots_available, 1);
    assert_eq!(
        client.query_job_status(first).await?.status,
        JobStatus::Running
    );
    assert_eq!(client.trigger_checkpoint(first).await?, 1);
    guard.pressure_flag().store(false, Ordering::Release);
    assert_eq!(client.submit_job(next.clone()).await?, next.job_id);
    cluster.shutdown().await
}

#[tokio::test]
async fn memory_pressure_rejects_graph_and_jar_submissions_but_not_job_control() -> Result<()> {
    use flink_runtime_web::WebMonitorBackend;

    let guard = manual_guard();
    let cluster = Cluster::start_with_settings(SessionSettings {
        rss_guard: Some(guard.clone()),
        ..Default::default()
    })
    .await?;
    let running = cluster.submit().await?;
    let graph = DistributedJobSpec {
        job_id: JobID::new(),
        name: "new graph".into(),
        parallelism: 1,
        target_count: 1,
        step_delay_ms: 0,
    }
    .job_graph();
    let body = json!(graph).to_string();
    let upload = cluster
        .request("POST", "/jars/upload", &body, "200 OK")
        .await?;
    let jar = format!("/jars/{}/run", upload["filename"].as_str().unwrap());
    guard.pressure_flag().store(true, Ordering::Release);
    let error = GraphBackend(cluster.rest.handler.clone())
        .submit_job(graph, Default::default())
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::Backpressure);
    // Refuse an upload immediately, before sending 100 Continue or allocating
    // storage for the announced body.
    cluster.exchange(
        "POST /jobs HTTP/1.1\r\nHost: test\r\nExpect: 100-continue\r\nContent-Length: 8388608\r\n\r\n",
        "503 Service Unavailable",
    ).await?;
    let versioned = r#"{"schema_version":1,"job_name":"new","vertices":[{"id":"s","name":"s"}]}"#;
    for (path, payload) in [
        ("/jobs", versioned),
        ("/v1/jobs?x=1", body.as_str()),
        ("/jobs/submit", body.as_str()),
        (&jar, "{}"),
        (&format!("/v1{jar}?parallelism=1"), "{}"),
    ] {
        let error = cluster
            .request("POST", path, payload, "503 Service Unavailable")
            .await?;
        assert!(error["errors"][0]
            .as_str()
            .unwrap()
            .contains("memory pressure"));
    }
    let config = cluster
        .request("GET", "/v1/jobmanager/config", "", "200 OK")
        .await?;
    assert!(config.as_array().unwrap().contains(&json!({
        "key": "jobmanager.memory.process.size", "value": guard.limit_bytes().to_string()
    })));
    let jobs = cluster.request("GET", "/jobs", "", "200 OK").await?;
    assert_eq!(jobs["jobs"].as_array().unwrap().len(), 1);
    assert_eq!(jobs["jobs"][0]["status"], "RUNNING");
    cluster
        .request(
            "PATCH",
            &format!("/jobs/{running}?mode=cancel"),
            "",
            "202 Accepted",
        )
        .await?;
    guard.pressure_flag().store(false, Ordering::Release);
    cluster.request("POST", &jar, "{}", "200 OK").await?;
    cluster.close().await
}

#[tokio::test]
async fn jobmanager_config_reports_the_submission_listener() -> Result<()> {
    let cluster = Cluster::start().await?;
    let id = cluster.submit().await?;
    let address = cluster.rest.local_addr();
    assert_ne!(address, cluster.rest.monitor.local_addr());
    for prefix in ["", "/v1"] {
        for scope in [String::new(), format!("/jobs/{id}")] {
            let path = format!("{prefix}{scope}/jobmanager/config");
            let config = cluster.request("GET", &path, "", "200 OK").await?;
            for (key, value) in [
                ("rest.port", address.port().to_string()),
                ("rest.address", address.ip().to_string()),
            ] {
                let entries: Vec<_> = config
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|row| row["key"] == key)
                    .map(|row| &row["value"])
                    .collect();
                assert_eq!(entries, [&json!(value)], "{path} {key}");
            }
        }
    }
    cluster.close().await
}

#[tokio::test]
async fn checkpoint_history_keeps_rpc_snapshots_after_eviction_and_cancellation() -> Result<()> {
    let cluster = Cluster::start().await?;
    let id = cluster.submit().await?;
    let base = format!("/jobs/{id}/checkpoints");
    // Only one checkpoint is retained by the store. Neither savepoint goes
    // through the HTTP monitor, and the first poll is after cancellation.
    let mut saved = Vec::new();
    for _ in 0..2 {
        cluster.client.trigger_checkpoint(id).await?;
        saved.push(cluster.client.trigger_savepoint(id, None).await?);
    }
    cluster.client.cancel_job(id).await?;
    let stats = cluster.request("GET", &base, "", "200 OK").await?;
    let history = stats["history"].as_array().unwrap();
    assert_eq!(history.len(), 4);
    assert_eq!(stats["latest"]["completed"], history[1]);
    assert_eq!(stats["latest"]["savepoint"], history[0]);
    for snapshot in history {
        let cid = snapshot["id"].as_u64().unwrap();
        let path = format!("{base}/details/{cid}");
        assert_eq!(
            cluster.request("GET", &path, "", "200 OK").await?,
            *snapshot
        );
        let task = &snapshot["tasks"][id.to_string()];
        let detail = cluster
            .request("GET", &format!("{path}/subtasks/{id}"), "", "200 OK")
            .await?;
        let rows = detail["subtasks"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        for entry in [snapshot, task, &detail].into_iter().chain(rows) {
            let trigger = entry["trigger_timestamp"].as_i64().unwrap();
            let ack = entry["latest_ack_timestamp"].as_i64().unwrap();
            assert!(trigger > 0 && ack >= trigger);
            assert_eq!(entry["trigger_timestamp"], snapshot["trigger_timestamp"]);
            assert_eq!(entry["end_to_end_duration"], ack - trigger);
            assert_eq!(entry["state_size"], entry["checkpointed_size"]);
            assert!(entry["state_size"].as_u64().unwrap() > 0);
        }
        assert_eq!(
            task["latest_ack_timestamp"],
            snapshot["latest_ack_timestamp"]
        );
        assert_eq!(
            rows.iter()
                .map(|r| r["ack_timestamp"].as_i64().unwrap())
                .max()
                .unwrap(),
            task["latest_ack_timestamp"]
        );
        assert_eq!(
            rows.iter()
                .map(|r| r["state_size"].as_u64().unwrap())
                .sum::<u64>(),
            snapshot["state_size"]
        );
        assert_eq!(
            detail["summary"]["end_to_end_duration"]["max"],
            task["end_to_end_duration"]
        );
    }
    for key in [
        "end_to_end_duration",
        "state_size",
        "checkpointed_size",
        "alignment_buffered",
    ] {
        let values = history.iter().map(|c| c[key].as_u64().unwrap());
        assert_eq!(stats["summary"][key]["min"], values.clone().min().unwrap());
        assert_eq!(stats["summary"][key]["max"], values.max().unwrap());
    }
    for point in saved {
        let path = FsPath::new(point.external_pointer);
        let checkpoint = load_savepoint(&LocalFileSystem, &path)?;
        let row = history
            .iter()
            .find(|c| c["id"] == point.checkpoint_id)
            .unwrap();
        assert_eq!(row["trigger_timestamp"], checkpoint.timestamp);
        assert!(row["latest_ack_timestamp"].as_i64().unwrap() <= checkpoint.completion_timestamp);
        dispose_savepoint(&LocalFileSystem, &path)?;
    }
    cluster.close().await
}

#[tokio::test]
async fn graph_checkpoint_counts_shared_slots_once_and_times_every_vertex() -> Result<()> {
    let cluster = Cluster::start().await?;
    let id = JobID::new();
    let graph = json!({
        "schema_version": 1, "job_id": id, "job_name": "shared slots", "step_delay_ms": 10,
        "vertices": [
            {"id":"s","name":"source","parallelism":2},
            {"id":"m","name":"map","parallelism":2},
            {"id":"t","name":"sink","slot_sharing_group":"other"}
        ],
        "edges":[{"source":"s","target":"m"},{"source":"m","target":"t"}]
    });
    cluster
        .request("POST", "/jobs", &graph.to_string(), "202 Accepted")
        .await?;
    let cid = cluster.client.trigger_checkpoint(id).await?;
    let path = format!("/v1/jobs/{id}/checkpoints/details/{cid}");
    let snapshot = cluster.request("GET", &path, "", "200 OK").await?;
    assert_eq!(snapshot["num_acknowledged_subtasks"], 5);
    let tasks = snapshot["tasks"].as_object().unwrap();
    assert_eq!(tasks.len(), 3);
    let mut total = 0;
    for (vid, task) in tasks {
        let trigger = task["trigger_timestamp"].as_i64().unwrap();
        let ack = task["latest_ack_timestamp"].as_i64().unwrap();
        assert!(trigger > 0 && ack >= trigger);
        assert_eq!(task["end_to_end_duration"], ack - trigger);
        total += task["state_size"].as_u64().unwrap();
        let detail = cluster
            .request("GET", &format!("{path}/subtasks/{vid}"), "", "200 OK")
            .await?;
        let rows = detail["subtasks"].as_array().unwrap();
        assert_eq!(rows.len(), task["num_subtasks"]);
        assert_eq!(
            rows.iter()
                .map(|r| r["ack_timestamp"].as_i64().unwrap())
                .max(),
            Some(ack)
        );
    }
    assert!(total > 0);
    assert_eq!(snapshot["state_size"], total);
    cluster.close().await
}

#[tokio::test]
async fn taskmanagers_endpoint_returns_registered_resource_ids() -> Result<()> {
    let cluster = Cluster::start().await?;
    let managers = cluster
        .request("GET", "/taskmanagers", "", "200 OK")
        .await?;
    assert_eq!(managers["taskmanagers"], json!([{"id": "tm-alpha"}]));
    for (path, accept) in [
        ("/v1/taskmanagers", ""),
        ("/taskmanagers", "Accept: application/json\r\n"),
    ] {
        let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n{accept}\r\n");
        let full = cluster.exchange(&request, "200 OK").await?;
        assert_eq!(full["taskmanagers"][0]["id"], "tm-alpha");
        assert_eq!(full["taskmanagers"][0]["slotsNumber"], 3);
    }

    let second_rpc = Arc::new(TcpRpcService::bind("127.0.0.1", 0).await?);
    let budget = TaskManagerMemoryBudget::from_process_size(256 * 1024 * 1024, None)?;
    DistributedTaskExecutor::start_with_resources(
        second_rpc.clone(),
        ResourceID::new("tm-beta"),
        2,
        &cluster.leaders,
        Duration::from_millis(100),
        budget.hardware.clone(),
        budget.memory_configuration.clone(),
        Default::default(),
    )
    .await?;
    let managers = cluster
        .request("GET", "/taskmanagers", "", "200 OK")
        .await?;
    assert_eq!(
        managers["taskmanagers"],
        json!([{"id": "tm-alpha"}, {"id": "tm-beta"}])
    );
    let list = cluster
        .request("GET", "/v1/taskmanagers", "", "200 OK")
        .await?;
    let detail = cluster
        .request("GET", "/taskmanagers/tm-beta", "", "200 OK")
        .await?;
    let m = &budget.memory_configuration;
    for tm in [&list["taskmanagers"][1], &detail] {
        assert_eq!(tm["slotsNumber"], 2);
        assert_eq!(tm["hardware"]["cpuCores"], budget.hardware.cpu_cores);
        assert_eq!(tm["hardware"]["physicalMemory"], m.total_process_memory);
        assert_eq!(tm["hardware"]["freeMemory"], m.total_flink_memory);
        assert_eq!(
            tm["memoryConfiguration"]["totalProcessMemory"],
            m.total_process_memory
        );
        assert_eq!(tm["memoryConfiguration"]["managedMemory"], m.managed_memory);
        assert_eq!(tm["memoryConfiguration"]["networkMemory"], m.network_memory);
        assert_eq!(tm["memoryConfiguration"]["taskHeap"], m.task_heap);
        assert_eq!(
            tm["totalResource"]["taskHeapMemory"],
            m.task_heap / (1024 * 1024)
        );
    }
    let log = cluster
        .request("GET", "/taskmanagers/tm-beta/log", "", "200 OK")
        .await?;
    assert!(log.as_str().unwrap().contains("TaskManager tm-beta"));

    second_rpc.close().await?;
    cluster.close().await
}

#[tokio::test]
async fn monitor_and_cancel_are_consistent_with_worker_lifecycle() -> Result<()> {
    let cluster = Cluster::start().await?;
    let dashboard = cluster.request("GET", "/", "", "200 OK").await?;
    let html = dashboard.as_str().unwrap();
    for fragment in [
        "<title>Apache Flink Web Dashboard</title>",
        "<flink-root></flink-root>",
        r#"src="main."#,
    ] {
        assert!(html.contains(fragment));
    }
    assert_eq!(
        cluster.request("GET", "/job/running", "", "200 OK").await?,
        dashboard
    );

    let id = cluster.submit().await?;
    let job = format!("/jobs/{id}");
    let checkpoints = format!("{job}/checkpoints");
    for prefix in ["", "/v1"] {
        let details = cluster
            .request("GET", &format!("{prefix}{job}"), "", "200 OK")
            .await?;
        assert_eq!(details["jid"], id.to_string());
        assert_eq!(details["name"], "REST counter");
        assert_eq!(details["state"], "RUNNING");
        assert_eq!(details["end-time"], -1);
        assert_eq!(details["vertices"][0]["status"], "RUNNING");
        assert_eq!(details["vertices"][0]["id"], id.to_string());
        let stats = cluster
            .request("GET", &format!("{prefix}{checkpoints}"), "", "200 OK")
            .await?;
        assert_eq!(stats["counts"]["total"], 0);
        assert_eq!(stats["history"], json!([]));
    }
    cluster
        .request("PATCH", &format!("{job}?mode=stop"), "", "400 Bad Request")
        .await?;
    assert_eq!(cluster.client.trigger_checkpoint(id).await?, 1);
    let saved = cluster
        .request("POST", &format!("/v1{job}/savepoints"), "{}", "200 OK")
        .await?;
    assert_eq!(saved["status"], "COMPLETED");
    assert_eq!(saved["checkpoint-id"], 2);
    let stats = cluster.request("GET", &checkpoints, "", "200 OK").await?;
    assert_eq!(stats["counts"]["completed"], 2);
    assert_eq!(stats["latest"]["completed"]["id"], 1);
    assert_eq!(
        stats["latest"]["savepoint"]["external_path"],
        saved["location"]
    );
    assert_eq!(stats["history"][0]["is_savepoint"], true);

    let cancel = format!("{job}?mode=cancel");
    assert_eq!(
        cluster
            .request("PATCH", &cancel, "", "202 Accepted")
            .await?,
        json!({})
    );
    let report = cluster.client.query_job_status(id).await?;
    assert_eq!(report.status, JobStatus::Canceled);
    assert_eq!(report.stop_mode, None);
    let pointer = report.latest_savepoint.unwrap().external_pointer;
    assert_eq!(pointer, saved["location"]);
    let loaded = load_savepoint(&LocalFileSystem, &FsPath::new(pointer))?;
    assert_eq!((loaded.job_id, loaded.checkpoint_id), (id, 2));
    let rpc = cluster.client.cluster_overview().await?;
    assert_eq!(
        (rpc.jobs_cancelled, rpc.jobs_finished, rpc.slots_available),
        (1, 0, 3)
    );
    assert_eq!(cluster.client.list_task_executors().await?[0].free_slots, 3);
    let jobs = cluster.request("GET", "/v1/jobs", "", "200 OK").await?;
    assert_eq!(jobs["jobs"][0]["status"], "CANCELED");
    assert_eq!(
        jobs["jobs"][0]["latest-savepoint"]["external-pointer"],
        saved["location"]
    );
    let details = cluster.request("GET", &job, "", "200 OK").await?;
    assert_eq!(details["state"], "CANCELED");
    assert_eq!(details["vertices"][0]["status"], "CANCELED");
    assert_eq!(
        cluster.request("GET", &checkpoints, "", "200 OK").await?,
        stats
    );
    let overview = cluster.request("GET", "/v1/overview", "", "200 OK").await?;
    assert_eq!(overview["jobs-running"], 0);
    assert_eq!(overview["jobs-finished"], 0);
    assert_eq!(overview["jobs-cancelled"], 1);
    assert_eq!(overview["slots-available"], 3);
    cluster
        .request("PATCH", &cancel, "", "409 Conflict")
        .await?;
    cluster
        .request("POST", &format!("{job}/savepoints"), "{}", "409 Conflict")
        .await?;
    dispose_savepoint(
        &LocalFileSystem,
        &FsPath::new(saved["location"].as_str().unwrap()),
    )?;
    cluster.close().await
}

#[tokio::test]
async fn versioned_cancel_does_not_publish_a_savepoint_and_unknown_jobs_are_404() -> Result<()> {
    let cluster = Cluster::start().await?;
    let missing = format!("/v1/jobs/{}", JobID::new());
    for (method, suffix) in [
        ("GET", ""),
        ("GET", "/checkpoints"),
        ("POST", "/savepoints"),
        ("PATCH", ""),
    ] {
        let response = cluster
            .request(method, &format!("{missing}{suffix}"), "", "404 Not Found")
            .await?;
        assert_eq!(response, json!({"errors": ["Unknown job"]}));
    }
    let id = cluster.submit().await?;
    let job = format!("/v1/jobs/{id}");
    cluster.request("PATCH", &job, "", "202 Accepted").await?;
    let report = cluster.client.query_job_status(id).await?;
    assert_eq!(report.status, JobStatus::Canceled);
    assert_eq!(report.stop_mode, None);
    assert!(report.latest_savepoint.is_none());
    let stats = cluster
        .request("GET", &format!("{job}/checkpoints"), "", "200 OK")
        .await?;
    assert_eq!(stats["counts"]["total"], 0);
    assert_eq!(stats["history"], json!([]));
    assert!(stats["latest"]["savepoint"].is_null());
    let list = cluster.request("GET", "/jobs", "", "200 OK").await?;
    assert!(list["jobs"][0]["latest-savepoint"].is_null());
    // A fresh deployment must be able to occupy the very same worker slots.
    let next = cluster.submit().await?;
    assert_eq!(cluster.client.cluster_overview().await?.slots_available, 1);
    cluster.client.cancel_job(next).await?;
    let overview = cluster.request("GET", "/overview", "", "200 OK").await?;
    assert_eq!(overview["jobs-cancelled"], 2);
    assert_eq!(overview["slots-available"], 3);
    cluster.close().await
}

#[tokio::test]
async fn overview_jobs_and_savepoints_over_real_tcp() -> Result<()> {
    let cluster = Cluster::start().await?;
    let id = cluster.submit().await?;
    let overview = cluster.request("GET", "/overview", "", "200 OK").await?;
    assert_eq!(overview["taskmanagers"], 1);
    assert_eq!(overview["slots-total"], 3);
    assert_eq!(overview["slots-available"], 1);
    assert_eq!(overview["jobs-running"], 1);
    for key in ["jobs-finished", "jobs-cancelled", "jobs-failed"] {
        assert_eq!(overview[key], 0);
    }
    assert_eq!(overview["flink-version"], env!("CARGO_PKG_VERSION"));
    let jobs = cluster.request("GET", "/jobs", "", "200 OK").await?;
    assert_eq!(jobs["jobs"].as_array().unwrap().len(), 1);
    let job = &jobs["jobs"][0];
    assert_eq!(job["id"], id.to_string());
    assert_eq!(job["name"], "REST counter");
    assert_eq!(job["status"], "RUNNING");
    assert!(job["latest-savepoint"].is_null());

    let path = format!("/jobs/{id}/savepoints");
    let dir = std::env::temp_dir().join(format!("flink-rest-保存点-{id}"));
    let mut locations = Vec::new();
    let mut requests = Vec::new();
    for cancel in [false, true] {
        let body = json!({ "target-directory": dir, "cancel-job": cancel, "drain": cancel });
        let response = cluster
            .request("POST", &path, &body.to_string(), "200 OK")
            .await?;
        assert_eq!(response["status"], "COMPLETED");
        let request = response["request-id"]
            .as_str()
            .unwrap()
            .parse::<JobID>()
            .unwrap();
        assert!(!requests.contains(&request));
        requests.push(request);
        let checkpoint = if cancel { 2 } else { 1 };
        assert_eq!(response["checkpoint-id"], checkpoint);
        let location = PathBuf::from(response["location"].as_str().unwrap());
        assert!(location.starts_with(&dir));
        assert!(location.join("_metadata").is_file());
        let loaded = load_savepoint(&LocalFileSystem, &FsPath::new(&location))?;
        assert_eq!((loaded.job_id, loaded.checkpoint_id), (id, checkpoint));
        assert_eq!(loaded.operator_states.values().next().unwrap().len(), 2);
        locations.push(location);
        let report = cluster.client.query_job_status(id).await?;
        assert_eq!(
            report.status,
            if cancel {
                JobStatus::Finished
            } else {
                JobStatus::Running
            }
        );
        assert_eq!(report.stop_mode, cancel.then_some(StopMode::Terminate));
    }
    assert_ne!(locations[0], locations[1]);
    assert!(locations[0].join("_metadata").exists());
    let jobs = cluster.request("GET", "/jobs", "", "200 OK").await?;
    assert_eq!(jobs["jobs"][0]["status"], "FINISHED");
    assert_eq!(jobs["jobs"][0]["latest-savepoint"]["checkpoint-id"], 2);
    let overview = cluster.request("GET", "/overview", "", "200 OK").await?;
    assert_eq!(overview["slots-available"], 3);
    assert_eq!(overview["jobs-running"], 0);
    assert_eq!(overview["jobs-finished"], 1);
    cluster.close().await?;
    std::fs::remove_dir_all(dir)?;
    Ok(())
}

#[tokio::test]
async fn rejects_invalid_routes_json_parameters_and_ambiguous_framing() -> Result<()> {
    let cluster = Cluster::start().await?;
    let id = cluster.submit().await?;
    let path = format!("/jobs/{id}/savepoints");
    cluster
        .request("GET", "/v1/missing", "", "404 Not Found")
        .await?;
    cluster
        .request(
            "POST",
            &format!("/jobs/{}/savepoints", JobID::new()),
            "",
            "404 Not Found",
        )
        .await?;
    cluster
        .request("POST", "/jobs/no-id/savepoints", "", "400 Bad Request")
        .await?;
    cluster
        .request("PUT", "/jobs", "", "405 Method Not Allowed")
        .await?;
    cluster
        .request("GET", &path, "", "405 Method Not Allowed")
        .await?;
    for body in [
        "{",
        "[]",
        "null",
        r#"{"cancel-job":1}"#,
        r#"{"drain":"true"}"#,
        r#"{"target-directory":" "}"#,
        r#"{"target-directory":42}"#,
        r#"{"unknown":true}"#,
    ] {
        cluster
            .request("POST", &path, body, "400 Bad Request")
            .await?;
    }
    for header in [
        "Content-Length: -1",
        "Content-Length: 0\r\nContent-Length: 1",
        "Content-Length: 0\r\nTransfer-Encoding: chunked",
    ] {
        cluster
            .exchange(
                &format!("POST {path} HTTP/1.1\r\nHost: test\r\n{header}\r\n\r\n"),
                "400 Bad Request",
            )
            .await?;
    }
    cluster
        .exchange(
            &format!("POST {path} HTTP/1.1\r\nHost: test\r\nContent-Length: 9999999\r\n\r\n"),
            "413 Payload Too Large",
        )
        .await?;
    assert!(cluster
        .client
        .query_job_status(id)
        .await?
        .latest_savepoint
        .is_none());
    cluster.close().await
}

#[tokio::test]
async fn empty_and_chunked_bodies_use_default_storage_and_idle_connections_shutdown() -> Result<()>
{
    let cluster = Cluster::start().await?;
    let id = cluster.submit().await?;
    let path = format!("/jobs/{id}/savepoints");
    let first = cluster
        .exchange(
            &format!("POST {path} HTTP/1.1\r\nHost: test\r\n\r\n"),
            "200 OK",
        )
        .await?;
    let second = cluster.exchange(&format!("POST {path} HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\n\r\n1\r\n{{\r\n1\r\n}}\r\n0\r\n\r\n"), "200 OK").await?;
    assert_ne!(first["location"], second["location"]);
    for value in [first, second] {
        let location = FsPath::new(value["location"].as_str().unwrap());
        assert_eq!(load_savepoint(&LocalFileSystem, &location)?.job_id, id);
        dispose_savepoint(&LocalFileSystem, &location)?;
    }
    let address = cluster.rest.local_addr();
    let mut idle = TcpStream::connect(address).await?;
    idle.write_all(b"GET /jobs HTTP/1.1\r\n").await?;
    timeout(Duration::from_secs(2), cluster.close())
        .await
        .expect("shutdown waited for idle connection")?;
    assert!(TcpStream::connect(address).await.is_err());
    Ok(())
}

#[tokio::test]
async fn post_jobs_uses_request_delay_then_cluster_delay_then_zero() -> Result<()> {
    for (configured, requested, expected) in [
        (None, None, 0),
        (Some(25), None, 25),
        (Some(25), Some(0), 0),
        (Some(25), Some(7), 7),
    ] {
        let args = configured
            .into_iter()
            .map(|ms| format!("-Dexecution.step-delay-ms={ms}").into());
        let (config, _) = crate::bootstrap_config(args)?;
        let cluster = Cluster::start_with_settings(SessionSettings {
            step_delay_ms: crate::step_delay_ms(&config)?,
            ..Default::default()
        })
        .await?;
        let versioned = json!({
            "schema_version":1, "job_name":"versioned",
            "vertices":[{"id":"s","name":"input","values":[1]}]
        });
        let graph = json!({
            "job_name":"standard",
            "vertices":[{"id":flink_core::JobVertexID::new(), "name":"input", "parallelism":1,
                         "operator_ids":[], "inputs":[], "results":[], "metadata":{"m16.elements":"[1]"}}]
        });
        for mut body in [versioned, graph.clone(), json!({"jobGraph":graph})] {
            let id = JobID::new();
            if let Some(graph) = body.get_mut("jobGraph") {
                graph["job_id"] = json!(id);
            } else {
                body["job_id"] = json!(id);
            }
            if let Some(ms) = requested {
                body["step_delay_ms"] = json!(ms);
            }
            cluster
                .request("POST", "/v1/jobs", &body.to_string(), "202 Accepted")
                .await?;
            // Inspect the dispatched spec rather than racing a timer or a RUNNING poll.
            assert_eq!(
                cluster.rest.handler.submitted_step_delay_ms(id),
                Some(expected),
                "{body}"
            );
        }
        cluster.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn standard_submission_reframes_chunks_and_validates_metadata_before_dispatch() -> Result<()>
{
    let cluster = Cluster::start().await?;
    let id = JobID::new();
    let mut graph = json!({
        "job_id": id, "job_name": "monitor",
        "vertices": [{
            "id": flink_core::JobVertexID::new(), "name": "input", "parallelism": 1,
            "operator_ids": [], "inputs": [], "results": []
        }]
    });
    for metadata in [
        json!({"m16.execution_mode":"jvm_worker"}),
        json!({"m16.execution_mode":"unknown"}),
        json!({"m16.elements":"[invalid]"}),
    ] {
        graph["vertices"][0]["metadata"] = metadata;
        cluster
            .request("POST", "/v1/jobs", &graph.to_string(), "400 Bad Request")
            .await?;
    }
    assert!(cluster.client.list_jobs().await?.is_empty());
    // A similarly named metadata key must not switch the wire format.
    graph["vertices"][0]["metadata"] = json!({"schema_version":"1","m16.elements":"[7,8]"});
    let body = json!({"jobGraph":graph,"parallelism":2}).to_string();
    let chunked = format!(
        "POST /v1/jobs HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n",
        body.len()
    );
    assert_eq!(
        cluster.exchange(&chunked, "202 Accepted").await?,
        json!({"jobid":id})
    );
    let details = cluster
        .request("GET", &format!("/jobs/{id}"), "", "200 OK")
        .await?;
    assert_eq!(details["vertices"][0]["parallelism"], 2);
    cluster.close().await
}

#[tokio::test]
async fn bound_application_rejects_both_monitor_submission_routes() -> Result<()> {
    let mut cluster = Cluster::start().await?;
    cluster.rest.shutdown().await?;
    let file = crate::JobGraphLoader::from_json(
        r#"{"schema_version":1,"job_name":"bound","vertices":[{"id":"s","name":"input"}]}"#,
    )?;
    let plan = JobGraphExecution::new(file, 1, 0)?;
    let mut other = plan.job_graph().clone();
    other.job_id = JobID::new();
    cluster.rest =
        RestServer::bind_application("127.0.0.1:0", cluster.client.clone(), plan).await?;
    let body = json!(other).to_string();
    cluster
        .request("POST", "/v1/jobs", &body, "405 Method Not Allowed")
        .await?;
    let upload = cluster
        .request("POST", "/jars/upload", &body, "200 OK")
        .await?;
    let path = format!("/jars/{}/run", upload["filename"].as_str().unwrap());
    cluster
        .request("POST", &path, "{}", "400 Bad Request")
        .await?;
    assert_eq!(cluster.client.list_jobs().await?.len(), 1);
    cluster.close().await
}

#[tokio::test]
async fn job_submission_validates_framing_and_graph_before_reserving_slots() -> Result<()> {
    let cluster = Cluster::start().await?;
    let id = JobID::new();
    let mut job = json!({
        "schema_version":1, "job_id":id, "job_name":"fan in",
        "vertices":[{"id":"s","name":"s","parallelism":3},{"id":"t","name":"t"}],
        "edges":[{"source":"s","target":"t"},{"source":"t","target":"s"}],
        "target_count":5,"step_delay_ms":0
    });
    for body in ["{", "{}", &job.to_string()] {
        cluster
            .request("POST", "/v1/jobs", body, "400 Bad Request")
            .await?;
    }
    for header in [
        "Content-Length: 2\r\nContent-Length: 2",
        "Content-Length: 2\r\nTransfer-Encoding: chunked",
    ] {
        cluster
            .exchange(
                &format!("POST /jobs HTTP/1.1\r\nHost: test\r\n{header}\r\n\r\n{{}}"),
                "400 Bad Request",
            )
            .await?;
    }
    cluster
        .exchange(
            "POST /jobs HTTP/1.1\r\nHost: test\r\nContent-Length: 9000000\r\n\r\n",
            "413 Payload Too Large",
        )
        .await?;
    assert!(cluster.client.list_jobs().await?.is_empty());
    job["edges"].as_array_mut().unwrap().pop();
    let body = job.to_string();
    let chunked = format!("POST /jobs HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n", body.len());
    let response = cluster.exchange(&chunked, "202 Accepted").await?;
    assert_eq!(response["job_id"], id.to_string());
    assert!(matches!(
        response["status"].as_str(),
        Some("RUNNING" | "FINISHED")
    ));
    cluster
        .request("POST", "/v1/jobs", &body, "409 Conflict")
        .await?;
    timeout(Duration::from_secs(3), async {
        loop {
            let report = cluster.rest.job_report(id).await?;
            if report.status.is_terminal() {
                assert_eq!(report.outputs, [(0, 45)].into());
                return Ok::<(), rh_common_error::RhError>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()?;
    cluster.close().await
}

#[tokio::test]
async fn job_graph_stop_reduces_only_a_drained_prefix() -> Result<()> {
    let cluster = Cluster::start().await?;
    for drain in [false, true] {
        let id = JobID::new();
        let body = json!({
            "schema_version":1, "job_id":id, "job_name":"bounded source",
            "vertices":[{"id":"s","name":"values","parallelism":2,"values":[3,7,11,13]},
                        {"id":"t","name":"total"}],
            "edges":[{"source":"s","target":"t"}], "step_delay_ms":60_000
        });
        cluster
            .request("POST", "/v1/jobs", &body.to_string(), "202 Accepted")
            .await?;
        let saved = cluster
            .request(
                "POST",
                &format!("/jobs/{id}/savepoints"),
                &json!({"cancel-job":true, "drain":drain}).to_string(),
                "200 OK",
            )
            .await?;
        let report = cluster.rest.job_report(id).await?;
        assert_eq!(report.status, JobStatus::Finished);
        if drain {
            assert_eq!(report.stop_mode, Some(StopMode::Terminate));
            assert_eq!(report.outputs, [(0, 10)].into());
        } else {
            assert_eq!(report.stop_mode, Some(StopMode::Suspend));
            assert!(report.outputs.is_empty());
        }
        dispose_savepoint(
            &LocalFileSystem,
            &FsPath::new(saved["location"].as_str().unwrap()),
        )?;
    }
    cluster.close().await
}

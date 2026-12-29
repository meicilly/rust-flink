mod contracts;
mod dashboard;

use super::*;
use flink_core::{IntermediateDataSetID, JobVertexID};
use rh_common_error::Result;
use serde_json::{json, Value};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

async fn start() -> Result<(WebMonitorServer, InMemoryBackend, JobID)> {
    let backend = InMemoryBackend::new(2, 6);
    let id = JobID::new();
    backend.add_job(id, "计数器 <script>", 2).await?;
    let server = WebMonitorServer::bind("127.0.0.1:0", backend.clone()).await?;
    assert_ne!(server.local_addr().port(), 0);
    Ok((server, backend, id))
}

async fn exchange(server: &WebMonitorServer, raw: &str, status: &str) -> Result<String> {
    exchange_typed(server, raw, status, "application/json").await
}

async fn exchange_typed(
    server: &WebMonitorServer,
    raw: &str,
    status: &str,
    media_type: &str,
) -> Result<String> {
    let mut stream = TcpStream::connect(server.local_addr()).await?;
    for chunk in raw.as_bytes().chunks(7) {
        stream.write_all(chunk).await?;
    }
    // Leave our write side open. The monitor must consume precisely one request.
    let mut reply = String::new();
    timeout(Duration::from_secs(3), stream.read_to_string(&mut reply))
        .await
        .expect("monitor stalled")?;
    let (headers, body) = reply.split_once("\r\n\r\n").unwrap();
    assert_eq!(
        headers.lines().next().unwrap(),
        format!("HTTP/1.1 {status}"),
        "{body}"
    );
    assert!(headers.contains("Connection: close"));
    assert!(headers
        .lines()
        .any(|h| h == format!("Content-Length: {}", body.len())));
    let expected = format!("Content-Type: {media_type}; charset=utf-8");
    assert!(headers.lines().any(|line| line == expected), "{headers}");
    if status.starts_with("405") {
        assert!(headers.contains("Allow: "));
    }
    Ok(body.into())
}

async fn log_text(server: &WebMonitorServer, path: &str) -> Result<String> {
    exchange_typed(
        server,
        &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n"),
        "200 OK",
        "text/plain",
    )
    .await
}

async fn request(
    server: &WebMonitorServer,
    method: &str,
    path: &str,
    body: &str,
    status: &str,
) -> Result<Value> {
    let raw = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\ncontent-length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len(),
    );
    let reply = exchange(server, &raw, status).await?;
    let value: Value = serde_json::from_str(&reply).unwrap();
    if !status.starts_with('2') {
        assert!(value["errors"][0].is_string(), "{value}");
    }
    Ok(value)
}

#[tokio::test]
async fn dashboard_and_monitoring_routes_at_both_versions() -> Result<()> {
    let (server, _, id) = start().await?;
    let html = exchange_typed(
        &server,
        "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n",
        "200 OK",
        "text/html",
    )
    .await?;
    for expected in [
        "Apache Flink Web Dashboard",
        "<flink-root>",
        "main.",
        "styles.",
    ] {
        assert!(html.contains(expected));
    }
    for prefix in ["", "/v1"] {
        let overview = request(&server, "GET", &format!("{prefix}/overview"), "", "200 OK").await?;
        assert_eq!(
            overview,
            json!({
                "taskmanagers": 2, "slots-total": 6, "slots-available": 4,
                "jobs-running": 1, "jobs-finished": 0, "jobs-cancelled": 0,
                "jobs-failed": 0, "flink-version": "2.0.0", "flink-commit": "unknown",
            })
        );
        let list = request(
            &server,
            "GET",
            &format!("{prefix}/jobs?unused=1"),
            "",
            "200 OK",
        )
        .await?;
        assert_eq!(list["jobs"].as_array().unwrap().len(), 1);
        assert_eq!(list["jobs"][0]["id"], id.to_string());
        assert_eq!(list["jobs"][0]["status"], "RUNNING");
        let job = format!("{prefix}/jobs/{id}");
        let details = request(&server, "GET", &job, "", "200 OK").await?;
        assert_eq!(details["jid"], id.to_string());
        assert_eq!(details["name"], "计数器 <script>");
        assert_eq!(details["state"], "RUNNING");
        assert!(details["start-time"].as_i64().unwrap() > 0);
        assert_eq!(details["end-time"], -1);
        assert!(details["duration"].as_i64().unwrap() >= 0);
        assert_eq!(details["vertices"][0]["parallelism"], 2);
        let stats = request(&server, "GET", &format!("{job}/checkpoints"), "", "200 OK").await?;
        assert_eq!(
            stats["counts"],
            json!({"total":0, "completed":0, "in_progress":0, "failed":0, "restored":0})
        );
        assert_eq!(
            stats["latest"],
            json!({"completed":null, "savepoint":null, "failed":null, "restored":null})
        );
        assert_eq!(stats["history"], json!([]));
        assert_eq!(stats["summary"]["state_size"]["avg"], 0);
    }
    server.shutdown().await
}

#[tokio::test]
async fn ordinary_and_stop_savepoints_update_checkpoint_history() -> Result<()> {
    let (server, backend, id) = start().await?;
    backend.complete_checkpoint(id).await?;
    let path = format!("/jobs/{id}/savepoints");
    let first = request(&server, "POST", &path, "", "200 OK").await?;
    assert_eq!(first["checkpoint-id"], 2);
    assert_eq!(first["status"], "COMPLETED");
    assert!(first["location"].as_str().unwrap().starts_with("memory://"));
    assert_eq!(backend.list_jobs().await?[0].status, JobStatus::Running);
    let options = json!({"target-directory": "/状态/", "cancel-job": true, "drain": true});
    let last = request(
        &server,
        "POST",
        &format!("/v1{path}"),
        &options.to_string(),
        "200 OK",
    )
    .await?;
    assert_eq!(last["checkpoint-id"], 3);
    assert_ne!(first["request-id"], last["request-id"]);
    assert!(last["location"]
        .as_str()
        .unwrap()
        .starts_with("/状态/savepoint-"));
    assert_eq!(backend.stop_mode(id).await, Some(StopMode::Terminate));
    let stats = request(
        &server,
        "GET",
        &format!("/jobs/{id}/checkpoints"),
        "",
        "200 OK",
    )
    .await?;
    assert_eq!(stats["counts"]["total"], 3);
    assert_eq!(stats["counts"]["completed"], 3);
    assert_eq!(stats["latest"]["completed"]["id"], 1);
    assert_eq!(
        stats["latest"]["savepoint"]["external_path"],
        last["location"]
    );
    assert_eq!(stats["history"][0]["id"], 3);
    assert_eq!(stats["history"][1]["external_path"], first["location"]);
    assert_eq!(stats["history"][2]["is_savepoint"], false);
    let details = request(&server, "GET", &format!("/jobs/{id}"), "", "200 OK").await?;
    assert_eq!(details["state"], "FINISHED");
    assert!(details["end-time"].as_i64() >= details["start-time"].as_i64());
    assert_eq!(backend.overview().await?.slots_available, 6);
    request(&server, "POST", &path, "{}", "409 Conflict").await?;
    server.shutdown().await
}

#[tokio::test]
async fn cancellation_checks_mode_before_mutating_the_job() -> Result<()> {
    let (server, backend, id) = start().await?;
    let job = format!("/jobs/{id}");
    for query in [
        "mode=stop",
        "mode",
        "mode=",
        "mode=cancel&mode=stop",
        "m%6fde=stop",
        "mode=%xx",
    ] {
        request(
            &server,
            "PATCH",
            &format!("{job}?{query}"),
            "",
            "400 Bad Request",
        )
        .await?;
    }
    assert_eq!(backend.overview().await?.jobs_running, 1);
    let other = JobID::new();
    backend.add_job(other, "other", 1).await?;
    let encoded = JobID::new();
    backend.add_job(encoded, "encoded", 1).await?;
    for target in [
        format!("{job}?mode=cancel"),
        format!("/v1/jobs/{other}"),
        format!("/jobs/{encoded}?verbose=true&mode=%63ancel"),
    ] {
        assert_eq!(
            request(&server, "PATCH", &target, "", "202 Accepted").await?,
            json!({})
        );
    }
    assert_eq!(backend.overview().await?.jobs_cancelled, 3);
    assert_eq!(backend.overview().await?.slots_available, 6);
    assert_eq!(
        backend.job_details(id).await?.unwrap().state,
        JobStatus::Canceled
    );
    assert_eq!(backend.job_checkpoints(id).await?.unwrap().counts.total, 0);
    server.shutdown().await
}

#[tokio::test]
async fn invalid_routes_methods_and_json_return_flink_errors() -> Result<()> {
    let (server, backend, id) = start().await?;
    for path in ["/jobs/bad-id/savepoints", "/v1/jobs/bad-id/savepoints"] {
        assert_eq!(
            request(&server, "POST", path, "", "400 Bad Request").await?,
            json!({"errors": ["Invalid job ID"]})
        );
    }
    let missing = format!("/v1/jobs/{}", JobID::new());
    for (method, path) in [
        ("GET", "/v1unknown/overview".into()),
        ("GET", "/v2/jobs".into()),
        ("GET", missing.clone()),
        ("GET", format!("{missing}/checkpoints")),
        ("POST", format!("{missing}/savepoints")),
        ("PATCH", missing),
    ] {
        request(&server, method, &path, "", "404 Not Found").await?;
    }
    let path = format!("/jobs/{id}");
    for (method, route) in [
        ("POST", "/overview".into()),
        ("PUT", "/v1/jobs".into()),
        ("DELETE", path.clone()),
        ("POST", format!("{path}/checkpoints")),
        ("GET", format!("{path}/savepoints")),
    ] {
        request(&server, method, &route, "", "405 Method Not Allowed").await?;
    }
    for invalid in [
        "{",
        "[]",
        "null",
        r#"{"cancel-job":1}"#,
        r#"{"drain":"true"}"#,
        r#"{"target-directory":" "}"#,
        r#"{"unknown":true}"#,
    ] {
        request(
            &server,
            "POST",
            &format!("{path}/savepoints"),
            invalid,
            "400 Bad Request",
        )
        .await?;
    }
    assert_eq!(backend.job_checkpoints(id).await?.unwrap().counts.total, 0);
    server.shutdown().await
}

#[tokio::test]
async fn bounded_framing_and_shutdown_with_a_partial_request() -> Result<()> {
    let (server, _, id) = start().await?;
    let start = format!("POST /jobs/{id}/savepoints HTTP/1.1\r\nHost: localhost\r\n");
    for header in [
        "Content-Length: -1",
        "Content-Length: 1\r\nContent-Length: 1",
        "Transfer-Encoding: chunked\r\nContent-Length: 0",
    ] {
        exchange(
            &server,
            &format!("{start}{header}\r\n\r\n"),
            "400 Bad Request",
        )
        .await?;
    }
    exchange(
        &server,
        &format!("{start}Content-Length: 99999999\r\n\r\n"),
        "413 Payload Too Large",
    )
    .await?;
    let chunked =
        format!("{start}Transfer-Encoding: chunked\r\n\r\n1\r\n{{\r\n1\r\n}}\r\n0\r\n\r\n");
    let body = exchange(&server, &chunked, "200 OK").await?;
    assert_eq!(
        serde_json::from_str::<SavepointResponse>(&body)
            .unwrap()
            .checkpoint_id,
        1
    );
    let address = server.local_addr();
    let mut idle = TcpStream::connect(address).await?;
    idle.write_all(b"GET /jobs HTTP/1.1\r\n").await?;
    request(&server, "GET", "/jobs", "", "200 OK").await?;
    timeout(Duration::from_secs(2), server.shutdown())
        .await
        .expect("idle connection blocked shutdown")?;
    assert!(TcpStream::connect(address).await.is_err());
    Ok(())
}

// Two producers, deliberately listed in a different order to the input gates.
// Neither the data set IDs nor the type numbers are vertex IDs or input indices.
fn join_graph(id: JobID) -> Value {
    let left = JobVertexID::new();
    let right = JobVertexID::new();
    let join = JobVertexID::new();
    let a = IntermediateDataSetID::new();
    let b = IntermediateDataSetID::new();
    json!({
        "job_id": id, "job_name": "库存关联",
        "vertices": [
            {
                "id": left, "name": "Stock <source>", "operator_ids": [], "parallelism": 1,
                "max_parallelism": 8, "inputs": [],
                "results": [{"id": a, "producer": left, "result_type": "Blocking"}]
            },
            {
                "id": right, "name": "Orders", "operator_ids": [], "parallelism": 2,
                "max_parallelism": null, "inputs": [],
                "results": [{"id": b, "producer": right, "result_type": "PipelinedBounded"}]
            },
            {
                "id": join, "name": "Join", "operator_ids": [], "parallelism": 2,
                "max_parallelism": 8, "results": [],
                "inputs": [
                    {"source": b, "target": join, "distribution_pattern": "Pointwise",
                     "is_broadcast": false, "is_forward": true, "type_number": 7},
                    {"source": a, "target": join, "distribution_pattern": "AllToAll",
                     "is_broadcast": true, "is_forward": false, "type_number": 4}
                ]
            }
        ]
    })
}

#[tokio::test]
async fn wrapped_submission_publishes_the_whole_graph_before_acknowledgement() -> Result<()> {
    let backend = InMemoryBackend::new(2, 4);
    let server = WebMonitorServer::bind("127.0.0.1:0", backend.clone()).await?;
    let id = JobID::new();
    let graph = join_graph(id);
    let body = json!({
        "jobGraph": graph, "parallelism": 3,
        "fromSavepoint": "memory://snapshots/42",
        "allowNonRestoredState": true,
        "dynamicProperties": {"pipeline.name": "private-property"}
    });
    let reply = request(&server, "POST", "/jobs", &body.to_string(), "202 Accepted").await?;
    assert_eq!(reply, json!({"jobid": id}));
    let job = format!("/jobs/{id}");
    let details = request(&server, "GET", &job, "", "200 OK").await?;
    assert_eq!(details["state"], "RUNNING");
    assert_eq!(details["vertices"].as_array().unwrap().len(), 3);
    let reply = request(&server, "GET", &format!("/v1{job}/plan"), "", "200 OK").await?;
    let plan = &reply["plan"];
    assert_eq!(plan["jid"], id.to_string());
    assert_eq!(plan["name"], graph["job_name"]);
    assert_eq!(plan["type"], "STREAMING");
    let nodes = plan["nodes"].as_array().unwrap();
    assert_eq!(nodes.len(), 3);
    for (i, node) in nodes.iter().enumerate() {
        assert_eq!(node["id"], graph["vertices"][i]["id"]);
        assert_eq!(node["operator"], graph["vertices"][i]["name"]);
        assert!(node["operator_strategy"].is_string());
        assert_eq!(node["optimizer_properties"], json!({}));
        assert_eq!(node["parallelism"], 3);
        assert_eq!(details["vertices"][i]["parallelism"], 3);
        assert_eq!(details["vertices"][i]["id"], node["id"]);
        assert_eq!(details["vertices"][i]["status"], "RUNNING");
    }
    assert_eq!(nodes[0]["description"], "Stock &lt;source&gt;");
    assert_eq!(nodes[0]["inputs"], json!([]));
    assert_eq!(nodes[1]["inputs"], json!([]));
    assert_eq!(
        nodes[2]["inputs"],
        json!([
            {"num": 0, "id": nodes[1]["id"], "ship_strategy": "FORWARD", "exchange": "pipelined_bounded"},
            {"num": 1, "id": nodes[0]["id"], "ship_strategy": "BROADCAST", "exchange": "blocking"}
        ])
    );
    let vertex = format!("{job}/vertices/{}", nodes[2]["id"].as_str().unwrap());
    let pressure = request(
        &server,
        "GET",
        &format!("{vertex}/backpressure"),
        "",
        "200 OK",
    )
    .await?;
    assert_eq!(pressure["subtasks"].as_array().unwrap().len(), 3);
    let flame = request(
        &server,
        "GET",
        &format!("{vertex}/flamegraph"),
        "",
        "200 OK",
    )
    .await?;
    assert_eq!(flame["data"]["children"][0]["name"], "Join");
    let log = log_text(&server, "/jobmanager/log").await?;
    assert!(log.contains(&id.to_string()) && log.contains("库存关联"));
    assert!(!log.contains("private-property"));
    let options = backend.submission_options(id).await.unwrap();
    assert_eq!(options.parallelism, Some(3));
    assert_eq!(
        options.from_savepoint.as_deref(),
        Some("memory://snapshots/42")
    );
    assert_eq!(options.allow_non_restored_state, Some(true));
    assert_eq!(
        options.dynamic_properties.unwrap()["pipeline.name"],
        "private-property"
    );
    assert_eq!(
        backend.job_checkpoints(id).await?.unwrap().counts.restored,
        1
    );
    assert_eq!(backend.overview().await?.slots_available, 1);
    request(
        &server,
        "POST",
        &format!("{job}/savepoints"),
        "{}",
        "200 OK",
    )
    .await?;
    request(&server, "PATCH", &job, "", "202 Accepted").await?;
    assert_eq!(backend.overview().await?.slots_available, 4);
    let canceled = request(&server, "GET", &job, "", "200 OK").await?;
    assert!(canceled["vertices"]
        .as_array()
        .unwrap()
        .iter()
        .all(|v| v["status"] == "CANCELED"));
    server.shutdown().await
}

#[tokio::test]
async fn raw_graph_alias_keeps_individual_parallelism_and_duplicate_submission_is_atomic(
) -> Result<()> {
    let backend = InMemoryBackend::new(1, 2);
    let server = WebMonitorServer::bind("127.0.0.1:0", backend.clone()).await?;
    let id = JobID::new();
    let body = join_graph(id).to_string();
    let (first, second) = tokio::join!(
        request_status(&server, "/v1/jobs/submit", &body),
        request_status(&server, "/jobs", &body)
    );
    let mut codes = [first?, second?];
    codes.sort();
    assert_eq!(codes, [202, 409]);
    let plan = request(&server, "GET", &format!("/jobs/{id}/plan"), "", "200 OK").await?;
    let nodes = &plan["plan"]["nodes"];
    assert_eq!(nodes[0]["parallelism"], 1);
    assert_eq!(nodes[1]["parallelism"], 2);
    assert_eq!(nodes[2]["parallelism"], 2);
    assert_eq!(backend.overview().await?.slots_available, 0);
    assert_eq!(backend.list_jobs().await?.len(), 1);
    let log = log_text(&server, "/jobmanager/log").await?;
    assert_eq!(log.matches("Submitted").count(), 1);
    server.shutdown().await
}

async fn request_status(server: &WebMonitorServer, path: &str, body: &str) -> Result<u16> {
    let mut stream = TcpStream::connect(server.local_addr()).await?;
    let raw = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(raw.as_bytes()).await?;
    let (code, bytes) = timeout(
        Duration::from_secs(3),
        http::read_response(&mut stream, 4096),
    )
    .await
    .expect("submission stalled")?;
    let reply: Value = serde_json::from_slice(&bytes).unwrap();
    if code == 202 {
        let graph: Value = serde_json::from_str(body).unwrap();
        assert_eq!(reply["jobid"], graph["job_id"]);
    } else {
        assert!(reply["errors"][0].is_string());
    }
    Ok(code)
}

#[tokio::test]
async fn invalid_submissions_are_rejected_before_registering_or_logging_a_job() -> Result<()> {
    let backend = InMemoryBackend::new(1, 8);
    let server = WebMonitorServer::bind("127.0.0.1:0", backend.clone()).await?;
    let id = JobID::new();
    let graph = join_graph(id);
    let before = log_text(&server, "/jobmanager/log").await?;
    for (pointer, bad) in [
        ("/job_name", json!("  ")),
        ("/vertices", json!([])),
        ("/vertices/0/name", json!("")),
        ("/vertices/0/parallelism", json!(0)),
        ("/vertices/0/results/0/producer", json!(JobVertexID::new())),
        (
            "/vertices/2/inputs/0/source",
            json!(IntermediateDataSetID::new()),
        ),
        (
            "/vertices/2/inputs/0/target",
            graph["vertices"][1]["id"].clone(),
        ),
        ("/vertices/2/id", graph["vertices"][0]["id"].clone()),
    ] {
        let mut bad_graph = graph.clone();
        *bad_graph.pointer_mut(pointer).unwrap() = bad;
        request(
            &server,
            "POST",
            "/jobs",
            &bad_graph.to_string(),
            "400 Bad Request",
        )
        .await?;
    }
    let mut cyclic = graph.clone();
    cyclic["vertices"][0]["inputs"] = json!([{
        "source": graph["vertices"][0]["results"][0]["id"], "target": graph["vertices"][0]["id"],
        "distribution_pattern":"AllToAll", "is_broadcast":false, "is_forward":false, "type_number":0
    }]);
    for bad in [
        cyclic,
        json!({"jobGraph": graph, "parallelism": 0}),
        json!({"jobGraph": graph, "parallelism": 9}),
        json!({"jobGraph": graph, "fromSavepoint":"   "}),
        json!({"jobGraph": graph, "allowNonRestoredState": "false"}),
        json!({"jobGraph": graph, "dynamicProperties": {"key": 1}}),
        json!({"jobGraph": null}),
        json!([]),
    ] {
        request(
            &server,
            "POST",
            "/jobs/submit",
            &bad.to_string(),
            "400 Bad Request",
        )
        .await?;
    }
    request(&server, "POST", "/jobs", "{", "400 Bad Request").await?;
    request(
        &server,
        "GET",
        &format!("/jobs/{id}/plan"),
        "",
        "404 Not Found",
    )
    .await?;
    assert_eq!(backend.overview().await?.slots_available, 8);
    assert!(backend.list_jobs().await?.is_empty());
    assert_eq!(log_text(&server, "/jobmanager/log").await?, before);
    server.shutdown().await
}

#[tokio::test]
async fn backpressure_uses_the_worst_subtask_and_inclusive_thresholds() -> Result<()> {
    let (server, backend, id) = start().await?;
    let vertex = JobVertexID::from_bytes(*id.as_bytes());
    let path = format!("/v1/jobs/{id}/vertices/{vertex}/backpressure");
    let first = request(&server, "GET", &path, "", "200 OK").await?;
    let second = request(&server, "GET", &path, "", "200 OK").await?;
    assert_eq!(first["status"], "ok");
    assert!(first["end-timestamp"].as_i64().unwrap() > 0);
    assert_eq!(first["subtasks"], second["subtasks"]);
    assert_eq!(first["subtasks"].as_array().unwrap().len(), 2);

    for (ratio, expected) in [
        (0.10, "ok"),
        (0.100_001, "low"),
        (0.50, "low"),
        (0.500_001, "high"),
    ] {
        let sample = BackPressureSample {
            end_timestamp: 1_700_000_000_123,
            subtasks: vec![
                SubtaskSample {
                    ratio,
                    idle_ratio: 0.125,
                    busy_ratio: 0.875 - ratio,
                },
                SubtaskSample {
                    ratio: 0.05,
                    idle_ratio: 0.25,
                    busy_ratio: 0.70,
                },
            ],
        };
        backend.set_backpressure_sample(id, vertex, sample).await?;
        let value = request(&server, "GET", &path, "", "200 OK").await?;
        assert_eq!(value["backpressure-level"], expected);
        assert_eq!(value["end-timestamp"], 1_700_000_000_123i64);
        let subtasks = value["subtasks"].as_array().unwrap();
        assert_eq!(subtasks.len(), 2);
        assert_eq!(subtasks[0]["subtask"], 0);
        assert_eq!(subtasks[0]["backpressure-level"], expected);
        assert_eq!(subtasks[0]["ratio"], ratio);
        assert_eq!(subtasks[0]["idleRatio"], 0.125);
        assert!((subtasks[0]["busyRatio"].as_f64().unwrap() - (0.875 - ratio)).abs() < 1e-12);
        assert_eq!(
            subtasks[1],
            json!({
                "subtask": 1, "backpressure-level": "ok", "ratio": 0.05, "idleRatio": 0.25, "busyRatio": 0.7
            })
        );
    }
    let invalid = BackPressureSample {
        end_timestamp: 0,
        subtasks: vec![
            SubtaskSample {
                ratio: f64::NAN,
                idle_ratio: 0.1,
                busy_ratio: 0.1
            };
            2
        ],
    };
    assert!(backend
        .set_backpressure_sample(id, vertex, invalid)
        .await
        .is_err());
    assert_eq!(
        request(&server, "GET", &path, "", "200 OK").await?["backpressure-level"],
        "high"
    );
    server.shutdown().await
}

#[tokio::test]
async fn flamegraph_normalizes_types_and_preserves_inclusive_tree_counts() -> Result<()> {
    let (server, _, id) = start().await?;
    let path = format!("/jobs/{id}/vertices/{id}/flamegraph");
    for (query, expected) in [
        ("", "on_cpu"),
        ("?type=on-cpu", "on_cpu"),
        ("?type=ON_CPU", "on_cpu"),
        ("?type=off-cpu", "off_cpu"),
        ("?type=Off_CpU", "off_cpu"),
        ("?type=full", "full"),
        ("?ty%70e=FuLL", "full"),
    ] {
        let flame = request(&server, "GET", &format!("{path}{query}"), "", "200 OK").await?;
        assert!(flame["endTimestamp"].as_i64().unwrap() > 0);
        assert_eq!(flame["type"], expected);
        assert_eq!(flame["graphType"], expected);
        let root = &flame["data"];
        assert_eq!(root["name"], "root");
        let operator = &root["children"][0];
        assert_eq!(operator["name"], "计数器 <script>");
        assert_eq!(operator["value"], root["value"]);
        let frames = operator["children"].as_array().unwrap();
        assert_eq!(frames.len(), if expected == "full" { 2 } else { 1 });
        let mut total = 0;
        for frame in frames {
            assert!(frame["name"].is_string());
            assert_eq!(frame["children"], json!([]));
            total += frame["value"].as_u64().unwrap();
        }
        assert!(total > 0);
        assert_eq!(root["value"], total);
    }
    for query in [
        "type=cpu",
        "type",
        "type=",
        "type=full&type=full",
        "type=%ff",
        "type=%xx",
    ] {
        request(
            &server,
            "GET",
            &format!("{path}?{query}"),
            "",
            "400 Bad Request",
        )
        .await?;
    }
    server.shutdown().await
}

#[tokio::test]
async fn plans_and_vertex_routes_validate_identity_and_method() -> Result<()> {
    let (server, _, id) = start().await?;
    let missing = JobID::new();
    let plan = request(&server, "GET", &format!("/jobs/{id}/plan"), "", "200 OK").await?;
    assert_eq!(plan["plan"]["nodes"][0]["id"], id.to_string());
    assert_eq!(plan["plan"]["nodes"][0]["inputs"], json!([]));
    for resource in ["backpressure", "flamegraph"] {
        for base in [
            format!("/v1/jobs/{missing}/vertices/{id}"),
            format!("/jobs/{id}/vertices/{missing}"),
            format!("/jobs/{id}/vertices/bad"),
            format!("/jobs/bad/vertices/{id}"),
        ] {
            request(
                &server,
                "GET",
                &format!("{base}/{resource}"),
                "",
                "404 Not Found",
            )
            .await?;
        }
        let path = format!("/jobs/{id}/vertices/{id}/{resource}");
        request(&server, "PATCH", &path, "", "405 Method Not Allowed").await?;
    }
    for path in [format!("/jobs/{missing}/plan"), "/jobs/invalid/plan".into()] {
        request(&server, "GET", &path, "", "404 Not Found").await?;
    }
    for path in [
        format!("/jobs/{id}/plan"),
        "/jobmanager/log".into(),
        "/taskmanagers/tm-0/log".into(),
    ] {
        request(&server, "POST", &path, "", "405 Method Not Allowed").await?;
    }
    server.shutdown().await
}

#[tokio::test]
async fn logs_follow_real_transitions_and_truncate_at_utf8_boundaries() -> Result<()> {
    let (server, _, id) = start().await?;
    let jm = "/jobmanager/log";
    let tm = "/v1/taskmanagers/tm-0/log";
    for (path, component) in [(jm, "JobManager"), (tm, "TaskManager tm-0")] {
        let full = log_text(&server, path).await?;
        assert!(full.contains(component));
        assert!(full.contains("Submitted") && full.contains("RUNNING"));
        assert!(full.contains(&id.to_string()) && full.contains("计数器"));
        let last = log_text(&server, &format!("{path}?tail=1")).await?;
        assert!(last.contains("RUNNING"));
        assert_eq!(last.lines().count(), 1);
        assert!(full.ends_with(&last));
        let cut = full.rfind("计数器").unwrap() + 1;
        let bytes = full.len() - cut;
        let suffix = log_text(&server, &format!("{path}?maxBytes={bytes}")).await?;
        assert_eq!(suffix, &full[cut + 2..]);
        assert!(suffix.len() <= bytes);
        assert_eq!(
            log_text(&server, &format!("{path}?tail=1&maxBytes=5")).await?,
            "pt>)\n"
        );
        assert_eq!(log_text(&server, &format!("{path}?tail=0")).await?, "");
        assert_eq!(log_text(&server, &format!("{path}?maxBytes=0")).await?, "");
    }
    request(&server, "PATCH", &format!("/jobs/{id}"), "", "202 Accepted").await?;
    for path in [jm, tm] {
        let line = log_text(&server, &format!("{path}?tail=1")).await?;
        assert!(line.contains("CANCELED") && line.contains(&id.to_string()));
    }
    for bad in ["tail=-1", "tail=1&t%61il=2", "maxBytes=NaN", "maxBytes="] {
        request(
            &server,
            "GET",
            &format!("{jm}?{bad}"),
            "",
            "400 Bad Request",
        )
        .await?;
    }
    for unknown in ["tm-2", "tm-00", "missing"] {
        request(
            &server,
            "GET",
            &format!("/taskmanagers/{unknown}/log"),
            "",
            "404 Not Found",
        )
        .await?;
    }
    server.shutdown().await
}

#[tokio::test]
async fn large_chunked_graph_has_a_separate_bounded_body_budget() -> Result<()> {
    let backend = InMemoryBackend::new(2, 4);
    let server = WebMonitorServer::bind("127.0.0.1:0", backend.clone()).await?;
    let id = JobID::new();
    let body = json!({
        "jobGraph": join_graph(id),
        "dynamicProperties": {"description": "x".repeat(70 * 1024)}
    })
    .to_string();
    let mut stream = TcpStream::connect(server.local_addr()).await?;
    stream.write_all(b"POST /v1/jobs/submit?client=test HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\n\r\n").await?;
    let expected = b"HTTP/1.1 100 Continue\r\n\r\n";
    let mut interim = [0; 25];
    timeout(Duration::from_secs(3), stream.read_exact(&mut interim))
        .await
        .expect("missing 100 Continue")?;
    assert_eq!(&interim, expected);
    for chunk in body.as_bytes().chunks(16 * 1024) {
        stream
            .write_all(format!("{:x}\r\n", chunk.len()).as_bytes())
            .await?;
        stream.write_all(chunk).await?;
        stream.write_all(b"\r\n").await?;
    }
    stream.write_all(b"0\r\n\r\n").await?;
    let (code, response) = timeout(
        Duration::from_secs(3),
        http::read_response(&mut stream, 4096),
    )
    .await
    .expect("chunked submission stalled")?;
    assert_eq!(code, 202);
    assert_eq!(
        serde_json::from_slice::<Value>(&response).unwrap(),
        json!({"jobid": id})
    );
    assert_eq!(
        backend
            .submission_options(id)
            .await
            .unwrap()
            .dynamic_properties
            .unwrap()["description"]
            .len(),
        70 * 1024
    );
    for (path, length) in [
        ("/jobs".to_owned(), 8 * 1024 * 1024 + 1),
        (format!("/jobs/{id}/savepoints"), 64 * 1024 + 1),
    ] {
        let raw =
            format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {length}\r\n\r\n");
        exchange(&server, &raw, "413 Payload Too Large").await?;
    }
    server.shutdown().await
}

// Like the cluster adapter, implement only the original six methods and
// supply the ordered vertices through the existing job-details projection.
struct LegacyBackend(InMemoryBackend, JobVertexID);

impl WebMonitorBackend for LegacyBackend {
    async fn overview(&self) -> Result<ClusterOverview> {
        self.0.overview().await
    }

    async fn list_jobs(&self) -> Result<Vec<JobSummary>> {
        self.0.list_jobs().await
    }

    async fn job_details(&self, id: JobID) -> Result<Option<JobDetailsInfo>> {
        let mut details = self.0.job_details(id).await?;
        if let Some(job) = &mut details {
            job.vertices.push(JobVertexInfo {
                id: self.1,
                name: "sink".into(),
                parallelism: 1,
                status: job.vertices[0].status,
            });
        }
        Ok(details)
    }

    async fn job_checkpoints(&self, id: JobID) -> Result<Option<CheckpointingStatistics>> {
        self.0.job_checkpoints(id).await
    }

    async fn trigger_savepoint(
        &self,
        id: JobID,
        target: Option<String>,
        cancel: bool,
        drain: bool,
    ) -> Result<Option<CheckpointInfo>> {
        self.0.trigger_savepoint(id, target, cancel, drain).await
    }

    async fn cancel_job(&self, id: JobID) -> Result<Option<()>> {
        self.0.cancel_job(id).await
    }
}

#[tokio::test]
async fn legacy_backend_inherits_plans_samples_and_log_views() -> Result<()> {
    let id = JobID::new();
    let sink = JobVertexID::new();
    let backend = InMemoryBackend::new(1, 2);
    backend.add_job(id, "source", 2).await?;
    let server = WebMonitorServer::bind("127.0.0.1:0", LegacyBackend(backend, sink)).await?;
    let plan = request(&server, "GET", &format!("/jobs/{id}/plan"), "", "200 OK").await?;
    let nodes = &plan["plan"]["nodes"];
    assert_eq!(nodes[1]["id"], sink.to_string());
    assert_eq!(nodes[1]["inputs"][0]["id"], id.to_string());
    assert_eq!(nodes[1]["inputs"][0]["ship_strategy"], "RESCALE");
    let path = format!("/jobs/{id}/vertices/{sink}");
    let pressure = request(
        &server,
        "GET",
        &format!("{path}/backpressure"),
        "",
        "200 OK",
    )
    .await?;
    assert_eq!(pressure["subtasks"].as_array().unwrap().len(), 1);
    let flame = request(&server, "GET", &format!("{path}/flamegraph"), "", "200 OK").await?;
    assert_eq!(flame["data"]["children"][0]["name"], "sink");
    assert!(log_text(&server, "/jobmanager/log")
        .await?
        .contains("RUNNING"));
    assert!(log_text(&server, "/taskmanagers/tm%2D0/log")
        .await?
        .contains("source"));
    request(
        &server,
        "POST",
        "/jobs",
        &join_graph(JobID::new()).to_string(),
        "405 Method Not Allowed",
    )
    .await?;
    server.shutdown().await
}

const HTML: &str = include_str!("dashboard.html");
const CSS: &str = include_str!("assets/app.css");
const JS: &str = include_str!("assets/app.js");

#[test]
fn embedded_dashboard_is_self_contained() {
    for expected in [
        "Rust-Flink Web UI",
        "fetch('/overview')",
        "fetch('/jobs')",
        "<table>",
    ] {
        assert!(HTML.contains(expected));
    }
    for (name, source) in [("html", HTML), ("css", CSS), ("js", JS)] {
        let lower = source.to_ascii_lowercase();
        for external in [
            "http://",
            "https://",
            "unpkg",
            "jsdelivr",
            "cdnjs",
            "fonts.googleapis",
            "fonts.gstatic",
            "\"//",
            "'//",
            "url(//",
            "@import",
        ] {
            assert!(!lower.contains(external), "{name} contains {external}");
        }
    }
    assert!(HTML.contains(r#"href="/assets/app.css""#));
    assert!(HTML.contains(r#"src="/assets/app.js""#));
    // Job names and stack frames can include arbitrary markup.
    assert!(!JS.contains("innerHTML"));
    assert!(!JS.contains("insertAdjacentHTML"));
}

#[test]
fn dashboard_views_bind_to_rest_contracts() {
    for view in [
        "overview",
        "topology",
        "backpressure",
        "flamegraph",
        "logs",
        "submit",
    ] {
        assert!(HTML.contains(&format!(r#"id="{view}""#)), "missing {view}");
    }
    for fragment in [
        "fetch('/overview')",
        "readResponse(await legacyJobs())",
        "request('/taskmanagers')",
        "request('/jobs/' + job.id + '?mode=cancel'",
        "method: 'PATCH'",
        "request(path + '/plan')",
        "'/vertices/'",
        "request(vertexPath + '/backpressure')",
        "request(vertexPath + '/flamegraph?type='",
        "'/jobmanager/log'",
        "'/taskmanagers/' + encodeURIComponent(manager) + '/log'",
        "request(path + '?tail='",
        "request('/jobs',",
        "method: 'POST'",
        "jobGraph",
        "fromSavepoint",
        "allowNonRestoredState",
        "dynamicProperties",
        "reply.jobid",
        "operator_strategy",
        "ship_strategy",
        "input.exchange",
        "backpressure-level",
        "idleRatio",
        "busyRatio",
        "sample.data",
        "frame.children",
    ] {
        assert!(
            JS.contains(fragment),
            "missing frontend contract {fragment}"
        );
    }
    for kind in ["on_cpu", "off_cpu", "full"] {
        assert!(HTML.contains(&format!(r#"value="{kind}""#)));
    }
    for reference in JS.split("byId('").skip(1) {
        let id = reference.split_once('\'').unwrap().0;
        assert_eq!(HTML.matches(&format!(r#"id="{id}""#)).count(), 1, "{id}");
    }
}

// Catch truncation, unclosed strings/comments and crossed delimiters without
// requiring a JavaScript runtime in the Rust test environment.
fn assert_balanced_script(script: &str) {
    let mut stack = Vec::new();
    let mut chars = script.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '/' if chars.next_if_eq(&'/').is_some() => {
                chars.find(|c| *c == '\n');
            }
            '/' if chars.next_if_eq(&'*').is_some() => loop {
                let next = chars.next().expect("unclosed block comment");
                if next == '*' && chars.next_if_eq(&'/').is_some() {
                    break;
                }
            },
            '"' | '\'' | '\x60' => loop {
                let next = chars.next().expect("unclosed JS string");
                if next == ch {
                    break;
                }
                if next == '\\' {
                    chars.next().expect("trailing escape");
                }
            },
            '(' => stack.push(')'),
            '[' => stack.push(']'),
            '{' => stack.push('}'),
            ')' | ']' | '}' => assert_eq!(stack.pop(), Some(ch)),
            _ => {}
        }
    }
    assert!(stack.is_empty(), "unclosed JS delimiters: {stack:?}");
}

#[test]
fn dashboard_scripts_are_complete() {
    let inline = HTML
        .split_once("<script>")
        .unwrap()
        .1
        .split_once("</script>")
        .unwrap()
        .0;
    assert_balanced_script(inline);
    assert_balanced_script(JS);
    assert!(JS.trim_end().ends_with("navigate();"));
}

#[tokio::test]
async fn dashboard_lists_share_job_and_taskmanager_log_identities() -> Result<()> {
    let (server, _, id) = start().await?;
    for prefix in ["", "/v1"] {
        let jobs = format!("{prefix}/jobs/overview");
        let managers = format!("{prefix}/taskmanagers");
        let list = request(&server, "GET", &jobs, "", "200 OK").await?;
        let compact = request(&server, "GET", "/jobs", "", "200 OK").await?;
        assert_eq!(list["jobs"][0]["jid"], compact["jobs"][0]["id"]);
        assert_eq!(list["jobs"][0]["state"], compact["jobs"][0]["status"]);
        assert_eq!(list["jobs"][0]["tasks"]["running"], 2);
        let workers = request(&server, "GET", &managers, "", "200 OK").await?;
        let workers = workers["taskmanagers"].as_array().unwrap();
        assert_eq!(workers.len(), 2);
        for (index, worker) in workers.iter().enumerate() {
            let tm = worker["id"].as_str().unwrap();
            assert_eq!(tm, format!("tm-{index}"));
            let log = log_text(&server, &format!("{managers}/{tm}/log?tail=1")).await?;
            assert!(log.contains(tm) && log.contains(&id.to_string()));
        }
        for path in [jobs, managers] {
            request(&server, "PATCH", &path, "", "405 Method Not Allowed").await?;
        }
    }
    server.shutdown().await
}

#[tokio::test]
async fn dashboard_example_submits_and_loads_operator_samples() -> Result<()> {
    let example = HTML
        .split_once(r#"id="example-graph">"#)
        .unwrap()
        .1
        .split_once("</script>")
        .unwrap()
        .0;
    let graph: Value = serde_json::from_str(example).unwrap();
    let (server, _, _) = start().await?;
    let body = json!({
        "jobGraph": graph, "parallelism": 3, "fromSavepoint": "memory://snapshots/1",
        "allowNonRestoredState": true, "dynamicProperties": {"pipeline.name":"example"}
    });
    let reply = request(&server, "POST", "/jobs", &body.to_string(), "202 Accepted").await?;
    assert_eq!(reply["jobid"], graph["job_id"]);
    let job = format!("/jobs/{}", reply["jobid"].as_str().unwrap());
    let plan = request(&server, "GET", &format!("{job}/plan"), "", "200 OK").await?;
    let nodes = plan["plan"]["nodes"].as_array().unwrap();
    assert_eq!(nodes.len(), 4);
    let join = &nodes[2];
    assert_eq!(join["inputs"][0]["id"], nodes[0]["id"]);
    assert_eq!(join["inputs"][1]["id"], nodes[1]["id"]);
    let vertex = format!("{job}/vertices/{}", join["id"].as_str().unwrap());
    let pressure = request(
        &server,
        "GET",
        &format!("{vertex}/backpressure"),
        "",
        "200 OK",
    )
    .await?;
    assert_eq!(pressure["subtasks"].as_array().unwrap().len(), 3);
    let flame = request(
        &server,
        "GET",
        &format!("{vertex}/flamegraph?type=full"),
        "",
        "200 OK",
    )
    .await?;
    assert_eq!(flame["data"]["children"][0]["name"], join["operator"]);
    server.shutdown().await
}

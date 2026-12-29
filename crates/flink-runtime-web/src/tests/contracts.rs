//! Exercise the dashboard wire contracts through both HTTP namespaces.
mod jars;
mod managers;

use super::*;

async fn get(server: &WebMonitorServer, path: &str) -> Result<Value> {
    request(server, "GET", path, "", "200 OK").await
}

fn numbers(value: &Value, keys: &[&str]) {
    for key in keys {
        assert!(value[key].is_number(), "missing numeric {key} in {value}");
    }
}

fn io_metrics(metrics: &Value) {
    for key in ["read-bytes", "write-bytes", "read-records", "write-records"] {
        assert!(metrics[key].is_number());
        assert!(metrics[format!("{key}-complete")].is_boolean());
    }
}

#[tokio::test]
async fn dashboard_config_and_job_views_use_distinct_status_counts() -> Result<()> {
    let backend = InMemoryBackend::new(2, 6);
    let server = WebMonitorServer::bind("127.0.0.1:0", backend).await?;
    assert_eq!(get(&server, "/jobs/overview").await?, json!({"jobs":[]}));
    let id = JobID::new();
    let graph = join_graph(id);
    request(&server, "POST", "/jobs", &graph.to_string(), "202 Accepted").await?;
    for prefix in ["", "/v1"] {
        let config = get(&server, &format!("{prefix}/config")).await?;
        assert_eq!(
            config,
            json!({
                "refresh-interval": 3000, "timezone-name": "UTC", "timezone-offset": 0,
                "flink-version": "2.0.0", "flink-revision": "unknown",
                "features": {"web-submit":true,"web-cancel":true,"web-rescale":false,"web-history":false}
            })
        );
        let base = format!("{prefix}/jobs");
        let compact = get(&server, &base).await?;
        assert_eq!(
            compact,
            json!({"jobs":[{
                "id":id, "status":"RUNNING", "name": graph["job_name"],
                "latest-checkpoint":null, "latest-savepoint":null
            }]})
        );
        let list = get(&server, &format!("{base}/overview")).await?;
        let job = &list["jobs"][0];
        assert_eq!(job["jid"], id.to_string());
        assert_eq!(job["name"], graph["job_name"]);
        assert_eq!(job["state"], "RUNNING");
        numbers(
            job,
            &["start-time", "end-time", "duration", "last-modification"],
        );
        assert_eq!(
            job["tasks"],
            json!({
                "total":5, "created":0, "scheduled":0, "deploying":0, "running":5,
                "finished":0, "canceling":0, "canceled":0, "failed":0, "reconciling":0, "initializing":0
            })
        );
        let base = format!("{base}/{id}");
        let detail = get(&server, &base).await?;
        assert_eq!(detail["isStoppable"], true);
        assert_eq!(detail["maxParallelism"], 8);
        assert_eq!(detail["job-type"], "STREAMING");
        assert_eq!(detail["status-counts"]["RUNNING"], 3);
        assert_eq!(detail["status-counts"]["PENDING"], 0);
        assert_eq!(detail["start-time"], job["start-time"]);
        assert!(detail["now"].as_i64() >= detail["start-time"].as_i64());
        numbers(
            &detail["timestamps"],
            &[
                "CREATED",
                "INITIALIZING",
                "RUNNING",
                "FAILING",
                "FAILED",
                "CANCELLING",
                "CANCELED",
                "FINISHED",
                "RESTARTING",
                "SUSPENDED",
                "SUSPENDING",
                "RECONCILING",
            ],
        );
        assert_eq!(detail["timestamps"]["RUNNING"], detail["start-time"]);
        assert_eq!(
            detail["plan"],
            get(&server, &format!("{base}/plan")).await?["plan"]
        );
        assert_eq!(
            detail["plan"]["nodes"][2]["inputs"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        for (index, v) in detail["vertices"].as_array().unwrap().iter().enumerate() {
            assert_eq!(v["id"], graph["vertices"][index]["id"]);
            assert_eq!(v["tasks"]["RUNNING"], v["parallelism"]);
            assert_eq!(v["maxParallelism"], [8, -1, 8][index]);
            numbers(v, &["start-time", "end-time", "duration"]);
            numbers(
                &v["tasks"],
                &[
                    "CREATED",
                    "SCHEDULED",
                    "DEPLOYING",
                    "RUNNING",
                    "FINISHED",
                    "CANCELING",
                    "CANCELED",
                    "FAILED",
                    "RECONCILING",
                    "INITIALIZING",
                    "PENDING",
                ],
            );
            assert!(v["tasks"].get("running").is_none());
            io_metrics(&v["metrics"]);
        }
        let _: JobDetailsInfo = serde_json::from_value(detail).unwrap();
        let config = get(&server, &format!("{base}/config")).await?;
        assert_eq!(config["jid"], job["jid"]);
        assert_eq!(config["name"], job["name"]);
        let execution = &config["execution-config"];
        assert_eq!(execution["job-parallelism"], 2);
        assert!(
            execution["execution-mode"].is_string() && execution["restart-strategy"].is_string()
        );
        assert_eq!(execution["object-reuse-mode"], false);
        assert_eq!(execution["user-config"], json!({}));
        assert_eq!(
            get(&server, &format!("{base}/exceptions?maxExceptions=10")).await?,
            json!({
                "root-exception":null, "timestamp":null, "all-exceptions":[], "truncated":false,
                "exceptionHistory":{"entries":[],"truncated":false}
            })
        );
    }
    server.shutdown().await
}

#[tokio::test]
async fn requirement_updates_are_atomic_scoped_and_do_not_rescale_tasks() -> Result<()> {
    let (server, _, id) = start().await?;
    let other = JobID::new();
    let graph = join_graph(other);
    request(&server, "POST", "/jobs", &graph.to_string(), "202 Accepted").await?;
    let path = format!("/jobs/{other}/resource-requirements");
    let mut req = get(&server, &path).await?;
    assert_eq!(req.as_object().unwrap().len(), 3);
    for v in graph["vertices"].as_array().unwrap() {
        assert_eq!(
            req[v["id"].as_str().unwrap()],
            json!({
                "parallelism":{"lowerBound":1,"upperBound":v["parallelism"]}
            })
        );
    }
    let first = graph["vertices"][0]["id"].as_str().unwrap();
    let last = graph["vertices"][2]["id"].as_str().unwrap();
    req[first]["parallelism"] = json!({"lowerBound":2,"upperBound":4});
    assert_eq!(
        request(
            &server,
            "PUT",
            &format!("/v1{path}"),
            &req.to_string(),
            "200 OK"
        )
        .await?,
        json!({})
    );
    assert_eq!(get(&server, &path).await?, req);
    assert_eq!(
        get(&server, &format!("/jobs/{other}")).await?["vertices"][0]["parallelism"],
        1
    );
    for bad in [
        json!({"lowerBound":0,"upperBound":1}),
        json!({"lowerBound":3,"upperBound":1}),
        json!({"lowerBound":2,"upperBound":9}),
        json!({"lower_bound":1,"upper_bound":2}),
    ] {
        let mut update = req.clone();
        update[first]["parallelism"]["upperBound"] = json!(3);
        update[last]["parallelism"] = bad;
        request(
            &server,
            "PUT",
            &path,
            &update.to_string(),
            "400 Bad Request",
        )
        .await?;
        assert_eq!(get(&server, &path).await?, req);
    }
    for body in ["{}", "{", "[]"] {
        request(&server, "PUT", &path, body, "400 Bad Request").await?;
    }
    let single = format!("/jobs/{id}/resource-requirements");
    assert_eq!(
        get(&server, &format!("/v1{single}")).await?,
        json!({
            (id.to_string()):{"parallelism":{"lowerBound":1,"upperBound":2}}
        })
    );
    request(&server, "PUT", &single, &req.to_string(), "400 Bad Request").await?;
    request(&server, "PATCH", &path, "", "405 Method Not Allowed").await?;
    server.shutdown().await
}

#[tokio::test]
async fn angular_cancel_updates_job_overview_and_timestamps() -> Result<()> {
    for prefix in ["", "/v1"] {
        let (server, backend, id) = start().await?;
        let path = format!("{prefix}/jobs/{id}");
        let cancel = format!("{path}/yarn-cancel");
        assert_eq!(
            request(&server, "GET", &cancel, "", "202 Accepted").await?,
            json!({})
        );
        let detail = get(&server, &path).await?;
        assert_eq!(detail["state"], "CANCELED");
        assert_eq!(detail["isStoppable"], false);
        assert_eq!(detail["timestamps"]["CANCELED"], detail["end-time"]);
        assert_eq!(detail["vertices"][0]["tasks"]["CANCELED"], 2);
        let list = get(&server, "/jobs/overview").await?;
        assert_eq!(list["jobs"][0]["tasks"]["canceled"], 2);
        assert_eq!(list["jobs"][0]["last-modification"], detail["end-time"]);
        assert_eq!(backend.overview().await?.slots_available, 6);
        request(&server, "GET", &cancel, "", "409 Conflict").await?;
        server.shutdown().await?;
    }
    Ok(())
}

fn checkpoint_summary(stats: &Value) {
    for key in ["min", "max", "avg", "p50", "p90", "p95", "p99", "p999"] {
        assert!(stats[key].is_u64(), "{key} in {stats}");
    }
}

fn completed_timing(row: &Value) {
    let trigger = row["trigger_timestamp"].as_i64().unwrap();
    let ack = row["latest_ack_timestamp"].as_i64().unwrap();
    assert!(trigger > 0 && ack >= trigger, "{row}");
    assert_eq!(row["end_to_end_duration"], ack - trigger);
}

#[tokio::test]
async fn checkpoint_history_details_and_subtasks_share_snapshot_metadata() -> Result<()> {
    let backend = InMemoryBackend::new(2, 6);
    let server = WebMonitorServer::bind("127.0.0.1:0", backend.clone()).await?;
    let id = JobID::new();
    let graph = join_graph(id);
    let body = json!({"jobGraph":graph, "fromSavepoint":"memory://restore/42"});
    request(&server, "POST", "/jobs", &body.to_string(), "202 Accepted").await?;
    backend.complete_checkpoint(id).await?;
    let saved = request(
        &server,
        "POST",
        &format!("/jobs/{id}/savepoints"),
        "{}",
        "200 OK",
    )
    .await?;
    for prefix in ["", "/v1"] {
        let base = format!("{prefix}/jobs/{id}/checkpoints");
        let config = get(&server, &format!("{base}/config")).await?;
        assert_eq!(config["mode"], "exactly_once");
        numbers(
            &config,
            &[
                "interval",
                "timeout",
                "min_pause",
                "max_concurrent",
                "tolerable_failed_checkpoints",
                "aligned_checkpoint_timeout",
                "changelog_periodic_materialization_interval",
            ],
        );
        for key in [
            "unaligned_checkpoints",
            "checkpoints_after_tasks_finish",
            "state_changelog_enabled",
        ] {
            assert!(config[key].is_boolean());
        }
        for key in ["state_backend", "checkpoint_storage", "changelog_storage"] {
            assert!(config[key].is_string());
        }
        for key in ["enabled", "delete_on_cancellation"] {
            assert!(config["externalization"][key].is_boolean());
        }
        let stats = get(&server, &base).await?;
        let typed: CheckpointingStatistics = serde_json::from_value(stats.clone()).unwrap();
        assert_eq!(typed.latest.savepoint.as_ref(), Some(&typed.history[0]));
        assert_eq!(
            stats["counts"],
            json!({
                "total":2,"completed":2,"restored":1,"in_progress":0,"failed":0
            })
        );
        let latest = &stats["latest"];
        assert!(latest["failed"].is_null());
        assert_eq!(latest["restored"]["is_savepoint"], true);
        assert_eq!(latest["restored"]["external_path"], "memory://restore/42");
        numbers(&latest["restored"], &["id", "restore_timestamp"]);
        assert_eq!(latest["completed"], stats["history"][1]);
        assert_eq!(latest["savepoint"], stats["history"][0]);
        assert_eq!(latest["savepoint"]["external_path"], saved["location"]);
        for key in [
            "checkpointed_size",
            "state_size",
            "end_to_end_duration",
            "processed_data",
            "persisted_data",
            "alignment_buffered",
        ] {
            checkpoint_summary(&stats["summary"][key]);
        }
        for (cid, kind) in [(1, "CHECKPOINT"), (2, "SAVEPOINT")] {
            let path = format!("{base}/details/{cid}");
            let snapshot = get(&server, &path).await?;
            assert_eq!(snapshot, stats["history"][2 - cid]);
            assert_eq!(snapshot["id"], cid);
            assert_eq!(snapshot["status"], "COMPLETED");
            assert_eq!(snapshot["checkpoint_type"], kind);
            assert_eq!(snapshot["is_savepoint"], cid == 2);
            assert!(snapshot.get("savepointFormat").is_some());
            assert_eq!(snapshot["discarded"], false);
            numbers(
                &snapshot,
                &[
                    "trigger_timestamp",
                    "latest_ack_timestamp",
                    "state_size",
                    "checkpointed_size",
                    "end_to_end_duration",
                    "alignment_buffered",
                    "processed_data",
                    "persisted_data",
                ],
            );
            completed_timing(&snapshot);
            assert_eq!(snapshot["num_subtasks"], 5);
            assert_eq!(snapshot["num_acknowledged_subtasks"], 5);
            assert_eq!(snapshot["tasks"].as_object().unwrap().len(), 3);
            for task in snapshot["tasks"].as_object().unwrap().values() {
                completed_timing(task);
                assert_eq!(task["trigger_timestamp"], snapshot["trigger_timestamp"]);
                assert_eq!(
                    task["latest_ack_timestamp"],
                    snapshot["latest_ack_timestamp"]
                );
            }
            let vid = graph["vertices"][2]["id"].as_str().unwrap();
            let task = &snapshot["tasks"][vid];
            assert_eq!(task["num_subtasks"], 2);
            assert_eq!(task["num_acknowledged_subtasks"], 2);
            assert_eq!(task["id"], cid);
            let detail = get(&server, &format!("{path}/subtasks/{vid}")).await?;
            completed_timing(&detail);
            for (key, value) in task.as_object().unwrap() {
                assert_eq!(detail[key], *value);
            }
            let summary = &detail["summary"];
            for key in [
                "checkpointed_size",
                "state_size",
                "end_to_end_duration",
                "start_delay",
            ] {
                checkpoint_summary(&summary[key]);
            }
            for (field, key) in [
                ("checkpoint_duration", "sync"),
                ("checkpoint_duration", "async"),
                ("alignment", "buffered"),
                ("alignment", "duration"),
            ] {
                checkpoint_summary(&summary[field][key]);
            }
            assert_eq!(detail["subtasks"].as_array().unwrap().len(), 2);
            for index in 0..2 {
                let row = &detail["subtasks"][index];
                assert_eq!(row["index"], index);
                assert_eq!(row["status"], "completed");
                assert_eq!(row["ack_timestamp"], task["latest_ack_timestamp"]);
                completed_timing(row);
                assert_eq!(row["ack_timestamp"], row["latest_ack_timestamp"]);
                assert_eq!(row["trigger_timestamp"], task["trigger_timestamp"]);
                numbers(
                    row,
                    &[
                        "end_to_end_duration",
                        "checkpointed_size",
                        "state_size",
                        "start_delay",
                    ],
                );
                numbers(
                    &row["alignment"],
                    &["buffer", "processed", "persisted", "duration"],
                );
                numbers(&row["checkpoint"], &["sync", "async"]);
                assert_eq!(row["unaligned_checkpoint"], false);
                assert_eq!(row["aborted"], false);
            }
        }
        for suffix in [
            "missing",
            "42",
            "1/subtasks/invalid",
            &format!("1/subtasks/{}", JobVertexID::new()),
        ] {
            request(
                &server,
                "GET",
                &format!("{base}/details/{suffix}"),
                "",
                "404 Not Found",
            )
            .await?;
        }
    }
    server.shutdown().await
}

fn vertex_aggregates(view: &Value) {
    let aggregated = &view["aggregated"];
    for (field, count) in [("metrics", 7), ("status-duration", 5)] {
        let values = aggregated[field].as_object().unwrap();
        assert_eq!(values.len(), count);
        for stats in values.values() {
            numbers(
                stats,
                &["min", "max", "avg", "sum", "median", "p25", "p75", "p95"],
            );
        }
    }
}

#[tokio::test]
async fn vertex_timeline_workers_and_accumulators_use_the_same_subtasks() -> Result<()> {
    let backend = InMemoryBackend::new(2, 3);
    let id = JobID::new();
    backend.add_job(id, "map", 3).await?;
    let server = WebMonitorServer::bind("127.0.0.1:0", backend).await?;
    for prefix in ["", "/v1"] {
        let path = format!("{prefix}/jobs/{id}/vertices/{id}");
        let vertex = get(&server, &path).await?;
        let workers = get(&server, &format!("{path}/taskmanagers")).await?;
        let times = get(&server, &format!("{path}/subtasktimes")).await?;
        for view in [&vertex, &workers, &times] {
            assert_eq!(view["id"], id.to_string());
            assert_eq!(view["name"], "map");
            assert!(view["now"].as_i64().unwrap() > 0);
        }
        assert_eq!(vertex["parallelism"], 3);
        vertex_aggregates(&vertex);
        assert_eq!(vertex["subtasks"].as_array().unwrap().len(), 3);
        assert_eq!(times["subtasks"].as_array().unwrap().len(), 3);
        assert_eq!(workers["taskmanagers"].as_array().unwrap().len(), 2);
        for i in 0..3 {
            let subtask = &vertex["subtasks"][i];
            let timeline = &times["subtasks"][i];
            let worker = &workers["taskmanagers"][i % 2];
            assert_eq!(subtask["subtask"], i);
            assert_eq!(subtask["attempt"], 0);
            assert_eq!(subtask["status"], "RUNNING");
            assert_eq!(subtask["taskmanager-id"], format!("tm-{}", i % 2));
            assert_eq!(subtask["taskmanager-id"], worker["taskmanager-id"]);
            assert_eq!(subtask["endpoint"], worker["endpoint"]);
            assert_eq!(worker["status-counts"]["RUNNING"], [2, 1][i % 2]);
            assert_eq!(worker["status"], subtask["status"]);
            numbers(worker, &["start-time", "end-time", "duration"]);
            io_metrics(&worker["metrics"]);
            vertex_aggregates(worker);
            io_metrics(&subtask["metrics"]);
            numbers(
                &subtask["metrics"],
                &[
                    "accumulated-backpressured-time",
                    "accumulated-busy-time",
                    "accumulated-idle-time",
                ],
            );
            numbers(subtask, &["start_time", "end-time", "duration"]);
            numbers(
                &subtask["status-duration"],
                &[
                    "CREATED",
                    "SCHEDULED",
                    "DEPLOYING",
                    "INITIALIZING",
                    "RUNNING",
                ],
            );
            assert_eq!(timeline["host"], subtask["endpoint"]);
            assert_eq!(timeline["subtask"], i);
            assert_eq!(timeline["timestamps"]["RUNNING"], subtask["start_time"]);
            numbers(
                &timeline["timestamps"],
                &[
                    "CREATED",
                    "FAILING",
                    "RECONCILING",
                    "CANCELLING",
                    "RESTARTING",
                    "FINISHED",
                    "FAILED",
                    "CANCELED",
                    "SUSPENDED",
                ],
            );
        }
        assert_eq!(
            get(&server, &format!("{path}/accumulators")).await?,
            json!({
                "id":id, "user-accumulators":[]
            })
        );
        assert_eq!(
            get(&server, &format!("{path}/subtasks/accumulators")).await?,
            json!({
                "id":id, "parallelism":3, "subtasks":[]
            })
        );
    }
    server.shutdown().await
}

#[tokio::test]
async fn flamegraph_scope_and_watermark_wire_types() -> Result<()> {
    let (server, _, id) = start().await?;
    for prefix in ["", "/v1"] {
        let path = format!("{prefix}/jobs/{id}/vertices/{id}");
        let pressure = get(&server, &format!("{path}/backpressure")).await?;
        assert_eq!(pressure["status"], "ok");
        assert_eq!(pressure["backpressure-level"], "low");
        numbers(
            &pressure["subtasks"][1],
            &["subtask", "ratio", "idleRatio", "busyRatio"],
        );
        let flame = format!("{path}/flamegraph?type=full");
        assert_eq!(get(&server, &flame).await?["data"]["value"], 4);
        let single = get(&server, &format!("{flame}&subtaskindex=1")).await?;
        assert_eq!(single["type"], "full");
        assert_eq!(single["graphType"], single["type"]);
        assert_eq!(single["data"]["value"], 2);
        assert_eq!(single["data"]["children"][0]["children"][0]["value"], 1);
        for bad in ["2", "-1", "", "a", "0&subtaskindex=1"] {
            request(
                &server,
                "GET",
                &format!("{flame}&subtaskindex={bad}"),
                "",
                "400 Bad Request",
            )
            .await?;
        }
        assert_eq!(
            get(&server, &format!("{path}/watermarks")).await?,
            json!([
                {"id":"0.currentInputWatermark","value":"-9223372036854775808"},
                {"id":"1.currentInputWatermark","value":"-9223372036854775808"}
            ])
        );
    }
    server.shutdown().await
}

#[tokio::test]
async fn metric_discovery_selection_and_aggregation_use_backpressure_samples() -> Result<()> {
    let (server, backend, id) = start().await?;
    let sample = BackPressureSample {
        end_timestamp: 123,
        subtasks: vec![
            SubtaskSample {
                ratio: 0.1,
                busy_ratio: 0.7,
                idle_ratio: 0.2,
            },
            SubtaskSample {
                ratio: 0.3,
                busy_ratio: 0.3,
                idle_ratio: 0.4,
            },
        ],
    };
    backend
        .set_backpressure_sample(id, JobVertexID::from_bytes(*id.as_bytes()), sample)
        .await?;
    for prefix in ["", "/v1"] {
        let job = format!("{prefix}/jobs/{id}/metrics");
        let vertex = format!("{prefix}/jobs/{id}/vertices/{id}");
        let raw = format!("{vertex}/metrics");
        let agg = format!("{vertex}/subtasks/metrics");
        for (path, key) in [
            (&job, "uptime"),
            (&raw, "1.numRecordsIn"),
            (&agg, "numRecordsInPerSecond"),
        ] {
            let list = get(&server, path).await?;
            let list = list.as_array().unwrap();
            assert!(list.contains(&json!({"id":key})));
            assert!(list
                .iter()
                .all(|v| v.as_object().unwrap().len() == 1 && v["id"].is_string()));
        }
        let values = get(&server, &format!("{job}?get=fullRestarts%2Cuptime,missing")).await?;
        assert_eq!(values[0], json!({"id":"fullRestarts","value":"0"}));
        assert_eq!(values[1]["id"], "uptime");
        assert!(values[1]["value"].as_str().unwrap().parse::<u64>().is_ok());
        assert_eq!(values.as_array().unwrap().len(), 2);
        assert_eq!(
            get(
                &server,
                &format!("{raw}?get=1.busyTimeMsPerSecond,0.numBytesOut,99.numBytesIn")
            )
            .await?,
            json!([{"id":"1.busyTimeMsPerSecond","value":"300"},{"id":"0.numBytesOut","value":"0"}])
        );
        let pressure = "backPressuredTimeMsPerSecond";
        let values = get(
            &server,
            &format!("{agg}?get={pressure},busyTimeMsPerSecond,numRecordsInPerSecond"),
        )
        .await?;
        assert_eq!(
            values[0],
            json!({"id":pressure,"min":100,"max":300,"avg":200.0,"sum":400.0,"skew":50.0})
        );
        assert_eq!(values[1]["max"], 700);
        assert_eq!(values[2]["skew"], 0);
        for path in [&raw, &agg] {
            assert_eq!(
                get(
                    &server,
                    &format!("{path}?get={pressure}&agg=min%2Cmax&subtasks=1")
                )
                .await?,
                json!([{"id":pressure,"min":300,"max":300}])
            );
            assert_eq!(
                get(
                    &server,
                    &format!("{path}?get={pressure}&agg=sum&subtasks=0,1,1")
                )
                .await?,
                json!([{"id":pressure,"sum":400.0}])
            );
            for bad in [
                "agg=bogus",
                "get=x&get=y",
                "subtasks=-1",
                "subtasks=2",
                "agg=%xx",
            ] {
                request(
                    &server,
                    "GET",
                    &format!("{path}?{bad}"),
                    "",
                    "400 Bad Request",
                )
                .await?;
            }
        }
    }
    server.shutdown().await
}

#[tokio::test]
async fn unknown_job_resources_are_rejected_before_job_lookup() -> Result<()> {
    let (server, _, id) = start().await?;
    for prefix in ["", "/v1"] {
        for job in [id, JobID::new()] {
            for resource in ["logs", "unknown"] {
                let path = format!("{prefix}/jobs/{job}/{resource}");
                assert_eq!(
                    request(&server, "GET", &path, "", "404 Not Found").await?,
                    json!({"errors": ["Unknown endpoint"]})
                );
            }
        }
    }
    server.shutdown().await
}

#[tokio::test]
async fn dashboard_resources_reject_unknown_ids_and_wrong_methods_as_json() -> Result<()> {
    let (server, _, id) = start().await?;
    let unknown = JobID::new();
    for path in [
        "config",
        "metrics",
        "exceptions",
        "yarn-cancel",
        "resource-requirements",
        "checkpoints/config",
        "checkpoints/details/1",
        "checkpoints/details/1/subtasks/unknown",
    ] {
        request(
            &server,
            "GET",
            &format!("/jobs/{unknown}/{path}"),
            "",
            "404 Not Found",
        )
        .await?;
        request(
            &server,
            "POST",
            &format!("/v1/jobs/{id}/{path}"),
            "",
            "405 Method Not Allowed",
        )
        .await?;
    }
    for suffix in [
        "",
        "/accumulators",
        "/subtasks/accumulators",
        "/subtasktimes",
        "/taskmanagers",
        "/metrics",
        "/subtasks/metrics",
        "/watermarks",
    ] {
        for (job, vertex) in [(unknown, id), (id, unknown)] {
            request(
                &server,
                "GET",
                &format!("/v1/jobs/{job}/vertices/{vertex}{suffix}"),
                "",
                "404 Not Found",
            )
            .await?;
        }
        request(
            &server,
            "POST",
            &format!("/jobs/{id}/vertices/{id}{suffix}"),
            "",
            "405 Method Not Allowed",
        )
        .await?;
    }
    request(
        &server,
        "GET",
        &format!("/jobs/{id}/exceptions?maxExceptions=-1"),
        "",
        "400 Bad Request",
    )
    .await?;
    server.shutdown().await
}

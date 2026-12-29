use super::*;

fn taskmanager_fields(tm: &Value) {
    assert!(tm["path"].as_str().is_some_and(|path| !path.is_empty()));
    numbers(
        tm,
        &[
            "dataPort",
            "jmxPort",
            "timeSinceLastHeartbeat",
            "slotsNumber",
            "freeSlots",
        ],
    );
    assert!(tm["timeSinceLastHeartbeat"].as_i64().unwrap() > 0);
    assert_eq!(tm["blocked"], false);
    for field in ["totalResource", "freeResource"] {
        numbers(
            &tm[field],
            &[
                "cpuCores",
                "taskHeapMemory",
                "taskOffHeapMemory",
                "managedMemory",
                "networkMemory",
            ],
        );
    }
    numbers(
        &tm["hardware"],
        &["cpuCores", "physicalMemory", "freeMemory", "managedMemory"],
    );
    numbers(
        &tm["memoryConfiguration"],
        &[
            "frameworkHeap",
            "frameworkOffHeap",
            "jvmMetaspace",
            "jvmOverhead",
            "managedMemory",
            "networkMemory",
            "taskHeap",
            "taskOffHeap",
            "totalFlinkMemory",
            "totalProcessMemory",
        ],
    );
}

#[tokio::test]
async fn taskmanager_details_match_registration_and_account_for_uneven_slots() -> Result<()> {
    let backend = InMemoryBackend::new(2, 5);
    let id = JobID::new();
    backend.add_job(id, "counter", 3).await?;
    let server = WebMonitorServer::bind("127.0.0.1:0", backend.clone()).await?;
    for prefix in ["", "/v1"] {
        let path = format!("{prefix}/taskmanagers");
        let list = get(&server, &path).await?;
        let workers = list["taskmanagers"].as_array().unwrap();
        assert_eq!(workers.len(), 2);
        for (i, worker) in workers.iter().enumerate() {
            let detail = get(&server, &format!("{path}/tm%2D{i}")).await?;
            for tm in [worker, &detail] {
                taskmanager_fields(tm);
                assert_eq!(tm["id"], format!("tm-{i}"));
                assert_eq!(tm["slotsNumber"], 3 - i);
                assert_eq!(tm["freeSlots"], 1);
                assert_eq!(tm["path"], worker["path"]);
            }
            assert!(detail["allocatedSlots"].is_array());
            numbers(
                &detail["metrics"],
                &[
                    "heapUsed",
                    "heapCommitted",
                    "heapMax",
                    "nonHeapUsed",
                    "nonHeapCommitted",
                    "nonHeapMax",
                    "directCount",
                    "directUsed",
                    "directMax",
                    "mappedCount",
                    "mappedUsed",
                    "mappedMax",
                ],
            );
            assert!(detail["metrics"]["garbageCollectors"].is_array());
        }
    }
    backend.cancel_job(id).await?;
    assert_eq!(get(&server, "/taskmanagers/tm-0").await?["freeSlots"], 3);
    server.shutdown().await
}

#[tokio::test]
async fn manager_metrics_discover_names_and_filter_string_values_in_query_order() -> Result<()> {
    let (server, _, _) = start().await?;
    for prefix in ["", "/v1"] {
        for (manager, available, total) in
            [("jobmanager", "4", "6"), ("taskmanagers/tm-0", "2", "3")]
        {
            let path = format!("{prefix}/{manager}/metrics");
            let names = get(&server, &path).await?;
            let names = names.as_array().unwrap();
            assert!(names
                .iter()
                .all(|item| item["id"].is_string() && item.get("value").is_none()));
            let mut expected = vec![
                "Status.JVM.Memory.Heap.Used",
                "Status.JVM.Memory.Heap.Max",
                "Status.JVM.Memory.Metaspace.Used",
                "Status.JVM.Memory.Metaspace.Max",
                "Status.JVM.Memory.Direct.MemoryUsed",
                "Status.JVM.Memory.Mapped.TotalCapacity",
                "Status.JVM.Memory.NonHeap.Committed",
            ];
            if manager == "jobmanager" {
                expected.extend(["numRegisteredTaskManagers", "numRunningJobs"]);
                assert_eq!(
                    get(
                        &server,
                        &format!("{path}?get=numRegisteredTaskManagers,numRunningJobs")
                    )
                    .await?,
                    json!([{"id":"numRegisteredTaskManagers","value":"2"},{"id":"numRunningJobs","value":"1"}])
                );
            } else {
                expected.extend([
                    "Status.Flink.Memory.Managed.Used",
                    "Status.Flink.Memory.Managed.Total",
                    "Status.Shuffle.Netty.UsedMemory",
                    "Status.Shuffle.Netty.TotalMemory",
                ]);
            }
            for id in &expected {
                assert!(names.contains(&json!({"id":id})), "missing metric {id}");
            }
            let values = get(&server, &format!("{path}?get={}", expected.join("%2C"))).await?;
            assert_eq!(values.as_array().unwrap().len(), expected.len());
            for (i, id) in expected.iter().enumerate() {
                assert_eq!(values[i]["id"], *id);
                assert!(values[i]["value"].as_str().unwrap().parse::<f64>().is_ok());
            }
            assert_eq!(
                get(
                    &server,
                    &format!("{path}?get=taskSlotsTotal,missing,taskSlotsAvailable")
                )
                .await?,
                json!([{"id":"taskSlotsTotal","value":total},{"id":"taskSlotsAvailable","value":available}])
            );
            assert_eq!(get(&server, &format!("{path}?get=")).await?, json!([]));
            request(
                &server,
                "GET",
                &format!("{path}?get=x&get=y"),
                "",
                "400 Bad Request",
            )
            .await?;
        }
    }
    server.shutdown().await
}

#[tokio::test]
async fn manager_logs_stdout_and_thread_dumps_are_dashboard_readable() -> Result<()> {
    let (server, _, id) = start().await?;
    for prefix in ["", "/v1"] {
        for (path, name) in [
            ("jobmanager", "jobmanager"),
            ("taskmanagers/tm%2D0", "taskmanager"),
        ] {
            let base = format!("{prefix}/{path}");
            let log = log_text(&server, &format!("{base}/log")).await?;
            assert!(log.contains(&id.to_string()));
            let list = get(&server, &format!("{base}/logs")).await?;
            let file = &list["logs"][0];
            assert_eq!(file["name"], format!("{name}.log"));
            assert_eq!(file["size"], log.len());
            assert!(file["mtime"].as_i64().unwrap() > 0);
            assert_eq!(
                log_text(&server, &format!("{base}/logs/{name}%2Elog")).await?,
                log
            );
            assert_eq!(
                log_text(&server, &format!("{base}/logs/{name}.log?tail=1")).await?,
                log_text(&server, &format!("{base}/log?tail=1")).await?
            );
            let stdout = log_text(&server, &format!("{base}/stdout")).await?;
            assert_eq!(
                log_text(&server, &format!("{base}/logs/{name}.out")).await?,
                stdout
            );
            for invalid in [
                "other.log",
                "../config",
                "%2e%2e%2fsecret",
                "..%5csecret",
                "%252Fsecret",
                "%00",
            ] {
                request(
                    &server,
                    "GET",
                    &format!("{base}/logs/{invalid}"),
                    "",
                    "404 Not Found",
                )
                .await?;
            }
            let dump = get(&server, &format!("{base}/thread-dump")).await?;
            let infos = dump["threadInfos"].as_array().unwrap();
            assert!(!infos.is_empty());
            for info in infos {
                assert!(info["threadName"].is_string());
                assert!(info["stringifiedThreadInfo"]
                    .as_str()
                    .unwrap()
                    .ends_with('\n'));
            }
        }
    }
    server.shutdown().await
}

#[tokio::test]
async fn proxied_jobmanager_config_uses_the_public_socket_in_both_scopes() -> Result<()> {
    let backend = InMemoryBackend::new(1, 1);
    let id = JobID::new();
    backend.add_job(id, "proxied", 1).await?;
    let listener = tokio::net::TcpListener::bind("0.0.0.0:0").await?;
    let public = listener.local_addr()?;
    let server = WebMonitorServer::bind_behind_proxy(&listener, backend).await?;
    assert_ne!(public.port(), server.local_addr().port());
    for path in [
        "/jobmanager/config".to_owned(),
        format!("/jobs/{id}/jobmanager/config"),
    ] {
        let config = get(&server, &path).await?;
        let entries = config.as_array().unwrap();
        assert!(entries.contains(&json!({"key":"rest.port","value":public.port().to_string()})));
        assert!(entries.contains(&json!({"key":"rest.address","value":public.ip().to_string()})));
    }
    server.shutdown().await
}

#[tokio::test]
async fn jobmanager_and_history_views_validate_job_and_worker_identity() -> Result<()> {
    let (server, _, id) = start().await?;
    for prefix in ["", "/v1"] {
        let job = format!("{prefix}/jobs/{id}");
        let jm = format!("{prefix}/jobmanager");
        let config = get(&server, &format!("{jm}/config")).await?;
        let entries = config.as_array().unwrap();
        assert!(entries
            .iter()
            .all(|row| row["key"].is_string() && row["value"].is_string()));
        assert!(entries
            .contains(&json!({"key":"rest.port","value": server.local_addr().port().to_string()})));
        assert!(entries.contains(&json!({"key":"rest.profiling.enabled","value":"false"})));
        let env = get(&server, &format!("{jm}/environment")).await?;
        assert!(env["jvm"]["version"].is_string());
        assert_eq!(env["jvm"]["arch"], std::env::consts::ARCH);
        assert!(env["jvm"]["options"].is_array());
        assert!(env["classpath"].is_array());
        assert_eq!(
            get(&server, &format!("{job}/jobmanager/config")).await?,
            config
        );
        assert_eq!(
            get(&server, &format!("{job}/jobmanager/environment")).await?,
            env
        );
        assert_eq!(
            get(&server, &format!("{job}/jobmanager/log-url")).await?,
            json!({"url":"/jobmanager/log"})
        );
        assert_eq!(
            get(&server, &format!("{job}/taskmanagers/tm%2D0/log-url")).await?,
            json!({"url":"/taskmanagers/tm-0/log"})
        );
        request(
            &server,
            "GET",
            &format!("{job}/taskmanagers/nope/log-url"),
            "",
            "404 Not Found",
        )
        .await?;
        for resource in [
            "jobmanager/config",
            "jobmanager/environment",
            "jobmanager/log-url",
            "taskmanagers/tm-0/log-url",
        ] {
            let missing = format!("{prefix}/jobs/{}/{resource}", JobID::new());
            request(&server, "GET", &missing, "", "404 Not Found").await?;
            request(
                &server,
                "POST",
                &format!("{job}/{resource}"),
                "",
                "405 Method Not Allowed",
            )
            .await?;
        }
    }
    server.shutdown().await
}

#[tokio::test]
async fn manager_profiler_reports_disabled_and_unknown_managers_are_json_errors() -> Result<()> {
    let (server, _, _) = start().await?;
    for prefix in ["", "/v1"] {
        for manager in ["jobmanager", "taskmanagers/tm-0"] {
            let path = format!("{prefix}/{manager}/profiler");
            let empty = json!({"profilingList":[]});
            assert_eq!(get(&server, &path).await?, empty);
            let reply = request(
                &server,
                "POST",
                &path,
                r#"{"mode":"CPU","duration":10}"#,
                "400 Bad Request",
            )
            .await?;
            assert!(reply["errors"][0].as_str().unwrap().contains("disabled"));
            for name in ["result.html", "..%2fsecret"] {
                assert_eq!(
                    request(
                        &server,
                        "GET",
                        &format!("{path}/{name}"),
                        "",
                        "400 Bad Request"
                    )
                    .await?,
                    reply
                );
            }
            assert_eq!(get(&server, &path).await?, empty);
            request(&server, "DELETE", &path, "", "405 Method Not Allowed").await?;
            for suffix in ["log", "logs", "metrics", "stdout", "thread-dump"] {
                request(
                    &server,
                    "POST",
                    &format!("{prefix}/{manager}/{suffix}"),
                    "",
                    "405 Method Not Allowed",
                )
                .await?;
            }
        }
        let missing = format!("{prefix}/taskmanagers/missing");
        for path in [
            "",
            "/log",
            "/logs",
            "/logs/taskmanager.log",
            "/metrics",
            "/stdout",
            "/thread-dump",
            "/profiler",
            "/profiler/result",
        ] {
            request(
                &server,
                "GET",
                &format!("{missing}{path}"),
                "",
                "404 Not Found",
            )
            .await?;
        }
        request(
            &server,
            "POST",
            &format!("{missing}/profiler"),
            "{}",
            "404 Not Found",
        )
        .await?;
    }
    server.shutdown().await
}

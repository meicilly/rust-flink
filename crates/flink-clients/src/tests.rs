use crate::{cli::run_cli, JobStatus, RestClusterClient};
use flink_core::JobID;
use flink_runtime_web::{InMemoryBackend, StopMode, WebMonitorServer};
use rh_common_error::{ErrorCode, Result};
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    time::timeout,
};

async fn start() -> Result<(WebMonitorServer, InMemoryBackend, String)> {
    let backend = InMemoryBackend::new(1, 4);
    let id = JobID::new();
    backend.add_job(id, "running counter", 2).await?;
    let server = WebMonitorServer::bind("127.0.0.1:0", backend.clone()).await?;
    Ok((server, backend, id.to_string()))
}

#[tokio::test]
async fn rest_client_monitors_saves_and_cancels_over_tcp() -> Result<()> {
    let (server, backend, id) = start().await?;
    let client = RestClusterClient::new(format!("http://{}/v1/", server.local_addr()))?;
    let root = RestClusterClient::new(server.local_addr())?;
    assert_eq!(client.get_overview().await?.slots_available, 2);
    let jobs = root.list_jobs().await?;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].job_id.to_string(), id);
    let details = client.get_job_details(&id).await?;
    assert_eq!(details.state, JobStatus::Running);
    assert_eq!(details.vertices[0].parallelism, 2);
    backend.complete_checkpoint(details.jid).await?;
    let saved = client
        .trigger_savepoint(&id, Some("/tmp/保存 点"), false, false)
        .await?;
    assert_eq!(saved.checkpoint_id, 2);
    assert!(saved.location.starts_with("/tmp/保存 点/"));
    let stats = client.get_job_checkpoints(&id).await?;
    assert_eq!(stats.counts.completed, 2);
    assert_eq!(stats.latest.completed.unwrap().id, 1);
    assert_eq!(
        stats.latest.savepoint.unwrap().external_path,
        Some(saved.location)
    );
    assert_eq!(stats.history.len(), 2);
    root.cancel_job(&id).await?;
    assert_eq!(
        client.get_job_details(&id).await?.state,
        JobStatus::Canceled
    );
    assert_eq!(client.get_overview().await?.jobs_cancelled, 1);
    server.shutdown().await
}

#[tokio::test]
async fn rest_errors_keep_status_and_backend_message() -> Result<()> {
    let (server, _, id) = start().await?;
    let client = RestClusterClient::new(server.local_addr())?;
    let unknown = JobID::new().to_string();
    for error in [
        client.get_job_details(&unknown).await.unwrap_err(),
        client.get_job_checkpoints(&unknown).await.unwrap_err(),
        client
            .trigger_savepoint(&unknown, None, false, false)
            .await
            .unwrap_err(),
        client.cancel_job(&unknown).await.unwrap_err(),
    ] {
        assert_eq!(error.code(), ErrorCode::State);
        assert!(error.message.contains("HTTP 404"));
        assert!(error.message.contains("Unknown job"));
    }
    let error = client
        .trigger_savepoint(&id, Some(" "), false, false)
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::Config);
    assert!(error.message.contains("HTTP 400"));
    client.trigger_savepoint(&id, None, true, false).await?;
    let error = client.cancel_job(&id).await.unwrap_err();
    assert!(error.message.contains("HTTP 409"));
    assert!(error.message.contains("Job is not running"));
    assert!(client.cancel_job("id?mode=stop").await.is_err());
    server.shutdown().await
}

#[tokio::test]
async fn cli_lists_jobs_and_passes_savepoint_and_cancel_options() -> Result<()> {
    let (server, backend, id) = start().await?;
    let addr = server.local_addr().to_string();
    let other = JobID::new();
    backend.add_job(other, "second job", 1).await?;
    let output = run_cli(["list", "-m", &addr]).await;
    assert_eq!(output.exit_code, 0);
    assert!(output.stderr.is_empty());
    assert!(output
        .stdout
        .contains(&format!("{id}  running counter  (RUNNING)")));

    let output = run_cli(["--jobmanager", &addr, "savepoint", &id]).await;
    assert_eq!(output.exit_code, 0);
    assert!(output.stdout.contains("checkpoint-id: 1"));
    assert!(output.stdout.contains("memory://savepoints/"));
    let output = run_cli([
        "savepoint",
        "-m",
        &addr,
        &id,
        "/tmp/dir with space",
        "--cancel",
        "--drain",
    ])
    .await;
    assert_eq!(output.exit_code, 0);
    assert!(output.stdout.contains("checkpoint-id: 2"));
    assert!(output.stdout.contains("/tmp/dir with space/savepoint-"));
    assert_eq!(
        backend.stop_mode(id.parse().unwrap()).await,
        Some(StopMode::Terminate)
    );
    let output = run_cli(["cancel", "--jobmanager", &addr, &other.to_string()]).await;
    assert_eq!(output.exit_code, 0);
    assert!(output.stdout.contains("Cancellation accepted"));
    assert!(output.stdout.contains(&other.to_string()));

    let output = run_cli(["-m", &addr, "list"]).await;
    let (running, finished) = output.stdout.split_once("---- Finished Jobs ----").unwrap();
    assert!(running.contains("(none)"));
    assert!(finished.contains("running counter  (FINISHED)"));
    assert!(finished.contains("second job  (CANCELED)"));
    let unknown = JobID::new().to_string();
    let output = run_cli(["cancel", &unknown, "-m", &addr]).await;
    assert_eq!(output.exit_code, 1);
    assert!(output.stdout.is_empty());
    assert!(output.stderr.contains("HTTP 404"));
    server.shutdown().await
}

#[tokio::test]
async fn cli_help_and_invalid_arguments_do_not_contact_a_server() {
    for flag in ["--help", "-h"] {
        let output = run_cli([flag]).await;
        assert_eq!(output.exit_code, 0);
        assert!(output.stdout.contains("127.0.0.1:8081"));
        assert!(output.stdout.contains("--jobmanager"));
        assert!(output.stdout.contains("savepoint"));
    }
    for args in [
        vec![],
        vec!["submit"],
        vec!["list", "-m"],
        vec!["-m", "bad:port", "list"],
        vec!["savepoint"],
        vec!["savepoint", "job", "--oops"],
        vec!["cancel", "job", "--drain"],
        vec!["cancel"],
        vec!["list", "job"],
        vec!["cancel", "job", "extra"],
        vec!["list", "-m", "a:80", "--jobmanager", "b:80"],
    ] {
        let output = run_cli(args).await;
        assert_eq!(output.exit_code, 2, "{output:?}");
        assert!(output.stdout.is_empty());
        assert!(output.stderr.contains("Usage: flink"));
    }
}

#[test]
fn accepts_http_authorities_and_rejects_invalid_or_unsafe_input() {
    for url in [
        "localhost:8081",
        "http://example.org",
        "http://[::1]:8081/v1",
    ] {
        assert!(RestClusterClient::new(url).is_ok(), "{url}");
    }
    for url in [
        "",
        ":80",
        "127.0.0.1:65536",
        "http://:8081",
        "http://host:80/\r\nInjected: yes",
        "https://localhost:8081",
        "http://user@host",
        "host:80?name=test",
        "http://[abc]",
    ] {
        assert!(RestClusterClient::new(url).is_err(), "{url}");
    }
}

#[tokio::test]
async fn native_flink_list_accepts_job_ids_and_statuses_without_names() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let client = RestClusterClient::new(listener.local_addr()?)?;
    let id = JobID::new();
    let mock = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut lines = BufReader::new(&mut stream).lines();
        while !lines.next_line().await.unwrap().unwrap().is_empty() {}
        let body = serde_json::json!({ "jobs": [{ "id": id, "status": "RUNNING" }] });
        let response = format!("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{body}");
        stream.write_all(response.as_bytes()).await.unwrap();
    });
    let jobs = client.list_jobs().await?;
    assert_eq!(jobs[0].job_id, id);
    assert_eq!(jobs[0].status, JobStatus::Running);
    assert!(jobs[0].name.is_empty());
    mock.await.unwrap();
    Ok(())
}

#[tokio::test]
async fn response_framing_and_invalid_json_are_handled_without_waiting_for_eof() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let client = RestClusterClient::new(format!("http://{}/proxy", listener.local_addr()?))?;
    let responses = [
        "HTTP/1.1 200 OK\r\ncOnTent-LengTh: 11\r\n\r\n{\"jobs\":[]}",
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nb\r\n{\"jobs\":[]}\r\n0\r\n\r\n",
        "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n{",
        "HTTP/1.1 503 Unavailable\r\nConnection: close\r\n\r\ncluster unavailable",
    ];
    let mock = tokio::spawn(async move {
        let mut sockets = Vec::new();
        for response in responses {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut lines = BufReader::new(&mut stream).lines();
            assert_eq!(
                lines.next_line().await.unwrap().unwrap(),
                "GET /proxy/jobs HTTP/1.1"
            );
            while !lines.next_line().await.unwrap().unwrap().is_empty() {}
            for piece in response.as_bytes().chunks(4) {
                stream.write_all(piece).await.unwrap();
            }
            sockets.push(stream);
        }
    });
    timeout(Duration::from_secs(3), async {
        for _ in 0..2 {
            assert!(client.list_jobs().await.unwrap().is_empty());
        }
        assert_eq!(
            client.list_jobs().await.unwrap_err().code(),
            ErrorCode::Serialization
        );
        let error = client.list_jobs().await.unwrap_err();
        assert_eq!(error.code(), ErrorCode::Network);
        assert!(error.message.contains("HTTP 503: cluster unavailable"));
        mock.await.unwrap();
    })
    .await
    .expect("client waited for EOF despite explicit framing");
    Ok(())
}

mod deployment;
mod job_graph;

mod live_deployment;

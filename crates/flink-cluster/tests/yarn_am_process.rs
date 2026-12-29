//! Run the actual native binaries against the HTTP AMRM/NM gateway protocols.
#![cfg(unix)]
use flink_core::JobID;
use flink_runtime_web::http::read_response;
use rh_common_error::Result;
use serde_json::{json, Value};
use std::{
    fs,
    path::PathBuf,
    process::{Child, Command},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};

const AM: &str = env!("CARGO_BIN_EXE_flink-yarn-am");
const TM: &str = env!("CARGO_BIN_EXE_flink-taskmanager");

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Config(PathBuf);
impl Drop for Config {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

#[test]
fn help_and_offline_dry_run() -> Result<()> {
    for flag in ["--help", "--dry-run"] {
        let output = Command::new(AM).env_clear().arg(flag).output()?;
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty());
        assert!(!output.stdout.is_empty());
    }
    Ok(())
}

async fn receive(listener: &TcpListener) -> Result<(TcpStream, String, Value)> {
    let (socket, _) = listener.accept().await?;
    let mut stream = BufReader::new(socket);
    let mut line = String::new();
    stream.read_line(&mut line).await?;
    let target = line
        .strip_prefix("POST ")
        .unwrap()
        .split('?')
        .next()
        .unwrap();
    assert!(line.ends_with("?delegation=loopback-token HTTP/1.1\r\n"));
    let mut length = None;
    let mut authenticated = false;
    loop {
        let mut header = String::new();
        assert_ne!(stream.read_line(&mut header).await?, 0);
        if header == "\r\n" {
            break;
        }
        if let Some(value) = header.strip_prefix("Content-Length: ") {
            length = Some(value.trim().parse().unwrap());
        }
        authenticated |= header == "X-Hadoop-Delegation-Token: loopback-token\r\n";
    }
    assert!(authenticated);
    let mut body = vec![0; length.unwrap()];
    stream.read_exact(&mut body).await?;
    Ok((
        stream.into_inner(),
        target.to_owned(),
        serde_json::from_slice(&body).unwrap(),
    ))
}

async fn respond(mut socket: TcpStream, value: Value) -> Result<()> {
    let body = value.to_string();
    socket
        .write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await?;
    Ok(())
}

async fn submit(address: &str) -> Result<()> {
    let mut socket = TcpStream::connect(address).await?;
    let graph = json!({"schema_version":1,"job_name":"native workers","parallelism":2,
        "vertices":[{"id":"src","name":"source"}],"target_count":100000})
    .to_string();
    socket
        .write_all(
            format!(
                "POST /v1/jobs HTTP/1.1\r\nHost: {address}\r\nContent-Length: {}\r\n\r\n{graph}",
                graph.len()
            )
            .as_bytes(),
        )
        .await?;
    let (status, body) = read_response(&mut socket, 65536).await?;
    assert_eq!(status, 202, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["status"],
        "RUNNING"
    );
    Ok(())
}

#[tokio::test]
async fn sigterm_drains_rest_stops_and_releases_native_worker_then_unregisters() -> Result<()> {
    timeout(Duration::from_secs(12), exercise_processes())
        .await
        .expect("AM did not shut down")
}

async fn exercise_processes() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let gateway = listener.local_addr()?.to_string();
    let config = Config(std::env::temp_dir().join(format!("flink-{}.yaml", JobID::new())));
    fs::write(
        &config.0,
        json!({
            "execution.target":"yarn-session", "yarn.application.id":"application_123_0001",
            "yarn.rm.endpoints":gateway, "taskmanager.numberOfTaskSlots":2,
            "taskmanager.memory.process.size":"2048m", "yarn.containers.vcores":2,
            "yarn.heartbeat.interval":"100ms", "yarn.heartbeat.container-request-interval":"10ms"
        })
        .to_string(),
    )?;
    let mut am = Process(
        Command::new(AM)
            .env_clear()
            .arg("--serve")
            .env("FLINK_CONFIG_FILE", &config.0)
            .env("FLINK_YARN_REST_BIND", "127.0.0.1:0")
            .env("FLINK_YARN_DELEGATION_TOKEN", "loopback-token")
            .spawn()?,
    );
    let (socket, target, register) = receive(&listener).await?;
    assert_eq!(
        target,
        "/ws/v1/cluster/apps/application_123_0001/amrm/register"
    );
    let address = register["trackingUrl"]
        .as_str()
        .unwrap()
        .strip_prefix("http://")
        .unwrap();
    respond(socket, json!({})).await?;
    let id = "container_123_0001_01_000001";
    let mut worker = None;
    let launch = async {
        let mut requested = false;
        loop {
            let (socket, path, body) = receive(&listener).await?;
            let reply = match path.rsplit('/').next().unwrap() {
                "request" => {
                    assert!(!requested);
                    assert_eq!(body["resource"], json!({"memory":2048,"vCores":2}));
                    requested = true;
                    json!({})
                }
                "allocate" if requested && worker.is_none() => json!({"allocatedContainers":[{
                    "containerId":id,"nodeId":gateway,"requestId":1,
                    "resource":{"memory":2048,"vCores":2}
                }]}),
                "allocate" => json!({}),
                "start" => {
                    let launch = &body["launchContext"];
                    let command = launch["commands"]["command"].as_str().unwrap();
                    assert!(command.starts_with("./flink-taskmanager --serve"));
                    assert!(!command.contains("java") && !command.contains("org.apache.flink"));
                    let mut tm = Command::new(TM);
                    tm.env_clear().arg("--serve");
                    for pair in launch["environment"]["entry"].as_array().unwrap() {
                        tm.env(
                            pair["key"].as_str().unwrap(),
                            pair["value"].as_str().unwrap(),
                        );
                    }
                    worker = Some(Process(tm.spawn()?));
                    json!({})
                }
                _ => panic!("unexpected gateway call {path}"),
            };
            respond(socket, reply).await?;
        }
    };
    tokio::select! {
        result = submit(address) => result?,
        result = launch => return result,
    }
    assert!(worker.is_some());
    assert!(Command::new("kill")
        .args(["-TERM", &am.0.id().to_string()])
        .status()?
        .success());
    let mut events = Vec::new();
    loop {
        let (socket, path, body) = receive(&listener).await?;
        let operation = path.rsplit('/').next().unwrap();
        match operation {
            "allocate" => {}
            "stop" => {
                assert!(TcpStream::connect(address).await.is_err());
                assert_eq!(body["containerId"], id);
                drop(worker.take().unwrap());
                events.push("stop");
            }
            "release" => {
                assert_eq!(body["containerId"], id);
                events.push("release");
            }
            "unregister" => {
                assert_eq!(body["state"], "FINISHED");
                respond(socket, json!({})).await?;
                break;
            }
            _ => panic!("unexpected shutdown call {path}"),
        }
        respond(socket, json!({})).await?;
    }
    assert_eq!(events, ["stop", "release"]);
    loop {
        if let Some(exit) = am.0.try_wait()? {
            assert!(exit.success(), "{exit}");
            break;
        }
        sleep(Duration::from_millis(10)).await;
    }
    Ok(())
}

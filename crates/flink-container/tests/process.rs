//! Exercise the real binary's environment, CLI and Unix shutdown hook.
#![cfg(unix)]

use flink_core::JobID;
use flink_runtime_web::{http::read_response, JobList, JobStatus};
use std::{
    io,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};

struct Container(Child);

impl Drop for Container {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn application_responds_to_sigterm() -> io::Result<()> {
    let rest = TcpListener::bind("127.0.0.1:0").await?.local_addr()?;
    let id = JobID::new();
    let mut container = Container(
        Command::new(env!("CARGO_BIN_EXE_flink-container"))
            .env_clear()
            .env("FLINK_EXECUTION_MODE", "application")
            .env("FLINK_JOB_ID", id.to_string())
            .env("FLINK_JOBMANAGER_RPC_PORT", "0")
            .args([
                "--rest-addr",
                &rest.to_string(),
                "--job-name",
                "signal test",
            ])
            .stdout(Stdio::null())
            .spawn()?,
    );
    timeout(Duration::from_secs(10), async {
        let mut socket = loop {
            assert_eq!(container.0.try_wait()?, None);
            match TcpStream::connect(rest).await {
                Ok(socket) => break socket,
                Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => {
                    sleep(Duration::from_millis(10)).await;
                }
                Err(error) => return Err(error),
            }
        };
        socket
            .write_all(b"GET /jobs HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await?;
        let (status, body) = read_response(&mut socket, 65536).await?;
        assert_eq!(status, 200);
        let list: JobList = serde_json::from_slice(&body)?;
        assert_eq!(list.jobs.len(), 1);
        assert_eq!(list.jobs[0].job_id, id);
        assert_eq!(list.jobs[0].name, "signal test");
        assert_eq!(list.jobs[0].status, JobStatus::Running);
        assert!(Command::new("kill")
            .args(["-TERM", &container.0.id().to_string()])
            .status()?
            .success());
        loop {
            if let Some(status) = container.0.try_wait()? {
                assert_eq!(status.code(), Some(0));
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
        assert!(TcpStream::connect(rest).await.is_err());
        Ok(())
    })
    .await
    .expect("container did not start or stop in time")
}

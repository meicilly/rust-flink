//! Cross-process M4 scenarios. Each child shares only its harness directory
//! and (for the Web UI and CLI) a loopback address with the test.
use flink_core::JobID;
use flink_it::cluster_harness::{
    resolve_workspace_binary, workspace_build_command, ManagedProcess, ProcessClusterHarness,
};
use std::{
    env, fs,
    io::{self, Write},
    path::{Path, PathBuf},
    process::Command,
    sync::OnceLock,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

const TIMEOUT: Duration = Duration::from_secs(10);

// The M4 libraries are workspace members but are not dev-dependencies of
// flink-it. Build them together so all fixtures use the same feature set.
// Explicit -p targets give us unambiguous lib<name>.rlib paths (no globbing
// for possibly stale artifacts in deps/).
fn fixture(harness: &ProcessClusterHarness, name: &str) -> io::Result<PathBuf> {
    const PACKAGES: &[&str] = &[
        "flink-dstl",
        "flink-statebackend-changelog",
        "flink-clients",
        "flink-runtime-web",
        "flink-filesystems",
        "flink-formats",
        "flink-core",
        "flink-state",
        "rh-common-error",
        "rh-common-fs",
        "serde",
        "serde_json",
        "tokio",
    ];
    static LIBS: OnceLock<io::Result<PathBuf>> = OnceLock::new();
    let profile = LIBS
        .get_or_init(|| {
            let (mut cargo, profile) = workspace_build_command()?;
            cargo.arg("--lib");
            for package in PACKAGES {
                cargo.args(["-p", package]);
            }
            checked_build(&mut cargo)?;
            Ok(profile)
        })
        .as_ref()
        .map_err(|err| io::Error::new(err.kind(), err.to_string()))?;

    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("tests/m4/{name}.rs"));
    let binary = harness
        .temp_dir()
        .join(format!("{name}{}", env::consts::EXE_SUFFIX));
    let mut rustc = Command::new(env::var_os("RUSTC").unwrap_or_else(|| "rustc".into()));
    rustc
        .args(["--edition=2021", "-Dwarnings"])
        .arg(source)
        .arg("-o")
        .arg(&binary)
        .arg("-L")
        .arg(profile.join("deps"));
    for package in PACKAGES {
        let lib = package.replace('-', "_");
        let path = profile.join(format!("lib{lib}.rlib"));
        rustc
            .arg("--extern")
            .arg(format!("{lib}={}", path.display()));
    }
    checked_build(&mut rustc)?;
    Ok(binary)
}

fn checked_build(command: &mut Command) -> io::Result<()> {
    let output = command.output()?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "{command:?} failed ({})\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        )));
    }
    Ok(())
}

// The child flushes one complete line only after checkpoint publication or
// server startup. Detect an early exit without waiting out the deadline.
fn ready(process: &mut ManagedProcess) -> io::Result<String> {
    let start = Instant::now();
    loop {
        let line = process.read_stdout()?;
        if line.ends_with('\n') {
            return Ok(line.trim_end().to_owned());
        }
        if start.elapsed() >= TIMEOUT
            || process
                .wait_with_timeout(Duration::from_millis(10))?
                .is_some()
        {
            return Err(io::Error::other(format!(
                "child did not become ready\n{}",
                process.combined_logs()?
            )));
        }
    }
}

fn success(process: &mut ManagedProcess) -> io::Result<String> {
    let status = process.wait_with_timeout(TIMEOUT)?;
    assert_eq!(
        status.and_then(|s| s.code()),
        Some(0),
        "unexpected exit {status:?}\n{}",
        process.combined_logs()?
    );
    process.read_stdout()
}

#[test]
fn changelog_recovers_materialization_and_confirmed_dstl_after_sigkill() -> io::Result<()> {
    let mut harness = ProcessClusterHarness::new()?;
    let exe = fixture(&harness, "changelog")?;
    let writer = harness.spawn("writer", Command::new(&exe).arg("write"))?;
    let segment: serde_json::Value = serde_json::from_str(&ready(writer)?)?;
    let killed = writer.sigkill()?;
    assert!(!killed.success());
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(killed.signal(), Some(9));
    }

    // A torn append after the last acknowledged frame contains the length
    // and sequence number but lacks the rest of the body and its checksum.
    let path = Path::new(segment["path"].as_str().unwrap());
    let confirmed = fs::read(path)?;
    assert_eq!(confirmed.len() as u64, segment["length"].as_u64().unwrap());
    let mut tail = fs::OpenOptions::new().append(true).open(path)?;
    tail.write_all(&64u32.to_be_bytes())?;
    tail.write_all(&segment["to_sqn"].as_u64().unwrap().to_be_bytes())?;
    tail.sync_all()?;
    drop(tail);
    assert!(fs::metadata(path)?.len() > confirmed.len() as u64);

    success(harness.spawn("restore", Command::new(&exe).arg("restore"))?)?;
    assert!(
        fs::read(path)? == confirmed,
        "repair changed the committed prefix"
    );
    success(harness.spawn("reopen", Command::new(&exe).arg("restore"))?)?;
    Ok(())
}

async fn check_dashboard(address: &str) -> io::Result<()> {
    let mut stream = TcpStream::connect(address).await?;
    let request = format!("GET / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await?;
    let mut response = String::new();
    stream.read_to_string(&mut response).await?;
    let (headers, html) = response.split_once("\r\n\r\n").expect("HTTP headers");
    assert_eq!(headers.lines().next(), Some("HTTP/1.1 200 OK"));
    assert!(headers.contains("Content-Type: text/html"));
    assert!(headers.contains("Cache-Control: no-cache"));
    assert!(html.contains("<title>Apache Flink Web Dashboard</title>"));
    assert!(html.contains("<flink-root></flink-root>") && html.contains(r#"src="main."#));
    Ok(())
}

#[tokio::test]
async fn web_monitor_serves_rest_dashboard_and_real_cli() -> io::Result<()> {
    let mut harness = ProcessClusterHarness::new()?;
    let server = fixture(&harness, "web")?;
    let cli = resolve_workspace_binary("flink-clients", "flink")?;
    let id = JobID::new().to_string();
    let address = ready(harness.spawn("monitor", Command::new(server).arg(&id))?)?;
    timeout(TIMEOUT, check_dashboard(&address)).await??;

    let missing = harness.spawn(
        "missing",
        Command::new(&cli).args(["-m", &address, "cancel", &JobID::new().to_string()]),
    )?;
    let status = missing.wait_with_timeout(TIMEOUT)?;
    assert_eq!(
        status.and_then(|s| s.code()),
        Some(1),
        "{}",
        missing.combined_logs()?
    );
    assert!(missing.read_stdout()?.is_empty());
    assert!(missing.read_stderr()?.contains("HTTP 404"));

    let mut run = |args: &[&str]| {
        let mut command = Command::new(&cli);
        command.args(["-m", &address]).args(args);
        success(harness.spawn(args[0], &mut command)?)
    };
    let list = run(&["list"])?;
    assert!(
        list.contains(&format!("{id}  cli-counter  (RUNNING)")),
        "{list}"
    );
    let saved = run(&["savepoint", &id, "mem://cli"])?;
    assert_eq!(
        saved.trim(),
        format!("Savepoint completed (checkpoint-id: 1). Path: mem://cli/savepoint-{id}-1")
    );
    let cancelled = run(&["cancel", &id])?;
    assert_eq!(
        cancelled.trim(),
        format!("Cancellation accepted for job {id}.")
    );
    // The server checks both effects through the REST client before shutdown.
    success(harness.process_mut("monitor")?)?;
    Ok(())
}

#[test]
fn registry_routes_atomic_json_and_csv_roundtrips() -> io::Result<()> {
    let mut harness = ProcessClusterHarness::new()?;
    let exe = fixture(&harness, "formats")?;
    success(harness.spawn("formats", &mut Command::new(exe))?)?;
    // Verify the file:// publication independently of the registry.
    let dir = harness.temp_dir().join("records");
    let json = fs::read(dir.join("data.json"))?;
    let records: Vec<serde_json::Value> = serde_json::from_slice(&json)?;
    assert_eq!(records.len(), 3);
    assert_eq!(records[1]["name"], "上海,浦东");
    assert!(fs::read_to_string(dir.join("data.csv"))?.contains("\"上海,浦东\""));
    Ok(())
}

//! Exercise the actual flink binary against the same session as JSON submissions.
use super::{support::Capture, Cluster, Command, Files, JobStatus, Result};
use std::{fs, path::Path, process::Output};

#[path = "../support/jar.rs"]
mod fixture;

async fn run(dir: &Path, args: &[&str]) -> Result<(Output, Capture)> {
    let cluster = Cluster::new(JobStatus::Finished).await?;
    let tmp = dir.join("tmp");
    fs::create_dir_all(&tmp)?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_flink"));
    command
        .current_dir(dir)
        .env("TMPDIR", &tmp)
        .args(["-m", &cluster.address, "run", "-Dclient.poll-interval-ms=1"])
        .args(args);
    let (result, capture) = cluster
        .drive(tokio::task::spawn_blocking(move || command.output()))
        .await?;
    let output = result.unwrap()?;
    assert_eq!(
        fs::read_dir(tmp)?.count(),
        0,
        "extractor left temporary files"
    );
    Ok((output, capture))
}

#[tokio::test]
async fn detached_jar_posts_one_native_graph_and_forwards_program_switches() -> Result<()> {
    let files = Files::new()?;
    let jar = fixture::compile(&files.0, fixture::NATIVE, true)?;
    let (output, capture) = run(
        &files.0,
        &[
            jar.file_name().unwrap().to_str().unwrap(),
            "-d",
            "-p",
            "3",
            "-s",
            "/saved",
            "-n",
            "--out",
            "a b",
            "",
            "--help",
            "--",
            "-p",
            "7",
        ],
    )
    .await?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("Submitted job") && !stdout.contains("FINISHED"));
    assert!(!stdout.contains("user output"));
    assert_eq!(capture.requests, ["POST /v1/jobs"]);
    assert_eq!(capture.configuration["execution.attached"], "false");
    assert_eq!(capture.configuration["parallelism.default"], "3");
    let graph = capture.graph;
    assert_eq!(graph["job_name"], "native --out|a b||--help|--|-p|7");
    assert_eq!(graph["restore_savepoint_path"], "/saved");
    assert_eq!(graph["allow_non_restored_state"], true);
    assert_eq!(graph["parallelism"], 3);
    assert_eq!(
        graph["vertices"][0]["metadata"]["m16.execution_mode"],
        "rust_native"
    );
    assert_eq!(
        graph["vertices"][0]["metadata"]["m16.elements"],
        r#"["one","二"]"#
    );
    assert_eq!(graph["edges"][0]["target"], graph["vertices"][1]["id"]);
    Ok(())
}

#[tokio::test]
async fn attached_zip_without_manifest_entry_posts_udfs_and_follows_logs() -> Result<()> {
    let files = Files::new()?;
    let jar = fixture::compile(&files.0, fixture::CUSTOM, false)?;
    let path = files.0.join("download");
    fs::rename(jar, &path)?;
    let (output, capture) = run(
        &files.0,
        &[
            "download",
            "-c",
            "example.Job",
            "--parallelism=2",
            "--",
            "8",
            "-d",
            "--class",
            "literal",
        ],
    )
    .await?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    for line in [
        "CREATED",
        "RUNNING",
        "source started",
        "sink flushed",
        "FINISHED",
    ] {
        assert_eq!(stdout.matches(line).count(), 1, "{stdout}");
    }
    assert_eq!(capture.requests[0], "POST /v1/jobs");
    assert!(capture.requests[1..]
        .iter()
        .all(|r| r.starts_with("GET /v1/jobs/")));
    assert_eq!(capture.configuration["execution.attached"], "true");
    let graph = capture.graph;
    assert_eq!(graph["job_name"], "custom 8|-d|--class|literal");
    assert_eq!(graph["parallelism"], 2);
    assert_eq!(graph["vertices"][1]["parallelism"], 2);
    assert_eq!(graph["edges"][1]["source"], graph["vertices"][1]["id"]);
    assert_eq!(graph["edges"][1]["target"], graph["vertices"][2]["id"]);
    let map = &graph["vertices"][1]["metadata"];
    assert_eq!(map["m16.execution_mode"], "jvm_worker");
    assert_eq!(map["m16.operator_kind"], "map");
    assert_eq!(map["m16.operator_class"], "example.Job$Add");
    assert_eq!(map["m16.keyed"], "true");
    assert_eq!(map["m16.jar_path"], path.canonicalize()?.to_str().unwrap());
    assert!(map["m16.serialized_udf_b64"]
        .as_str()
        .unwrap()
        .starts_with("rO0AB"));
    assert_eq!(
        graph["vertices"][2]["metadata"]["m16.operator_kind"],
        "filter"
    );
    Ok(())
}

#[tokio::test]
async fn jar_extraction_failures_report_java_diagnostics_without_contacting_rest() -> Result<()> {
    let files = Files::new()?;
    let jar = fixture::compile(&files.0, fixture::NATIVE, false)?;
    let path = jar.to_str().unwrap();
    fs::write(files.0.join("broken.jar"), b"broken ZIP")?;
    for (args, expected) in [
        (vec!["broken.jar", "-d"], "Cannot read JAR/ZIP"),
        (vec![path], "has no Main-Class"),
        (
            vec!["--class=example.Job", path, "fail"],
            "failure after execute",
        ),
    ] {
        let (output, capture) = run(&files.0, &args).await?;
        assert_eq!(output.status.code(), Some(1));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(expected), "{stderr}");
        assert!(output.stdout.is_empty());
        assert!(capture.requests.is_empty(), "{capture:?}");
    }
    Ok(())
}

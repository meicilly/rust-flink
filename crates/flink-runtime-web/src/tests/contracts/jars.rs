use super::*;
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

const MULTIPART: &str = "Content-Type: multipart/form-data; boundary=\"WebKit-123\"";

fn multipart(filename: &str, data: &[u8]) -> Vec<u8> {
    let mut body = format!(
        "--WebKit-123\r\nContent-Disposition: form-data; name=\"extra\"\r\n\r\nignored\r\n\
         --WebKit-123\r\nContent-Disposition: form-data; name=\"jarfile\"; filename=\"{filename}\"\r\n\
         Content-Type: application/java-archive\r\n\r\n"
    ).into_bytes();
    body.extend_from_slice(data);
    body.extend_from_slice(b"\r\n--WebKit-123--\r\n");
    body
}

// Use actual binary payloads, including invalid UTF-8 and NUL bytes.
async fn upload(
    server: &WebMonitorServer,
    path: &str,
    headers: &str,
    data: &[u8],
    status: u16,
) -> Result<Value> {
    let mut stream = TcpStream::connect(server.local_addr()).await?;
    let head = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\n{headers}\r\nContent-Length: {}\r\n\r\n",
        data.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(data).await?;
    let (code, bytes) = timeout(
        Duration::from_secs(3),
        http::read_response(&mut stream, 4096),
    )
    .await
    .expect("upload stalled")?;
    let reply: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(code, status, "{reply}");
    if status == 200 {
        assert_eq!(reply["status"], "success");
        let id = reply["filename"].as_str().unwrap();
        assert!(!id.is_empty() && !id.contains(['/', '\\']));
    } else {
        assert!(reply["errors"][0].is_string());
    }
    Ok(reply)
}

#[tokio::test]
async fn multipart_graph_plan_and_run_share_validation_and_prefer_angular_body() -> Result<()> {
    for prefix in ["", "/v1"] {
        let backend = InMemoryBackend::new(2, 6);
        let server = WebMonitorServer::bind("127.0.0.1:0", backend.clone()).await?;
        let root = format!("{prefix}/jars");
        let empty = json!({"address":format!("http://{}", server.local_addr()),"files":[]});
        assert_eq!(get(&server, &root).await?, empty);
        let job = JobID::new();
        let graph = join_graph(job);
        let data = multipart("库存; v1.jar", graph.to_string().as_bytes());
        let reply = upload(&server, &format!("{root}/upload"), MULTIPART, &data, 200).await?;
        let id = reply["filename"].as_str().unwrap();
        let files = get(&server, "/v1/jars").await?;
        assert_eq!(files["files"].as_array().unwrap().len(), 1);
        let file = &files["files"][0];
        assert_eq!(file["id"], id);
        assert_eq!(file["name"], "库存; v1.jar");
        assert!(file["uploaded"].as_i64().unwrap() > 0);
        assert_eq!(
            file["entry"],
            json!([{"name":graph["job_name"], "description":null}])
        );

        let jar = format!("{root}/{id}");
        let plan = get(
            &server,
            &format!("{jar}/plan?entry-class=main&parallelism=4&program-args=abc"),
        )
        .await?;
        assert_eq!(plan["plan"]["jid"], job.to_string());
        assert_eq!(plan["plan"]["name"], graph["job_name"]);
        assert_eq!(plan["plan"]["type"], "STREAMING");
        let nodes = plan["plan"]["nodes"].as_array().unwrap();
        assert_eq!(nodes.len(), 3);
        assert!(nodes.iter().all(|node| node["parallelism"] == 4));
        assert_eq!(nodes[2]["inputs"][0]["id"], nodes[1]["id"]);
        assert_eq!(
            request(
                &server,
                "POST",
                &format!("{jar}/plan"),
                r#"{"parallelism":4}"#,
                "200 OK"
            )
            .await?,
            plan
        );
        assert_eq!(
            get(&server, &format!("{jar}/plan")).await?["plan"]["nodes"][0]["parallelism"],
            1
        );
        request(
            &server,
            "GET",
            &format!("{jar}/plan?parallelism=9"),
            "",
            "400 Bad Request",
        )
        .await?;
        for body in [
            "{",
            "[]",
            r#"{"parallelism":"0"}"#,
            r#"{"parallelism":"9"}"#,
            r#"{"parallelism":"no"}"#,
            r#"{"allowNonRestoredState":"yes"}"#,
            r#"{"savepointPath":"a\u0000b"}"#,
        ] {
            request(
                &server,
                "POST",
                &format!("{jar}/run"),
                body,
                "400 Bad Request",
            )
            .await?;
        }
        assert!(backend.list_jobs().await?.is_empty());
        let body = json!({
            "entryClass":"main", "parallelism":"4", "programArgs":"--flag",
            "savepointPath":"memory://saved/1", "allowNonRestoredState":"true"
        });
        let url = format!("{jar}/run?entry-class=main&parallelism=2&program-args=--flag&savepointPath=--flag&allowNonRestoredState=false");
        let result = request(&server, "POST", &url, &body.to_string(), "200 OK").await?;
        assert_eq!(result, json!({"jobid":job}));
        assert_eq!(
            backend.submission_options(job).await.unwrap(),
            JobSubmissionOptions {
                parallelism: Some(4),
                step_delay_ms: None,
                from_savepoint: Some("memory://saved/1".into()),
                allow_non_restored_state: Some(true),
                dynamic_properties: None,
            }
        );
        assert_eq!(
            get(&server, &format!("{prefix}/jobs/{job}/plan")).await?,
            plan
        );
        request(&server, "POST", &url, &body.to_string(), "409 Conflict").await?;
        let encoded = format!("%{:02x}{}", id.as_bytes()[0], &id[1..]);
        assert_eq!(
            request(
                &server,
                "DELETE",
                &format!("{root}/{encoded}"),
                "",
                "200 OK"
            )
            .await?,
            json!({})
        );
        assert_eq!(get(&server, "/jars").await?, empty);
        assert!(backend.job_details(job).await?.is_some());
        for (method, suffix) in [("DELETE", ""), ("GET", "/plan"), ("POST", "/run")] {
            request(
                &server,
                method,
                &format!("{jar}{suffix}"),
                "",
                "404 Not Found",
            )
            .await?;
        }
        server.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn raw_graph_supports_defaults_empty_fields_typed_scalars_and_query_fallback() -> Result<()> {
    let backend = InMemoryBackend::new(1, 16);
    let server = WebMonitorServer::bind("127.0.0.1:0", backend.clone()).await?;
    for (body, query, parallelism, path, allow) in [
        (
            json!({"entryClass":"", "programArgs":"", "parallelism":"", "savepointPath":"", "allowNonRestoredState":""}),
            "",
            2,
            "memory://default",
            true,
        ),
        (
            json!({"parallelism":3,"allowNonRestoredState":false,"savepointPath":"memory://body"}),
            "",
            3,
            "memory://body",
            false,
        ),
        (
            json!({"entryClass":null, "programArgs":null, "parallelism":null, "savepointPath":null, "allowNonRestoredState":null}),
            "?parallelism=4&savepointPath=file%3A%2F%2F%2Fsaved&allowNonRestoredState=false",
            4,
            "file:///saved",
            false,
        ),
    ] {
        let id = JobID::new();
        let graph = json!({"jobGraph":join_graph(id),"parallelism":2,"fromSavepoint":"memory://default",
            "allowNonRestoredState":true,"dynamicProperties":{"private":"value"}});
        let reply = request(
            &server,
            "POST",
            "/jars/upload",
            &graph.to_string(),
            "200 OK",
        )
        .await?;
        let jar = reply["filename"].as_str().unwrap();
        assert_eq!(reply["status"], "success");
        let url = format!("/v1/jars/{jar}/run{query}");
        assert_eq!(
            request(&server, "POST", &url, &body.to_string(), "200 OK").await?,
            json!({"jobid":id})
        );
        let options = backend.submission_options(id).await.unwrap();
        assert_eq!(options.parallelism, Some(parallelism));
        assert_eq!(options.from_savepoint.as_deref(), Some(path));
        assert_eq!(options.allow_non_restored_state, Some(allow));
        assert_eq!(options.dynamic_properties.unwrap()["private"], "value");
    }
    assert!(!get(&server, "/jars").await?.to_string().contains("private"));
    assert!(!get(&server, "/jobmanager/config")
        .await?
        .to_string()
        .contains("private"));
    server.shutdown().await
}

// Compile outside the checkout and discard the source, classes and original
// archive before submitting. Only the monitor's own copy can be executed.
fn compile_jar(manifest: Option<&str>) -> Result<Vec<u8>> {
    struct Fixture(PathBuf);
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    let root = std::env::temp_dir().join(format!("web-jar-test-{}", JobID::new()));
    fs::create_dir(&root)?;
    let fixture = Fixture(root);
    let tools = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tools");
    let bin = tools.join("jdk/bin");
    let source = fixture.0.join("Job.java");
    let classes = fixture.0.join("classes");
    let jar = fixture.0.join("example.jar");
    fs::create_dir(&classes)?;
    fs::write(
        &source,
        r#"
package web;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
public class Job {
    public static class Add implements MapFunction<Integer, Integer> {
        public Integer map(Integer n) { return n + 1; }
    }
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.fromData(1, 2, 3).keyBy(n -> n)
            .map(new Add()).name("add one").setMaxParallelism(64).print("web");
        env.execute("web " + String.join("|", args));
        if (args.length > 0 && args[0].equals("fail"))
            throw new IllegalStateException("failure after execute");
    }
}
"#,
    )?;
    let compiled = Command::new(bin.join("javac"))
        .arg("-cp")
        .arg(tools.join("flink-2.0.0/lib/*"))
        .arg("-d")
        .arg(&classes)
        .arg(source)
        .output()?;
    assert!(
        compiled.status.success(),
        "{}",
        String::from_utf8_lossy(&compiled.stderr)
    );
    let mut pack = Command::new(bin.join("jar"));
    pack.args(["--create", "--file"])
        .arg(&jar)
        .arg("--no-manifest");
    if let Some(text) = manifest {
        // Supply the file verbatim to preserve continuation lines.
        fs::create_dir(classes.join("META-INF"))?;
        fs::write(classes.join("META-INF/MANIFEST.MF"), text)?;
    } else {
        // Exercise multipart boundary matching and CRC validation on binary data.
        let mut bytes = b"\0\xff\r\n--WebKit-123-not-a-delimiter".to_vec();
        bytes.resize(70 * 1024, 0xff);
        fs::write(classes.join("payload"), bytes)?;
        pack.arg("--no-compress");
    }
    let packed = pack.arg("-C").arg(classes).arg(".").output()?;
    assert!(
        packed.status.success(),
        "{}",
        String::from_utf8_lossy(&packed.stderr)
    );
    Ok(fs::read(jar)?)
}

#[tokio::test]
async fn jvm_jar_plan_run_and_delete_preserve_operator_metadata() -> Result<()> {
    let bytes = compile_jar(Some(
        "Manifest-Version: 1.0\r\nMain-Class: web.\r\n Job\r\n\r\n",
    ))?;
    let backend = InMemoryBackend::new(1, 6);
    let server = WebMonitorServer::bind("127.0.0.1:0", backend.clone()).await?;
    let data = multipart("user job.jar", &bytes);
    let uploaded = upload(&server, "/v1/jars/upload", MULTIPART, &data, 200).await?;
    let id = uploaded["filename"].as_str().unwrap();
    let file = &get(&server, "/jars").await?["files"][0];
    assert_eq!(file["id"], id);
    assert_eq!(file["name"], "user job.jar");
    assert_eq!(
        file["entry"],
        json!([{"name":"web.Job","description":null}])
    );

    let jar = format!("/jars/{id}");
    let plan = get(
        &server,
        &format!("{jar}/plan?parallelism=3&program-args=--out%20%22two%20words%22%20%27%27"),
    )
    .await?;
    let plan = &plan["plan"];
    assert!(plan["jid"].as_str().unwrap().parse::<JobID>().is_ok());
    assert_eq!(plan["name"], "web --out|two words|");
    assert_eq!(plan["type"], "STREAMING");
    let nodes = plan["nodes"].as_array().unwrap();
    assert_eq!(nodes.len(), 3);
    assert_eq!(nodes[0]["parallelism"], 1);
    assert_eq!(nodes[1]["parallelism"], 3);
    assert_eq!(nodes[1]["operator"], "add one");
    assert_eq!(nodes[1]["inputs"][0]["id"], nodes[0]["id"]);
    assert_eq!(nodes[1]["inputs"][0]["ship_strategy"], "ALL_TO_ALL");
    assert_eq!(nodes[2]["inputs"][0]["id"], nodes[1]["id"]);
    assert_eq!(nodes[2]["inputs"][0]["ship_strategy"], "FORWARD");
    assert!(backend.list_jobs().await?.is_empty());

    let body = json!({
        "entryClass":"web.Job", "parallelism":"2", "programArgs":"--input 'a b'",
        "savepointPath":"memory://restore", "allowNonRestoredState":"true"
    });
    let url = format!("{jar}/run?entry-class=missing.Main&parallelism=4&program-args=fail&savepointPath=fail&allowNonRestoredState=false");
    let result = request(&server, "POST", &url, &body.to_string(), "200 OK").await?;
    let job: JobID = serde_json::from_value(result["jobid"].clone()).unwrap();
    assert_eq!(
        backend.submission_options(job).await.unwrap(),
        JobSubmissionOptions {
            parallelism: Some(2),
            step_delay_ms: None,
            from_savepoint: Some("memory://restore".into()),
            allow_non_restored_state: Some(true),
            dynamic_properties: None,
        }
    );
    let graph = backend.job_graph(job).await?.unwrap();
    assert_eq!(graph.job_id, job);
    assert_eq!(graph.job_name, "web --input|a b");
    assert_eq!(graph.vertices.len(), 3);
    for vertex in &graph.vertices {
        assert_eq!(vertex.operator_ids.len(), 1);
        assert_eq!(vertex.id.as_bytes(), vertex.operator_ids[0].as_bytes());
    }
    let source = &graph.vertices[0];
    assert_eq!(source.parallelism, 1);
    assert_eq!(source.metadata["m16.execution_mode"], "rust_native");
    assert_eq!(source.metadata["m16.elements"], "[1,2,3]");
    let map = &graph.vertices[1];
    assert_eq!(map.parallelism, 2);
    assert_eq!(map.max_parallelism, Some(64));
    assert_eq!(map.inputs[0].source, source.results[0].id);
    let meta = &map.metadata;
    assert_eq!(meta["m16.execution_mode"], "jvm_worker");
    assert_eq!(meta["m16.operator_kind"], "map");
    assert_eq!(meta["m16.operator_class"], "web.Job$Add");
    assert_eq!(meta["m16.keyed"], "true");
    assert!(meta["m16.serialized_udf_b64"].starts_with("rO0AB"));
    assert_eq!(graph.vertices[2].metadata["m16.sink_identifier"], "web");
    let path = Path::new(&meta["m16.jar_path"]);
    assert!(path.is_absolute());
    assert_eq!(fs::read(path)?, bytes);
    assert_eq!(
        request(&server, "DELETE", &jar, "", "200 OK").await?,
        json!({})
    );
    assert!(!path.exists());
    assert_eq!(get(&server, "/jars").await?["files"], json!([]));
    server.shutdown().await
}

#[tokio::test]
async fn missing_entry_can_be_overridden_and_java_failures_are_bad_requests() -> Result<()> {
    let bytes = compile_jar(None)?;
    let backend = InMemoryBackend::new(1, 6);
    let server = WebMonitorServer::bind("127.0.0.1:0", backend.clone()).await?;
    let (other, _, _) = start().await?;
    let mut corrupt = bytes.clone();
    let marker = b"--WebKit-123-not-a-delimiter";
    let offset = corrupt
        .windows(marker.len())
        .position(|s| s == marker)
        .unwrap();
    corrupt[offset] ^= 1;
    for data in [b"forged".as_slice(), b"PK\x03\x04truncated", &corrupt] {
        let error = upload(
            &server,
            "/jars/upload",
            MULTIPART,
            &multipart("bad.jar", data),
            400,
        )
        .await?;
        assert!(
            error["errors"][0].as_str().unwrap().contains("JAR/ZIP"),
            "{error}"
        );
    }
    assert_eq!(get(&server, "/jars").await?["files"], json!([]));
    let a = upload(
        &server,
        "/v1/jars/upload",
        MULTIPART,
        &multipart("binary.jar", &bytes),
        200,
    )
    .await?;
    let b = upload(
        &server,
        "/jars/upload",
        "Content-Disposition: attachment; filename=\"binary.jar\"",
        &bytes,
        200,
    )
    .await?;
    assert_ne!(a["filename"], b["filename"]);
    let listing = get(&server, "/jars").await?;
    assert_eq!(listing["files"].as_array().unwrap().len(), 2);
    assert_eq!(get(&other, "/jars").await?["files"], json!([]));
    assert_eq!(listing["files"][0]["entry"], json!([]));
    let jar = format!("/v1/jars/{}", a["filename"].as_str().unwrap());
    for (method, suffix, message) in [
        ("GET", "plan", "Main-Class"),
        ("POST", "plan", "entry-class"),
        ("POST", "run", "Main-Class"),
        ("GET", "plan?entry-class=missing.Main", "missing.Main"),
        (
            "POST",
            "run?entry-class=web.Job&program-args=fail",
            "failure after execute",
        ),
    ] {
        let err = request(
            &server,
            method,
            &format!("{jar}/{suffix}"),
            "",
            "400 Bad Request",
        )
        .await?;
        assert!(
            err["errors"][0].as_str().unwrap().contains(message),
            "{err}"
        );
    }
    assert!(backend.list_jobs().await?.is_empty());
    let plan = request(
        &server,
        "POST",
        &format!("{jar}/plan?entry-class=web.Job"),
        r#"{"programArgs":"preview","parallelism":2}"#,
        "200 OK",
    )
    .await?;
    assert_eq!(plan["plan"]["name"], "web preview");
    assert_eq!(plan["plan"]["nodes"][1]["parallelism"], 2);
    let result = request(
        &server,
        "POST",
        &format!("{jar}/run"),
        r#"{"entryClass":"web.Job"}"#,
        "200 OK",
    )
    .await?;
    let job: JobID = serde_json::from_value(result["jobid"].clone()).unwrap();
    let graph = backend.job_graph(job).await?.unwrap();
    let path = Path::new(&graph.vertices[1].metadata["m16.jar_path"]);
    assert_eq!(fs::read(path)?, bytes);
    fs::write(path, b"damaged after upload")?;
    let bad = request(
        &server,
        "GET",
        &format!("{jar}/plan?entry-class=web.Job"),
        "",
        "400 Bad Request",
    )
    .await?;
    assert!(
        bad["errors"][0].as_str().unwrap().contains("JAR/ZIP"),
        "{bad}"
    );
    other.shutdown().await?;
    server.shutdown().await?;
    assert!(!path.exists());
    Ok(())
}

#[tokio::test]
async fn jar_routes_reject_traversal_malformed_parts_and_oversized_bodies() -> Result<()> {
    let (server, _, _) = start().await?;
    for prefix in ["", "/v1"] {
        let root = format!("{prefix}/jars");
        let path = format!("{root}/upload");
        for filename in [
            "",
            ".jar",
            "../bad.jar",
            "dir\\bad.jar",
            "..%2Fbad.jar",
            "C:bad.jar",
            "bad\0.jar",
            "bad.txt",
        ] {
            upload(&server, &path, MULTIPART, &multipart(filename, b"PK"), 400).await?;
        }
        let mut truncated = multipart("test.jar", b"PK");
        truncated.truncate(truncated.len() - 6);
        let mut duplicate = truncated.clone();
        duplicate.truncate(duplicate.len() - 10);
        duplicate.extend_from_slice(&multipart("test.jar", b"PK"));
        for bad in [
            truncated,
            duplicate,
            multipart("empty.jar", b""),
            b"--WebKit-123--\r\n".to_vec(),
        ] {
            upload(&server, &path, MULTIPART, &bad, 400).await?;
        }
        upload(
            &server,
            &path,
            "Content-Type: multipart/form-data",
            b"missing boundary",
            400,
        )
        .await?;
        for id in [
            "..",
            "%2e%2e%2Ffile.jar",
            "bad%5cname",
            "%252F",
            "a%00b",
            "%FF",
            "%zz",
        ] {
            for (method, suffix) in [("DELETE", ""), ("GET", "/plan"), ("POST", "/run")] {
                request(
                    &server,
                    method,
                    &format!("{root}/{id}{suffix}"),
                    "",
                    "400 Bad Request",
                )
                .await?;
            }
        }
        request(
            &server,
            "POST",
            &format!("{path}?filename=..%2Fbad.jar"),
            "raw",
            "400 Bad Request",
        )
        .await?;
        request(
            &server,
            "POST",
            &path,
            r#"{"jobGraph":{}}"#,
            "400 Bad Request",
        )
        .await?;
        exchange(
            &server,
            &format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 8388609\r\n\r\n"),
            "413 Payload Too Large",
        )
        .await?;
        for (method, suffix) in [
            ("POST", ""),
            ("GET", "/upload"),
            ("GET", "/id/run"),
            ("PUT", "/id/plan"),
        ] {
            request(
                &server,
                method,
                &format!("{root}{suffix}"),
                "",
                "405 Method Not Allowed",
            )
            .await?;
        }
        assert_eq!(get(&server, &root).await?["files"], json!([]));
    }
    server.shutdown().await
}

#[tokio::test]
async fn upload_repository_releases_capacity_on_delete() -> Result<()> {
    let (server, _, _) = start().await?;
    let path = "/jars/upload?filename=test.jar";
    let graph = join_graph(JobID::new()).to_string();
    for _ in 0..64 {
        request(&server, "POST", path, &graph, "200 OK").await?;
    }
    request(&server, "POST", path, &graph, "413 Payload Too Large").await?;
    let files = get(&server, "/v1/jars").await?;
    assert_eq!(files["files"].as_array().unwrap().len(), 64);
    let id = files["files"][0]["id"].as_str().unwrap();
    request(&server, "DELETE", &format!("/jars/{id}"), "", "200 OK").await?;
    request(&server, "POST", path, &graph, "200 OK").await?;
    server.shutdown().await
}

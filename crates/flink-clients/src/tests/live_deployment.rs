use super::*;
use crate::{
    cli::{run_cli_with_deployer, CliOutput},
    KubernetesClusterDeployer, RealClusterDeployer, YarnClusterDeployer,
};
use flink_kubernetes::{FlinkKubeClient, InMemoryKubernetesClient};
use flink_yarn::{MockYarnClient, NativeBinaryDistribution, YarnClient};
use serde_json::{json, Value};
use std::{collections::BTreeMap, fs, path::PathBuf, sync::Arc};
use tokio::{io::AsyncReadExt, net::TcpStream};

struct Files(PathBuf);

impl Files {
    fn new() -> Result<Self> {
        let root = std::env::temp_dir().join(format!("flink-deploy-{}", JobID::new()));
        fs::create_dir(&root)?;
        Ok(Self(root))
    }
    fn write(&self, name: &str, content: &str) -> Result<String> {
        let path = self.0.join(name);
        fs::write(&path, content)?;
        Ok(path.to_string_lossy().into_owned())
    }
}
impl Drop for Files {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn graph() -> Value {
    json!({"schema_version":1, "job_name":"totals",
        "vertices":[{"id":"s","name":"source","values":[3,5]}, {"id":"t","name":"sink"}],
        "edges":[{"source":"s","target":"t"}],"from_savepoint":"/previous"})
}

fn deployed(output: CliOutput) -> Value {
    assert_eq!(output.exit_code, 0, "{output:?}");
    assert!(output.stderr.is_empty());
    assert!(!output.stdout.contains("private-token"));
    let doc: Value = serde_json::from_str(&output.stdout).unwrap();
    assert_eq!(doc["result"]["status"], "deployed");
    doc["result"].clone()
}

async fn request(listener: &TcpListener, credential: &str) -> Result<(TcpStream, String, Value)> {
    let (socket, _) = timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()?;
    let mut stream = BufReader::new(socket);
    let mut first = String::new();
    stream.read_line(&mut first).await?;
    let mut headers = String::new();
    let mut size = 0;
    loop {
        let mut line = String::new();
        assert_ne!(stream.read_line(&mut line).await?, 0);
        if line == "\r\n" {
            break;
        }
        if let Some(text) = line.strip_prefix("Content-Length: ") {
            size = text.trim().parse().unwrap();
        }
        headers.push_str(&line);
    }
    assert!(headers.contains(credential));
    let mut bytes = vec![0; size];
    stream.read_exact(&mut bytes).await?;
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    Ok((
        stream.into_inner(),
        first
            .trim_end()
            .strip_suffix(" HTTP/1.1")
            .unwrap()
            .to_owned(),
        body,
    ))
}

async fn respond(mut socket: TcpStream, value: Value) -> Result<()> {
    let body = value.to_string();
    socket
        .write_all(
            format!(
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await?;
    Ok(())
}

// A submission acknowledgement is followed by the attached client's GET.
pub(super) async fn finish_job(listener: &TcpListener, prefix: &str, jid: JobID) -> Result<()> {
    let (socket, line, _) = request(listener, "").await?;
    assert_eq!(line, format!("GET {prefix}/jobs/{jid}"));
    respond(socket, json!({"jid": jid, "state": "FINISHED", "logs": []})).await
}

#[tokio::test]
async fn yarn_cli_submits_native_sessions_and_applications_and_reuses_tracking_url() -> Result<()> {
    let files = Files::new()?;
    let graph_file = files.write("graph.json", &graph().to_string())?;
    let am = files.write("am", "native-am")?;
    let tm = files.write("tm", "native-worker")?;
    let staging = files.0.to_str().unwrap();
    for app in [false, true] {
        let target = if app {
            "yarn-application"
        } else {
            "yarn-session"
        };
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let id = if app {
            "application_123_0002"
        } else {
            "application_123_0001"
        };
        let tracking = format!("{endpoint}/tracking/{id}");
        let mut args = vec![
            target,
            "--rm-endpoint",
            &endpoint,
            "--am-binary",
            &am,
            "--tm-binary",
            &tm,
            "--staging-dir",
            staging,
            "--queue",
            "compute",
            "--application-name",
            "batch",
            "-yjm",
            "2g",
            "-ytm",
            "3g",
            "-ys",
            "4",
            "-Dyarn.delegation-token=private-token",
            "--output=json",
        ];
        if app {
            args.extend(["--job-graph", &graph_file, "--from-savepoint", "/new"]);
        }
        let serve = async {
            for (expected, response) in [
                (
                    "GET /ws/v1/cluster/scheduler".to_owned(),
                    json!({"scheduler":{"schedulerInfo":{
                    "queueName":"compute","capacity":{"memory":65536,"vCores":64}}}}),
                ),
                (
                    "POST /ws/v1/cluster/apps/new-application".into(),
                    json!({"application-id":id}),
                ),
                ("POST /ws/v1/cluster/apps".into(), json!({})),
                (
                    format!("GET /ws/v1/cluster/apps/{id}"),
                    json!({"app":{"id":id,"name":"batch",
                    "queue":"compute","state":"RUNNING","trackingUrl":tracking}}),
                ),
            ] {
                let (socket, line, body) =
                    request(&listener, "X-Hadoop-Delegation-Token: private-token").await?;
                assert_eq!(line, format!("{expected}?delegation=private-token"));
                if expected == "POST /ws/v1/cluster/apps" {
                    assert_eq!(body["application-id"], id);
                    assert_eq!(body["queue"], "compute");
                    assert_eq!(body["resource"]["memory"], 2048);
                    let launch = &body["am-container-spec"];
                    let command = launch["commands"]["command"].as_str().unwrap();
                    assert!(command.starts_with("./flink-jobmanager --serve"));
                    assert!(!command.contains("java") && !command.contains("org.apache.flink"));
                    assert!(launch["credentials"]["secrets"]["entry"][0]["value"].is_string());
                    assert!(!launch["environment"].to_string().contains("private-token"));
                    assert_eq!(
                        launch["local-resources"]["entry"].as_array().unwrap().len(),
                        if app { 4 } else { 3 }
                    );
                }
                respond(socket, response).await?;
            }
            Ok::<_, crate::FlinkError>(())
        };
        let (result, output) = tokio::join!(serve, run_cli(args));
        result?;
        let result = deployed(output);
        assert_eq!(result["cluster_id"], id);
        assert_eq!(result["application_id"], id);
        assert_eq!(result["rest_endpoint"], tracking);
        let dir = files.0.join(".flink").join(id);
        assert_eq!(fs::read(dir.join("flink-jobmanager"))?, b"native-am");
        assert_eq!(fs::read(dir.join("flink-taskmanager"))?, b"native-worker");
        let config = fs::read_to_string(dir.join("config.yaml"))?;
        assert!(!config.contains("private-token"));
        let config: Value = serde_json::from_str(&config).unwrap();
        assert_eq!(config["execution.target"], target);
        assert_eq!(config["yarn.rm.endpoints"], endpoint);
        assert_eq!(config["yarn.application.id"], id);
        assert_eq!(config["taskmanager.numberOfTaskSlots"], 4);
        assert_eq!(config["taskmanager.memory.process.size"], "3072m");
        assert_eq!(dir.join("jobgraph").exists(), app);
        if app {
            let staged: Value = serde_json::from_slice(&fs::read(dir.join("jobgraph"))?).unwrap();
            assert_eq!(staged["restore_savepoint_path"], "/new");
            assert!(staged.get("from_savepoint").is_none());
            assert_eq!(staged["vertices"], graph()["vertices"]);
        } else {
            let jid = JobID::new();
            let serve = async {
                let (socket, line, body) = request(&listener, "").await?;
                assert_eq!(line, format!("POST /tracking/{id}/v1/jobs"));
                assert_eq!(body, graph());
                respond(socket, json!({"job_id":jid,"status":"RUNNING"})).await?;
                finish_job(&listener, &format!("/tracking/{id}"), jid).await
            };
            let (result, output) = tokio::join!(
                serve,
                run_cli([
                    "run",
                    "--job-graph",
                    &graph_file,
                    "--rest-endpoint",
                    result["rest_endpoint"].as_str().unwrap()
                ])
            );
            result?;
            assert_eq!(output.exit_code, 0, "{output:?}");
            assert!(output.stdout.contains(&jid.to_string()));
            assert!(output.stdout.contains("FINISHED"));
        }
    }
    Ok(())
}

#[tokio::test]
async fn kubeconfig_cli_creates_native_manifests_and_mounts_the_validated_graph() -> Result<()> {
    let files = Files::new()?;
    let graph_file = files.write("graph.json", &graph().to_string())?;
    for app in [false, true] {
        let target = if app {
            "kubernetes-application"
        } else {
            "kubernetes-session"
        };
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let config = files.write("kubeconfig", &json!({
            "current-context":"ctx","contexts":[{"name":"ctx","context":{"cluster":"k","user":"u"}}],
            "users":[{"name":"u","user":{"token":"private-token"}}],
            "clusters":[{"name":"k","cluster":{"server":format!("http://{}",listener.local_addr()?)}}]
        }).to_string())?;
        let mut args = vec![
            target,
            "--kubeconfig",
            &config,
            "--namespace",
            "analytics",
            "--cluster-id",
            "totals",
            "--image",
            "registry/flink-native:2",
            "--service-account",
            "runner",
            "--rest-service-exposed-type",
            "NodePort",
            "--taskmanager-slots",
            "3",
            "--jobmanager-memory",
            "2g",
            "--output",
            "json",
        ];
        if app {
            args.extend(["--job-graph", &graph_file, "--from-savepoint", "/restored"]);
        }
        let serve = async {
            let mut resources = BTreeMap::new();
            for _ in 0..8 {
                let (socket, line, mut body) =
                    request(&listener, "Authorization: Bearer private-token").await?;
                let (method, path) = line.split_once(' ').unwrap();
                assert!(path.contains("/namespaces/analytics/"));
                if method == "POST" {
                    body["metadata"]["uid"] = json!(format!("uid-{}", resources.len()));
                    body["metadata"]["resourceVersion"] = json!("1");
                    let key = format!("{path}/{}", body["metadata"]["name"].as_str().unwrap());
                    assert!(resources.insert(key, body.clone()).is_none());
                } else {
                    assert_eq!(method, "GET");
                    body = resources[path].clone();
                }
                respond(socket, body).await?;
            }
            Ok::<_, crate::FlinkError>(resources)
        };
        let (resources, output) = tokio::join!(serve, run_cli(args));
        let result = deployed(output);
        assert_eq!(result["cluster_id"], "totals");
        assert_eq!(result["rest_endpoint"], "http://totals-rest.analytics:8081");
        let resources = resources?;
        assert_eq!(resources.len(), 4);
        let deployment = &resources["/apis/apps/v1/namespaces/analytics/deployments/totals"];
        let pod = &deployment["spec"]["template"]["spec"];
        assert_eq!(pod["serviceAccountName"], "runner");
        let container = &pod["containers"][0];
        assert_eq!(container["image"], "registry/flink-native:2");
        assert_eq!(container["resources"]["limits"]["memory"], "2048Mi");
        assert_eq!(
            container["command"],
            json!(["/opt/flink/bin/flink-container"])
        );
        assert_eq!(
            container["args"][1],
            if app { "application" } else { "session" }
        );
        let rest = &resources["/api/v1/namespaces/analytics/services/totals-rest"];
        assert_eq!(rest["spec"]["type"], "NodePort");
        assert_eq!(
            rest["metadata"]["ownerReferences"][0]["uid"],
            deployment["metadata"]["uid"]
        );
        let map = &resources["/api/v1/namespaces/analytics/configmaps/flink-config-totals"]["data"];
        assert!(map["config.yaml"].as_str().unwrap().contains(target));
        assert_eq!(map.get("jobgraph.json").is_some(), app);
        if app {
            let staged: Value =
                serde_json::from_str(map["jobgraph.json"].as_str().unwrap()).unwrap();
            assert_eq!(staged["restore_savepoint_path"], "/restored");
            assert_eq!(staged["edges"], graph()["edges"]);
            assert_eq!(container["volumeMounts"][1]["subPath"], "jobgraph.json");
            assert_eq!(container["volumeMounts"][1]["readOnly"], true);
            assert!(container["args"]
                .as_array()
                .unwrap()
                .contains(&container["volumeMounts"][1]["mountPath"]));
        }
    }
    Ok(())
}

#[tokio::test]
async fn invalid_graphs_and_missing_parameters_never_create_resources() -> Result<()> {
    let files = Files::new()?;
    let yarn = Arc::new(MockYarnClient::new());
    let kube = Arc::new(InMemoryKubernetesClient::new());
    let deployer = RealClusterDeployer {
        yarn: YarnClusterDeployer::with_client(yarn.clone())
            .with_distribution(NativeBinaryDistribution::from_bytes(b"am", b"tm")),
        kubernetes: KubernetesClusterDeployer::with_client(kube.clone()),
    };
    for target in ["yarn-application", "kubernetes-application"] {
        assert_eq!(
            run_cli_with_deployer([target], &deployer).await.exit_code,
            2
        );
        let mut bad = graph();
        bad["vertices"][1]["values"] = json!([3]);
        for data in ["broken".into(), "{}".into(), bad.to_string()] {
            let path = files.write("bad", &data)?;
            let output = run_cli_with_deployer([target, "--job-graph", &path], &deployer).await;
            assert_eq!(output.exit_code, 1, "{output:?}");
            assert!(output.stderr.contains("JobGraph"), "{output:?}");
        }
    }
    assert!(yarn.list_applications().await?.is_empty());
    assert!(kube.list_deployments("default")?.is_empty());
    yarn.fail_next_submission("submission rejected")?;
    let output = run_cli_with_deployer(
        ["yarn-session", "--staging-dir", files.0.to_str().unwrap()],
        &deployer,
    )
    .await;
    assert!(output.stderr.contains("submission rejected"), "{output:?}");
    assert_eq!(fs::read_dir(files.0.join(".flink"))?.count(), 0);
    Ok(())
}

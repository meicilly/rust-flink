use super::support::{graph, Cluster, Files};
use flink_clients::{
    cli::run_cli_with_deployer, ClusterDeployer, ClusterDeploymentDescriptor,
    ClusterDeploymentPlan, DeploymentResult, DeploymentTarget, JobStatus,
    KubernetesClusterDeployer, RealClusterDeployer, YarnClusterDeployer,
};
use flink_core::JobID;
use flink_kubernetes::{FlinkKubeClient, InMemoryKubernetesClient};
use flink_yarn::{MockYarnClient, NativeBinaryDistribution, YarnClient};
use rh_common_error::Result;
use serde_json::{json, Value};
use std::{
    fs,
    sync::{Arc, Mutex},
};

#[tokio::test]
async fn sessions_post_once_and_applications_stage_the_bound_graph() -> Result<()> {
    for target in [
        DeploymentTarget::YarnSession,
        DeploymentTarget::YarnApplication,
        DeploymentTarget::KubernetesSession,
        DeploymentTarget::KubernetesApplication,
    ] {
        for detached in [false, true] {
            let files = Files::new()?;
            let yarn = Arc::new(MockYarnClient::new());
            let kube = Arc::new(InMemoryKubernetesClient::new());
            let deployer = RealClusterDeployer {
                yarn: YarnClusterDeployer::with_client(yarn.clone())
                    .with_distribution(NativeBinaryDistribution::from_bytes(b"am", b"tm")),
                kubernetes: KubernetesClusterDeployer::with_client(kube.clone()),
            };
            let cluster = Cluster::new(JobStatus::Finished).await?;
            let address = cluster.address.clone();
            let mut doc = graph();
            if !detached {
                doc["job_id"] = json!(cluster.id);
            }
            if target.is_application() {
                cluster.bind_application().await?;
            }
            let path = files.write(
                "app.json",
                &json!({"job_graph":doc,"config":{
                    "user.setting":"original","taskmanager.numberOfTaskSlots":4
                }}),
            )?;
            let mut args = vec![
                "run",
                "-t",
                target.as_str(),
                "--job-graph",
                &path,
                "--parallelism=4",
                "--fromSavepoint=/state",
                "--allowNonRestoredState",
                "-Duser.setting=old",
                "-D",
                "user.setting=final",
                "-Dservice.password=private-token",
                "-Dclient.poll-interval-ms=1",
                "-Dclient.timeout-ms=2000",
                "-m",
                &address,
            ];
            if target.is_yarn() {
                args.extend(["--staging-dir", files.0.to_str().unwrap()]);
            } else {
                args.extend(["--cluster-id", "metrics", "-Dkubernetes.namespace=team"]);
            }
            if detached {
                args.push("--detached");
            }
            let (output, captured) = cluster
                .drive(run_cli_with_deployer(args, &deployer))
                .await?;
            assert_eq!(output.exit_code, 0, "{target} {output:?}");
            assert_eq!(output.stdout.contains("FINISHED"), !detached);
            assert!(!output.stdout.contains("private-token"));
            let app = target.is_application();
            let staged = if target.is_yarn() {
                let reports = yarn.list_applications().await?;
                assert_eq!(reports.len(), 1);
                let id = reports[0].application_id.to_string();
                assert!(output.stdout.contains(&id));
                let dir = files.0.join(".flink").join(id);
                let config: Value =
                    serde_json::from_slice(&fs::read(dir.join("config.yaml"))?).unwrap();
                assert_eq!(config["user.setting"], "final");
                assert_eq!(config["parallelism.default"], 4);
                assert_eq!(config["execution.attached"], (!detached).to_string());
                assert_eq!(config["taskmanager.numberOfTaskSlots"], 4);
                assert!(!config.to_string().contains("private-token"));
                assert_eq!(dir.join("jobgraph").exists(), app);
                if app {
                    assert_eq!(config["execution.state-recovery.path"], "/state");
                    assert_eq!(
                        config["execution.state-recovery.ignore-unclaimed-state"],
                        "true"
                    );
                    Some(serde_json::from_slice::<Value>(&fs::read(dir.join("jobgraph"))?).unwrap())
                } else {
                    assert!(config.get("execution.state-recovery.path").is_none());
                    None
                }
            } else {
                assert!(output.stdout.contains("metrics"));
                let map = kube
                    .get_config_map("team", "flink-config-metrics")?
                    .unwrap();
                let config = &map.spec.data["config.yaml"];
                assert!(config.contains("user.setting: \"final\""));
                assert!(config.contains(&format!("execution.attached: \"{}\"", !detached)));
                assert!(config.contains("taskmanager.numberOfTaskSlots: 4"));
                assert!(!config.contains("private-token"));
                let deployment = kube.get_deployment("team", "metrics")?.unwrap();
                let container = &deployment.spec.template.spec.containers[0];
                assert!(container.args.contains(&"-Duser.setting=final".into()));
                assert!(!container.args.join(" ").contains("private-token"));
                assert_eq!(map.spec.data.contains_key("jobgraph.json"), app);
                if app {
                    assert!(config.contains("execution.state-recovery.path: \"/state\""));
                    assert!(config
                        .contains("execution.state-recovery.ignore-unclaimed-state: \"true\""));
                    Some(serde_json::from_str(&map.spec.data["jobgraph.json"]).unwrap())
                } else {
                    assert!(!config.contains("execution.state-recovery.path"));
                    None
                }
            };
            let submitted = if let Some(staged) = staged {
                assert!(captured.graph.is_null());
                assert!(output.stdout.contains(staged["job_id"].as_str().unwrap()));
                if detached {
                    assert!(captured.requests.is_empty());
                }
                staged
            } else {
                assert_eq!(captured.configuration["user.setting"], "final");
                if detached {
                    assert_eq!(captured.requests, ["GET /v1/overview", "POST /v1/jobs"]);
                }
                captured.graph
            };
            assert_eq!(submitted["parallelism"], 4);
            assert_eq!(submitted["vertices"][0]["parallelism"], 4);
            assert_eq!(submitted["vertices"][1]["parallelism"], 1);
            assert_eq!(submitted["restore_savepoint_path"], "/state");
            assert_eq!(submitted["allow_non_restored_state"], true);
            assert_eq!(submitted["edges"], graph()["edges"]);
        }
    }
    Ok(())
}

#[derive(Default)]
struct Recording(Mutex<Vec<ClusterDeploymentPlan>>);

impl ClusterDeployer for Recording {
    async fn deploy(&self, plan: &ClusterDeploymentPlan) -> Result<DeploymentResult> {
        self.0.lock().unwrap().push(plan.clone());
        Ok(DeploymentResult::Deployed {
            cluster_id: "cluster".into(),
            rest_endpoint: "http://cluster.test:8081".into(),
        })
    }
}

#[tokio::test]
async fn dynamic_target_and_restore_options_reach_the_legacy_deployer_contract() -> Result<()> {
    let files = Files::new()?;
    let path = files.write("graph.json", &graph())?;
    let deployer = Recording::default();
    let out = run_cli_with_deployer(
        [
            "run",
            &path,
            "-Dexecution.target=yarn-application",
            "-Dparallelism.default=4",
            "-Dexecution.state-recovery.path=/old",
            "-s",
            "/new",
            "-n",
            "-d",
            "-Dyarn.application.queue=streaming",
        ],
        &deployer,
    )
    .await;
    assert_eq!(out.exit_code, 0, "{out:?}");
    let plans = deployer.0.lock().unwrap();
    assert_eq!(plans.len(), 1);
    let plan = &plans[0];
    assert!(plan.detached);
    assert_eq!(
        plan.configuration["execution.state-recovery.ignore-unclaimed-state"],
        "true"
    );
    let id = plan.configuration["job.id"].parse::<JobID>().unwrap();
    assert!(out.stdout.contains(&id.to_string()));
    let ClusterDeploymentDescriptor::YarnApplication(spec) = &plan.descriptor else {
        panic!("wrong target")
    };
    assert_eq!(spec.cluster.queue, "streaming");
    assert_eq!(spec.cluster.resources.parallelism, Some(4));
    assert_eq!(spec.application.from_savepoint.as_deref(), Some("/new"));
    assert_eq!(spec.application.job_graph, path);
    Ok(())
}

use super::{run_cli, start};
use crate::{
    cli::{parse_deployment, run_cli_with_deployer, OutputFormat},
    ClusterDeployer, ClusterDeploymentDescriptor, ClusterDeploymentPlan, DeploymentResult,
    DeploymentTarget, RestServiceExposedType,
};
use rh_common_error::Result;
use serde_json::Value;
use std::sync::Mutex;

const TARGETS: [DeploymentTarget; 4] = [
    DeploymentTarget::YarnSession,
    DeploymentTarget::YarnApplication,
    DeploymentTarget::KubernetesSession,
    DeploymentTarget::KubernetesApplication,
];

#[tokio::test]
async fn each_target_has_help_a_human_plan_and_a_round_trippable_json_contract() -> Result<()> {
    for target in TARGETS {
        let name = target.as_str();
        assert_eq!(name.parse::<DeploymentTarget>()?, target);
        let help = run_cli([name, "--help"]).await;
        assert_eq!(help.exit_code, 0);
        for flag in [
            name,
            "--dry-run",
            "--output",
            "--taskmanager-slots",
            if target.is_yarn() {
                "--queue"
            } else {
                "--namespace"
            },
        ] {
            assert!(help.stdout.contains(flag), "{help:?}");
        }
        assert_eq!(help.stdout.contains("--job-graph"), target.is_application());
        let mut args = vec![
            name,
            "-d",
            "--dry-run",
            "--jobmanager-memory",
            "2GiB",
            "--taskmanager-memory=1536m",
            "--taskmanager-slots",
            "4",
        ];
        if target.is_application() {
            args.extend([
                "--job-graph",
                "hdfs:///staging/job.json",
                "--from-savepoint",
                "hdfs:///sp/1",
            ]);
        }
        if target.is_yarn() {
            args.extend([
                "-qu",
                "compute",
                "-ynm",
                "My job",
                "--staging-dir",
                "hdfs:///staging",
                "--rm-endpoint",
                "rm:8032",
            ]);
        } else {
            args.extend([
                "--namespace",
                "flink-prod",
                "--cluster-id",
                "analytics-2",
                "--image",
                "local:5000/flink:2",
                "--service-account",
                "sa.flink",
                "--kubeconfig",
                "/config/kube",
                "--rest-service-exposed-type",
                "LoadBalancer",
            ]);
        }
        let human = run_cli(args.clone()).await;
        assert_eq!(human.exit_code, 0, "{human:?}");
        assert!(human.stdout.contains("Dry run"));
        assert!(human.stdout.contains(name));
        assert!(human.stdout.contains("2048"));
        args.extend(["--output", "json"]);
        let output = run_cli(args).await;
        assert_eq!(output.exit_code, 0, "{output:?}");
        assert!(output.stderr.is_empty());
        let value: Value = serde_json::from_str(&output.stdout).unwrap();
        assert_eq!(value["target"], name);
        assert_eq!(value["result"]["status"], "validated");
        assert_eq!(value["spec"]["jobmanager_memory_mb"], 2048);
        assert_eq!(value["spec"]["taskmanager_memory_mb"], 1536);
        assert_eq!(value["spec"]["taskmanager_slots"], 4);
        if target.is_application() {
            assert_eq!(value["spec"]["job_graph"], "hdfs:///staging/job.json");
            assert_eq!(value["spec"]["from_savepoint"], "hdfs:///sp/1");
        } else {
            assert!(value["spec"].get("job_graph").is_none());
        }
        let plan: ClusterDeploymentPlan = serde_json::from_value(value).unwrap();
        plan.validate()?;
        assert_eq!(plan.target(), target);
        assert!(plan.detached);
        match plan.descriptor {
            ClusterDeploymentDescriptor::YarnSession(s) => assert_eq!(s.queue, "compute"),
            ClusterDeploymentDescriptor::YarnApplication(s) => {
                assert_eq!(s.cluster.application_name, "My job")
            }
            ClusterDeploymentDescriptor::KubernetesSession(s) => assert_eq!(
                s.rest_service_exposed_type,
                RestServiceExposedType::LoadBalancer
            ),
            ClusterDeploymentDescriptor::KubernetesApplication(s) => {
                assert_eq!(s.cluster.namespace, "flink-prod")
            }
        }
    }
    Ok(())
}

#[test]
fn dynamic_properties_override_typed_fields_and_keep_unknown_settings() -> Result<()> {
    let parsed = parse_deployment(
        DeploymentTarget::YarnSession,
        [
            "-D",
            "taskmanager.numberOfTaskSlots=8",
            "-ys",
            "2",
            "-yjm",
            "1024",
            "-ytm",
            "3g",
            "--queue",
            "work",
            "-Dyarn.application.queue=other",
            "--config",
            "yarn.application.queue=final",
            "--config=jobmanager.memory.process.size=2g",
            "-Dcustom.path=a=b",
            "-Dparallelism.default=5",
            "--output=json",
        ],
    )?;
    assert_eq!(parsed.output, OutputFormat::Json);
    assert_eq!(parsed.plan.configuration["custom.path"], "a=b");
    let ClusterDeploymentDescriptor::YarnSession(spec) = parsed.plan.descriptor else {
        panic!("wrong descriptor")
    };
    assert_eq!(spec.queue, "final");
    assert_eq!(spec.resources.taskmanager_slots, 8);
    assert_eq!(spec.resources.jobmanager_memory_mb, 2048);
    assert_eq!(spec.resources.taskmanager_memory_mb, 3072);
    assert_eq!(spec.resources.parallelism, Some(5));
    let parsed = parse_deployment(
        DeploymentTarget::KubernetesSession,
        ["--namespace", "old", "-Dkubernetes.namespace=overridden"],
    )?;
    let ClusterDeploymentDescriptor::KubernetesSession(spec) = parsed.plan.descriptor else {
        panic!("wrong descriptor")
    };
    assert_eq!(spec.namespace, "overridden");
    Ok(())
}

#[tokio::test]
async fn invalid_options_are_usage_errors_before_deployment() {
    for args in [
        vec!["yarn-application"],
        vec![
            "yarn-application",
            "-Dapplication.job-graph-file=implicit.json",
        ],
        vec!["kubernetes-application", "--cluster-id", "app"],
        vec!["yarn-application", "--job-graph", " "],
        vec!["yarn-session", "--job-graph", "file"],
        vec!["kubernetes-session", "--from-savepoint", "path"],
        vec!["yarn-session", "--jobmanager-memory", "0g"],
        vec!["yarn-session", "--taskmanager-memory", "200mibx"],
        vec!["yarn-session", "-ytm", "4294967295g"],
        vec!["yarn-session", "-ys", "0"],
        vec!["yarn-session", "-p", "-1"],
        vec!["kubernetes-session", "-Dparallelism.default=32769"],
        vec!["kubernetes-session", "--namespace", "Bad_Name"],
        vec!["kubernetes-session", "--cluster-id", "3name"],
        vec!["kubernetes-session", "--service-account", "bad..name"],
        vec!["kubernetes-session", "--rest-service-exposed-type", "bad"],
        vec!["kubernetes-session", "--image", "has space"],
        vec!["kubernetes-session", "--queue", "q"],
        vec!["yarn-session", "--image", "abc"],
        vec!["yarn-session", "--config", "missing"],
        vec!["yarn-session", "-D=bad"],
        vec!["yarn-session", "-Dexecution.target=kubernetes-session"],
        vec!["yarn-session", "--rm-endpoint", "no-port"],
        vec!["yarn-session", "--rest-endpoint", "host:0"],
        vec!["yarn-session", "--output", "csv"],
        vec!["yarn-session", "--queue", "first", "-qu", "second"],
        vec!["yarn-session", "-d", "--detached"],
        vec!["yarn-session", "--dry-run=false"],
        vec!["run"],
        vec!["run", "--job-graph", "--from-savepoint"],
    ] {
        let output = run_cli(args.clone()).await;
        assert_eq!(output.exit_code, 2, "{args:?}: {output:?}");
        assert!(output.stdout.is_empty());
        assert!(output.stderr.contains("Usage: flink"));
    }
}

#[derive(Default)]
struct RecordingDeployer(Mutex<Vec<ClusterDeploymentPlan>>);
impl ClusterDeployer for RecordingDeployer {
    async fn deploy(&self, plan: &ClusterDeploymentPlan) -> Result<DeploymentResult> {
        self.0.lock().unwrap().push(plan.clone());
        Ok(DeploymentResult::Deployed {
            cluster_id: "recorded".into(),
            rest_endpoint: "localhost:8181".into(),
        })
    }
}

#[tokio::test]
async fn supplied_deployer_receives_only_valid_live_commands() {
    let deployer = RecordingDeployer::default();
    let args = ["yarn-application", "--job-graph", "staged.json", "-ys", "3"];
    let output = run_cli_with_deployer(args, &deployer).await;
    assert_eq!(output.exit_code, 0);
    assert!(output.stdout.contains("recorded"));
    let output = run_cli_with_deployer(
        args.into_iter()
            .chain(["--dry-run", "--rest-endpoint", "localhost:1"]),
        &deployer,
    )
    .await;
    assert_eq!(output.exit_code, 0);
    assert!(output.stdout.contains("Dry run"));
    assert_eq!(
        run_cli_with_deployer(["yarn-application"], &deployer)
            .await
            .exit_code,
        2
    );
    let calls = deployer.0.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].target(), DeploymentTarget::YarnApplication);
}

#[tokio::test]
async fn optional_rest_probe_reads_the_existing_monitor_without_submitting() -> Result<()> {
    let (server, _, _) = start().await?;
    let output = run_cli([
        "kubernetes-session",
        "--rest-endpoint",
        &server.local_addr().to_string(),
        "--output",
        "json",
    ])
    .await;
    assert_eq!(output.exit_code, 0, "{output:?}");
    let doc: Value = serde_json::from_str(&output.stdout).unwrap();
    assert_eq!(doc["rest_verified"], true);
    server.shutdown().await
}

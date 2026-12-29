use crate::deployment::*;
use crate::RestClusterClient;
use flink_core::JobID;
use rh_common_error::{ErrorCode, Result, RhError};
use serde_json::Value;
use std::{collections::BTreeMap, fmt::Write};

const JM: &str = "jobmanager.memory.process.size";
const TM: &str = "taskmanager.memory.process.size";
const SLOTS: &str = "taskmanager.numberOfTaskSlots";
pub(super) const PARALLELISM: &str = "parallelism.default";
const QUEUE: &str = "yarn.application.queue";
const NAME: &str = "yarn.application.name";
const STAGING: &str = "yarn.staging-directory";
const RM: &str = "yarn.resourcemanager.address";
const CLUSTER_ID: &str = "kubernetes.cluster-id";
const NAMESPACE: &str = "kubernetes.namespace";
const IMAGE: &str = "kubernetes.container.image.ref";
const SERVICE_ACCOUNT: &str = "kubernetes.service-account";
const KUBECONFIG: &str = "kubernetes.config.file";
const EXPOSED: &str = "kubernetes.rest-service.exposed.type";
pub(super) const GRAPH: &str = "application.job-graph-file";
pub(super) const SAVEPOINT: &str = "execution.state-recovery.path";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputFormat {
    Text,
    Json,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeploymentCommand {
    pub plan: ClusterDeploymentPlan,
    pub dry_run: bool,
    pub output: OutputFormat,
}

pub(super) fn help(target: DeploymentTarget) -> String {
    let provider = if target.is_yarn() {
        "  -qu, --queue <name>                 YARN queue (default: default)
  -ynm, --application-name <name>    Name displayed by the ResourceManager
  --staging-dir <path>               Parent directory for staged resources
  --rm-endpoint <host:port|url>      YARN ResourceManager
  --am-binary <path>                 Native flink-yarn-am (default: next to flink)
  --tm-binary <path>                 Native flink-taskmanager (default: next to flink)
  Set FLINK_YARN_DELEGATION_TOKEN or FLINK_YARN_SPNEGO_TOKEN for authentication.
  -yjm, -ytm, -ys                    YARN aliases for JM/TM memory and slots"
    } else {
        "  --cluster-id <id>                  DNS label, at most 45 characters (default: generated)
  --namespace <name>                 Kubernetes namespace (default: default)
  --image <reference>                Container image (default: flink:2.0.0)
  --service-account <name>           Pod service account (default: default)
  --kubeconfig <file>                Kubernetes client configuration
  --rest-service-exposed-type <type> ClusterIP, HeadlessClusterIP, NodePort or LoadBalancer"
    };
    let application = if target.is_application() {
        " --job-graph <path> [--from-savepoint <path>]"
    } else {
        ""
    };
    format!(
        "Usage: flink {target}{application} [options]\n\n{provider}
  --jobmanager-memory <size>         Process memory in MiB, e.g. 1024m or 2g
  --taskmanager-memory <size>        Process memory in MiB
  --taskmanager-slots <n>            Positive slot count per worker
  -p, --parallelism <n>              Default parallelism (1..32768)
  -D, --config <key=value>           Override a setting (repeatable, last value wins)
  -d, --detached                     Request detached deployment
  --rest-endpoint <host:port|url>    Check an existing cluster's overview
  --dry-run                          Validate offline without invoking a provider
  --output <text|json>               Print the deployment plan (default: text)
  -h, --help                         Show this help
Session commands with only --rest-endpoint check an existing cluster.\n"
    )
}

fn memory(raw: &str, option: &str) -> Result<u32> {
    let bad = || invalid(format!("invalid {option} '{raw}', expected MiB or GiB"));
    let split = raw.find(|c: char| !c.is_ascii_digit()).unwrap_or(raw.len());
    let (number, suffix) = raw.split_at(split);
    let factor = match suffix.trim().to_ascii_lowercase().as_str() {
        "" | "m" | "mb" | "mib" => 1,
        "g" | "gb" | "gib" => 1024,
        _ => return Err(bad()),
    };
    number
        .parse::<u32>()
        .ok()
        .and_then(|n| n.checked_mul(factor))
        .ok_or_else(bad)
}

pub(super) fn key(target: DeploymentTarget, flag: &str) -> Result<&'static str> {
    let yarn = target.is_yarn();
    Ok(match flag {
        "--jobmanager-memory" => JM,
        "--taskmanager-memory" => TM,
        "--taskmanager-slots" => SLOTS,
        "-p" | "--parallelism" => PARALLELISM,
        "-yjm" if yarn => JM,
        "-ytm" if yarn => TM,
        "-ys" if yarn => SLOTS,
        "--queue" | "-qu" if yarn => QUEUE,
        "--application-name" | "-ynm" if yarn => NAME,
        "--staging-dir" if yarn => STAGING,
        "--rm-endpoint" if yarn => RM,
        "--am-binary" if yarn => "yarn.application.binary",
        "--tm-binary" if yarn => "yarn.taskmanager.binary",
        "--cluster-id" if !yarn => CLUSTER_ID,
        "--namespace" if !yarn => NAMESPACE,
        "--image" if !yarn => IMAGE,
        "--service-account" if !yarn => SERVICE_ACCOUNT,
        "--kubeconfig" if !yarn => KUBECONFIG,
        "--rest-service-exposed-type" if !yarn => EXPOSED,
        "--job-graph" if target.is_application() => GRAPH,
        "--from-savepoint" if target.is_application() => SAVEPOINT,
        "--output" => "output",
        "--rest-endpoint" | "-m" | "--jobmanager" => "rest-endpoint",
        _ => {
            return Err(invalid(format!(
                "unknown or inapplicable option '{flag}' for {target}"
            )))
        }
    })
}

/// Inspect an option without consuming what may be the next program argument.
pub(super) fn split_option(arg: &str) -> (&str, Option<&str>) {
    if let Some(value) = arg.strip_prefix("-D").filter(|s| !s.is_empty()) {
        ("-D", Some(value))
    } else {
        arg.split_once('=')
            .map_or((arg, None), |(k, v)| (k, Some(v)))
    }
}

/// Read the inline or following value of a recognized CLI option.
pub(super) fn option_value(
    flag: &str,
    inline: Option<&str>,
    args: &mut impl Iterator<Item = String>,
) -> Result<String> {
    inline
        .map(str::to_owned)
        .or_else(|| args.next().filter(|v| !v.starts_with('-')))
        .filter(|v| !v.trim().is_empty() && !v.contains(char::is_control))
        .ok_or_else(|| invalid(format!("missing or empty value for {flag}")))
}

pub(super) fn property(flag: &str, value: &str) -> Result<(String, String)> {
    let (k, v) = value
        .split_once('=')
        .filter(|(k, v)| !k.is_empty() && !v.trim().is_empty() && !k.contains(char::is_whitespace))
        .ok_or_else(|| invalid(format!("{flag} expects key=value")))?;
    Ok((k.to_owned(), v.to_owned()))
}

/// Arguments follow the target name. Dynamic configuration overrides named
/// options regardless of their relative position on the command line.
pub fn parse_deployment(
    target: DeploymentTarget,
    args: impl IntoIterator<Item = impl Into<String>>,
) -> Result<DeploymentCommand> {
    let mut args = args.into_iter().map(Into::into);
    let mut options = BTreeMap::new();
    let mut configuration = BTreeMap::new();
    let mut detached = false;
    let mut dry_run = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-d" | "--detached" if !detached => {
                detached = true;
                continue;
            }
            "--dry-run" if !dry_run => {
                dry_run = true;
                continue;
            }
            _ => {}
        }
        let (flag, inline) = split_option(&arg);
        let value = option_value(flag, inline, &mut args)?;
        if matches!(flag, "-D" | "--config") {
            let (k, v) = property(flag, &value)?;
            configuration.insert(k, v);
        } else if options.insert(key(target, flag)?, value).is_some() {
            return Err(invalid(format!("repeated option {flag}")));
        }
    }
    let output = match options.remove("output").as_deref() {
        None | Some("text") => OutputFormat::Text,
        Some("json") => OutputFormat::Json,
        _ => return Err(invalid("--output must be text or json")),
    };
    if !target.is_application()
        && (configuration.contains_key(GRAPH) || configuration.contains_key(SAVEPOINT))
    {
        return Err(invalid(
            "job graphs and savepoints require an application target",
        ));
    }
    let plan = build_plan(target, options, configuration, detached)?;
    Ok(DeploymentCommand {
        plan,
        dry_run,
        output,
    })
}

pub(super) fn build_plan(
    target: DeploymentTarget,
    mut options: BTreeMap<&'static str, String>,
    mut configuration: BTreeMap<String, String>,
    detached: bool,
) -> Result<ClusterDeploymentPlan> {
    let rest_endpoint = options.remove("rest-endpoint");
    for key in ["yarn.application.binary", "yarn.taskmanager.binary"] {
        if let Some(path) = options.remove(key) {
            configuration.entry(key.into()).or_insert(path);
        }
    }
    let get = |k: &str| {
        configuration
            .get(k)
            .or_else(|| options.get(k))
            .map(String::as_str)
    };
    let resources = ClusterResources {
        jobmanager_memory_mb: memory(
            get(JM).unwrap_or(if target.is_yarn() { "1024" } else { "1600" }),
            "--jobmanager-memory",
        )?,
        taskmanager_memory_mb: memory(get(TM).unwrap_or("1728"), "--taskmanager-memory")?,
        taskmanager_slots: get(SLOTS)
            .unwrap_or("1")
            .parse()
            .map_err(|_| invalid("invalid --taskmanager-slots"))?,
        parallelism: get(PARALLELISM)
            .map(|p| p.parse().map_err(|_| invalid("invalid --parallelism")))
            .transpose()?,
    };
    let application = || -> Result<ApplicationConfiguration> {
        let path = options
            .get(GRAPH)
            .ok_or_else(|| invalid(format!("{target} requires --job-graph <path>")))?;
        Ok(ApplicationConfiguration {
            job_graph: configuration.get(GRAPH).unwrap_or(path).clone(),
            from_savepoint: get(SAVEPOINT).map(str::to_owned),
        })
    };
    let descriptor = if target.is_yarn() {
        let cluster = YarnSessionDeploymentSpec {
            queue: get(QUEUE).unwrap_or("default").into(),
            application_name: get(NAME)
                .unwrap_or(if target.is_application() {
                    "Flink Application Cluster"
                } else {
                    "Flink Session Cluster"
                })
                .into(),
            staging_dir: get(STAGING).map(str::to_owned),
            rm_endpoint: get(RM).map(str::to_owned),
            resources,
        };
        if target.is_application() {
            ClusterDeploymentDescriptor::YarnApplication(YarnApplicationDeploymentSpec {
                cluster,
                application: application()?,
            })
        } else {
            ClusterDeploymentDescriptor::YarnSession(cluster)
        }
    } else {
        let cluster = KubernetesSessionDeploymentSpec {
            cluster_id: get(CLUSTER_ID)
                .map(str::to_owned)
                .unwrap_or_else(|| format!("flink-{}", JobID::new())),
            namespace: get(NAMESPACE).unwrap_or("default").into(),
            image: get(IMAGE).unwrap_or("flink:2.0.0").into(),
            service_account: get(SERVICE_ACCOUNT).unwrap_or("default").into(),
            kubeconfig: get(KUBECONFIG).map(Into::into),
            rest_service_exposed_type: match get(EXPOSED).unwrap_or("ClusterIP") {
                "ClusterIP" => RestServiceExposedType::ClusterIP,
                "NodePort" => RestServiceExposedType::NodePort,
                "LoadBalancer" => RestServiceExposedType::LoadBalancer,
                "HeadlessClusterIP" => RestServiceExposedType::HeadlessClusterIP,
                _ => return Err(invalid("invalid --rest-service-exposed-type")),
            },
            resources,
        };
        if target.is_application() {
            ClusterDeploymentDescriptor::KubernetesApplication(
                KubernetesApplicationDeploymentSpec {
                    cluster,
                    application: application()?,
                },
            )
        } else {
            ClusterDeploymentDescriptor::KubernetesSession(cluster)
        }
    };
    let plan = ClusterDeploymentPlan {
        descriptor,
        configuration,
        detached,
        rest_endpoint,
    };
    plan.validate()?;
    Ok(plan)
}

pub(super) async fn execute(
    command: DeploymentCommand,
    deployer: &impl ClusterDeployer,
    probe_only: bool,
) -> Result<String> {
    let DeploymentCommand {
        plan,
        dry_run,
        output,
    } = command;
    let verified = if let Some(endpoint) = plan.rest_endpoint.as_ref().filter(|_| !dry_run) {
        RestClusterClient::new(endpoint)?.get_overview().await?;
        true
    } else {
        false
    };
    let result = if verified && probe_only {
        DeploymentResult::Validated
    } else if dry_run {
        DryRunClusterDeployer.deploy(&plan).await?
    } else {
        deployer.deploy(&plan).await?
    };
    let serialization =
        |e: serde_json::Error| RhError::new(ErrorCode::Serialization, e.to_string());
    let mut displayed = plan.clone();
    for (key, value) in &mut displayed.configuration {
        if is_sensitive(key) {
            *value = "<redacted>".into();
        }
    }
    let mut value = serde_json::to_value(&displayed).map_err(serialization)?;
    if output == OutputFormat::Json {
        value["result"] = serde_json::to_value(&result).map_err(serialization)?;
        if plan.target().is_yarn() {
            if let DeploymentResult::Deployed { cluster_id, .. } = &result {
                value["result"]["application_id"] = Value::String(cluster_id.clone());
            }
        }
        value["rest_verified"] = Value::Bool(verified);
        return Ok(format!(
            "{}\n",
            serde_json::to_string_pretty(&value).map_err(serialization)?
        ));
    }
    let mut text = format!("Deployment plan for {}\n", plan.target());
    if let Some(spec) = value["spec"].as_object() {
        for (key, v) in spec.iter().filter(|(_, v)| !v.is_null()) {
            writeln!(
                text,
                "  {} = {}",
                key.replace('_', " "),
                v.as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| v.to_string())
            )
            .unwrap();
        }
    }
    writeln!(text, "  detached = {}", plan.detached).unwrap();
    for (k, v) in &displayed.configuration {
        writeln!(text, "  -D{k}={v}").unwrap();
    }
    if let Some(endpoint) = &plan.rest_endpoint {
        writeln!(text, "  REST endpoint = {endpoint} (verified = {verified})").unwrap();
    }
    match result {
        DeploymentResult::Validated if verified && probe_only => {
            text.push_str("Existing cluster verified.\n")
        }
        DeploymentResult::Validated => text.push_str("Dry run complete. No cluster was created.\n"),
        DeploymentResult::Deployed {
            cluster_id,
            rest_endpoint,
        } => writeln!(text, "Deployed {cluster_id} at {rest_endpoint}").unwrap(),
    }
    Ok(text)
}

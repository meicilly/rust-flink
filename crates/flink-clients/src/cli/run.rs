//! Resolve run options before creating resources. An application owns its
//! bound graph. A session must be ready before we POST the graph exactly once.
use super::{
    deployment::{self, GRAPH, PARALLELISM, SAVEPOINT},
    jar,
    job_graph::{self, ALLOW},
    monitor::MonitorOptions,
    OutputSink, DEFAULT_ADDRESS, HELP,
};
use crate::{
    deployment::invalid, ClusterDeployer, DeploymentResult, DeploymentTarget, JobGraphPackage,
    RestClusterClient,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::BTreeMap;

const TARGET: &str = "execution.target";

/// The client options and, for JAR inputs, the arguments to pass to main().
#[derive(Debug)]
pub(super) struct RunOptions {
    path: String,
    jar: Option<JarOptions>,
    configuration: BTreeMap<String, String>,
    detached: bool,
    target: Option<DeploymentTarget>,
    endpoint: Option<String>,
    provider: BTreeMap<&'static str, String>,
}

#[derive(Debug)]
struct JarOptions {
    entry_class: Option<String>,
    program_args: Vec<String>,
}

fn set_once(slot: &mut Option<String>, flag: &str, value: String) -> Result<()> {
    if slot.replace(value).is_some() {
        return Err(invalid(format!("repeated option {flag}")));
    }
    Ok(())
}

fn set_switch(slot: &mut bool, flag: &str, inline: Option<&str>) -> Result<()> {
    if *slot || inline.is_some() {
        return Err(invalid(format!("invalid or repeated option {flag}")));
    }
    *slot = true;
    Ok(())
}

fn provider_option(target: Option<&String>, flag: &str) -> bool {
    target
        .and_then(|name| name.parse().ok())
        .and_then(|target| deployment::key(target, flag).ok())
        .is_some_and(|key| key != "output")
}

impl RunOptions {
    /// Resolve the input and client options, returning `None` for CLI help.
    pub(super) fn parse(args: Vec<String>) -> Result<Option<Self>> {
        let mut args = args.into_iter();
        let mut path = None;
        let mut is_jar = false;
        let mut entry_class = None;
        let mut program_args = Vec::new();
        let mut endpoint = None;
        let mut target = None;
        let mut parallelism = None;
        let mut savepoint = None;
        let mut detached = false;
        let mut allow = false;
        let mut configuration = BTreeMap::new();
        let mut provider_args = Vec::new();
        while let Some(arg) = args.next() {
            let (flag, inline) = deployment::split_option(&arg);
            let mut value = || deployment::option_value(flag, inline, &mut args);
            match flag {
                "-h" | "--help" if inline.is_none() => return Ok(None),
                "-d" | "--detached" => set_switch(&mut detached, flag, inline)?,
                "-n" | "--allowNonRestoredState" | "--allow-non-restored-state" => {
                    set_switch(&mut allow, flag, inline)?
                }
                "-D" | "--config" => {
                    let (key, value) = deployment::property(flag, &value()?)?;
                    configuration.insert(key, value);
                }
                "-m" | "--jobmanager" | "--rest-endpoint" => {
                    set_once(&mut endpoint, flag, value()?)?
                }
                "-t" | "--target" => set_once(&mut target, flag, value()?)?,
                "-c" | "--class" => set_once(&mut entry_class, flag, value()?)?,
                "-p" | "--parallelism" => set_once(&mut parallelism, flag, value()?)?,
                "-s" | "--fromSavepoint" | "--from-savepoint" => {
                    set_once(&mut savepoint, flag, value()?)?
                }
                "--job-graph" => {
                    let input = value()?;
                    is_jar = jar::is_jar(&input);
                    set_once(&mut path, flag, input)?;
                }
                _ if !is_jar
                    && !arg.starts_with('-')
                    && !arg.trim().is_empty()
                    && !arg.contains(char::is_control) =>
                {
                    is_jar = jar::is_jar(&arg);
                    set_once(&mut path, "--job-graph", arg)?;
                }
                // A program may take switches of its own. Once its arguments
                // start, even client flags and empty strings are literal.
                _ if is_jar
                    && !provider_option(target.as_ref().or(configuration.get(TARGET)), flag) =>
                {
                    if arg != "--" {
                        program_args.push(arg);
                    }
                    program_args.extend(args);
                    break;
                }
                _ => provider_args.push((flag.to_owned(), value()?)),
            }
        }
        if entry_class.is_some() && !is_jar {
            return Err(invalid("--class requires a JAR input"));
        }
        if let Some(target) = target {
            if configuration.get(TARGET).is_some_and(|v| v != &target) {
                return Err(invalid("execution.target conflicts with --target"));
            }
            configuration.insert(TARGET.into(), target);
        }
        let target = match configuration.get(TARGET).map(String::as_str) {
            None | Some("remote" | "rest" | "standalone" | "standalone-session") => None,
            Some(name) => Some(name.parse::<DeploymentTarget>()?),
        };
        let mut provider = BTreeMap::new();
        for (flag, value) in provider_args {
            let target = target.ok_or_else(|| invalid(format!("unknown option {flag}")))?;
            let key = deployment::key(target, &flag)?;
            if key == "output" || provider.insert(key, value).is_some() {
                return Err(invalid(format!("unknown or repeated option {flag}")));
            }
        }
        // ProgramOptions applies explicit run flags over the dynamic properties.
        if let Some(p) = parallelism {
            configuration.insert(PARALLELISM.into(), p);
        }
        if let Some(p) = configuration.get(PARALLELISM) {
            job_graph::parallelism(p)?;
        }
        if let Some(path) = savepoint {
            configuration.insert(SAVEPOINT.into(), path);
        }
        if allow {
            configuration.insert(ALLOW.into(), "true".into());
        }
        configuration.insert("execution.attached".into(), (!detached).to_string());
        if let Some(address) = &endpoint {
            RestClusterClient::new(address)?;
        }
        MonitorOptions::from_config(&configuration)?;
        Ok(Some(Self {
            path: path
                .ok_or_else(|| invalid("run requires a JAR, JobGraph or --job-graph <path>"))?,
            jar: is_jar.then_some(JarOptions {
                entry_class,
                program_args,
            }),
            configuration,
            detached,
            target,
            endpoint,
            provider,
        }))
    }
}

fn rest_endpoint(config: &BTreeMap<String, String>) -> Option<String> {
    let host = config.get("rest.address").map(String::as_str);
    let port = config.get("rest.port").map(String::as_str);
    if host.is_none() && port.is_none() {
        return None;
    }
    Some(format!(
        "{}:{}",
        host.unwrap_or("127.0.0.1"),
        port.unwrap_or("8081")
    ))
}

/// Report a run option error along with CLI usage.
pub(super) fn usage(error: RhError) -> (u8, String) {
    (2, format!("{}\n\n{HELP}", error.message))
}

fn failure(error: RhError) -> (u8, String) {
    (1, error.to_string())
}

/// Prepare the package before starting a cluster or sending a submission.
pub(super) async fn execute(
    options: RunOptions,
    deployer: &impl ClusterDeployer,
    emit: &mut OutputSink<'_>,
) -> std::result::Result<(), (u8, String)> {
    let RunOptions {
        path,
        jar,
        configuration,
        detached,
        target,
        endpoint,
        mut provider,
    } = options;
    let mut package = match jar {
        Some(jar) => {
            JobGraphPackage::from_jar(
                &path,
                jar.entry_class.as_deref(),
                &jar.program_args,
                configuration,
            )
            .await
        }
        None => JobGraphPackage::load(&path, configuration),
    }
    .map_err(failure)?;
    let config = package.configuration();
    if config.contains_key(GRAPH) || config.contains_key("application.job-graph-json") {
        return Err(usage(invalid("specify the JobGraph only once")));
    }
    let monitor = MonitorOptions::from_config(config).map_err(usage)?;
    let mut bound_id = None;
    let address = if let Some(target) = target {
        if target.is_application() {
            bound_id = Some(package.bind_job_id());
            provider.insert(GRAPH, path);
        }
        if let Some(value) = &endpoint {
            provider.insert("rest-endpoint", value.clone());
        }
        let plan =
            deployment::build_plan(target, provider, package.configuration().clone(), detached)
                .map_err(usage)?;
        let result = if target.is_application() {
            deployer.deploy_application(&plan, &package).await
        } else {
            deployer.deploy(&plan).await
        }
        .map_err(failure)?;
        let DeploymentResult::Deployed {
            cluster_id,
            rest_endpoint,
        } = result
        else {
            return Err(failure(RhError::new(
                ErrorCode::State,
                "deployment returned no cluster",
            )));
        };
        emit(&format!(
            "Deployed {target} cluster {cluster_id} at {rest_endpoint}\n"
        ));
        endpoint.unwrap_or(rest_endpoint)
    } else {
        endpoint
            .or_else(|| rest_endpoint(config))
            .unwrap_or_else(|| DEFAULT_ADDRESS.into())
    };
    let client = RestClusterClient::new(&address).map_err(usage)?;
    emit(&format!("REST endpoint: {address}\n"));
    let (id, status) = if let Some(id) = bound_id {
        emit(&format!("Submitted job {id}\n"));
        (id, None)
    } else {
        if target.is_some() {
            monitor.wait_for_session(&client).await.map_err(failure)?;
        }
        let response = client.submit_package(&package).await.map_err(failure)?;
        let status = format!("{:?}", response.status).to_ascii_uppercase();
        emit(&format!("Submitted job {} ({status})\n", response.job_id));
        (response.job_id, Some(response.status))
    };
    if !detached {
        monitor
            .follow(&client, id, status, emit)
            .await
            .map_err(failure)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jar_options_stop_at_the_first_program_argument() -> Result<()> {
        for args in [
            vec![
                "-c", "pkg.Main", "job.jar", "-p", "2", "input", "--help", "-d",
            ],
            vec![
                "-p=2",
                "job.JAR",
                "--class=pkg.Main",
                "--",
                "input",
                "--help",
                "-d",
            ],
        ] {
            let options = RunOptions::parse(args.into_iter().map(String::from).collect())?.unwrap();
            let jar = options.jar.unwrap();
            assert_eq!(jar.entry_class.as_deref(), Some("pkg.Main"));
            assert_eq!(options.configuration[PARALLELISM], "2");
            assert!(!options.detached);
            assert_eq!(jar.program_args, ["input", "--help", "-d"]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn class_option_is_unique_and_only_valid_for_jars() {
        for args in [
            vec!["run", "job.jar", "-c"],
            vec!["run", "-c", "pkg.Main", "job.jar", "--class=pkg.Other"],
            vec!["run", "job.json", "--class", "pkg.Main"],
        ] {
            let output = crate::cli::run_cli(args).await;
            assert_eq!(output.exit_code, 2, "{output:?}");
            assert!(output.stdout.is_empty());
        }
    }

    #[test]
    fn short_long_inline_and_positional_options_are_equivalent() -> Result<()> {
        for args in [
            vec!["-p", "4", "-s", "/snapshot", "-n", "-d", "job.json"],
            vec![
                "-p=4",
                "-s=/snapshot",
                "-n",
                "--detached",
                "--job-graph=job.json",
            ],
            vec![
                "--parallelism",
                "4",
                "--fromSavepoint",
                "/snapshot",
                "--allowNonRestoredState",
                "-d",
                "job.json",
            ],
            vec![
                "--parallelism=4",
                "--from-savepoint=/snapshot",
                "-n",
                "-d",
                "--job-graph",
                "job.json",
            ],
        ] {
            let options = RunOptions::parse(args.into_iter().map(String::from).collect())?.unwrap();
            assert!(options.detached);
            assert_eq!(options.path, "job.json");
            assert_eq!(options.configuration[PARALLELISM], "4");
            assert_eq!(options.configuration[SAVEPOINT], "/snapshot");
            assert_eq!(options.configuration[ALLOW], "true");
            assert_eq!(options.configuration["execution.attached"], "false");
        }
        Ok(())
    }

    #[test]
    fn dynamic_properties_are_ordered_and_named_program_options_take_precedence() -> Result<()> {
        let options = RunOptions::parse(
            [
                "graph.json",
                "-D",
                "parallelism.default=3",
                "-p",
                "7",
                "-Dparallelism.default=8",
                "-Dcustom=a",
                "-D",
                "custom=b=c",
                "-Dexecution.target=kubernetes-application",
                "--namespace",
                "jobs",
                "-Dexecution.state-recovery.path=/saved",
                "-n",
            ]
            .into_iter()
            .map(String::from)
            .collect(),
        )?
        .unwrap();
        assert_eq!(
            options.target,
            Some(DeploymentTarget::KubernetesApplication)
        );
        assert_eq!(options.provider["kubernetes.namespace"], "jobs");
        assert_eq!(options.configuration["custom"], "b=c");
        assert_eq!(options.configuration[PARALLELISM], "7");
        assert_eq!(options.configuration[SAVEPOINT], "/saved");
        assert_eq!(options.configuration["execution.attached"], "true");
        assert!(!options.detached);
        Ok(())
    }

    #[tokio::test]
    async fn invalid_flags_fail_before_opening_the_graph_or_contacting_a_cluster() {
        for args in [
            vec!["-p"],
            vec!["-p", "0"],
            vec!["-p=-1"],
            vec!["--parallelism", "bad"],
            vec!["--parallelism="],
            vec!["-p", "32769"],
            vec!["-p=1", "--parallelism=2"],
            vec!["-s"],
            vec!["-s", "-d"],
            vec!["--fromSavepoint="],
            vec!["-s", "a", "--from-savepoint", "b"],
            vec!["--allowNonRestoredState=false"],
            vec!["-d", "--detached"],
            vec!["-n", "-n"],
            vec!["-D"],
            vec!["-D", "missing"],
            vec!["-D=bad"],
            vec!["-D", "=value"],
            vec!["-Dkey="],
            vec!["-D", "bad key=value"],
            vec!["-Dparallelism.default=0"],
            vec!["-Dclient.poll-interval-ms=0"],
            vec!["-Dclient.timeout=oops"],
            vec!["-t", "invalid"],
            vec!["--target=yarn-session", "--namespace", "wrong"],
            vec![
                "-t",
                "yarn-session",
                "-Dexecution.target=kubernetes-session",
            ],
            vec!["--unknown"],
            vec!["--unknown", "argument"],
            vec!["--job-graph", "extra"],
            vec!["extra"],
        ] {
            let output =
                crate::cli::run_cli(["run", "missing.json"].into_iter().chain(args.clone())).await;
            assert_eq!(output.exit_code, 2, "{args:?}: {output:?}");
            assert!(output.stderr.contains("Usage: flink"));
            assert!(output.stdout.is_empty());
        }
    }
}

//! Argument handling and execution independent of the process's stdio.
mod deployment;
mod jar;
pub(crate) mod job_graph;
mod monitor;
mod run;
use crate::{
    ClusterDeployer, DeploymentTarget, JobSummary, RealClusterDeployer, RestClusterClient,
};
pub use deployment::{parse_deployment, DeploymentCommand, OutputFormat};
use rh_common_error::Result;
use std::fmt::Write;

const DEFAULT_ADDRESS: &str = "127.0.0.1:8081";
const HELP: &str = "\
Usage: flink [-m <host:port>] <command> [options]

  list                                  List running and finished jobs
  savepoint <job_id> [target_directory]  Trigger a savepoint
      --cancel                          Stop the job after the savepoint
      --drain                           Drain input when stopping
  cancel <job_id>                       Cancel a job
  run [options] [--job-graph] <path>     Submit a JobGraph or package and follow it
  run [options] <job.jar> [options] [--] [program arguments...]
      -c, --class <entry>                Override the JAR's manifest entry class
      -t, --target <target>              remote (default), yarn-session, yarn-application,
                                        kubernetes-session or kubernetes-application
      -p, --parallelism <n>              Override default parallelism (1..32768)
      -s, --fromSavepoint <path>         Restore state (also --from-savepoint)
      -n, --allowNonRestoredState        Allow unclaimed savepoint state
      -d, --detached                     Return after submission
      -Dkey=value, -D key=value          Set a property (repeatable, last value wins)
      -Dclient.poll-interval-ms=1000     Delay between status polls
      -Dclient.timeout-ms=<ms>           Bound the wait for completion (default unlimited)
  A package contains job_graph and configuration, or jobgraph.json and optional config.json.
  JAR extraction runs main() locally. Use trusted JARs only. After the first
  program argument or --, all remaining arguments go to the program.
  yarn-session                          Deploy a YARN session
  yarn-application --job-graph <path>    Deploy a YARN application
  kubernetes-session                    Deploy a Kubernetes session
  kubernetes-application --job-graph <path>
                                        Deploy a Kubernetes application

  Use <deployment-command> --help for provider options, --dry-run and --output json.
  --rest-endpoint <url>                  REST address (also accepts host:port)

  -m, --jobmanager <host:port>          JobManager address (default 127.0.0.1:8081)
  -h, --help                            Show this help
";

#[derive(Debug, PartialEq, Eq)]
pub struct CliOutput {
    pub exit_code: u8,
    pub stdout: String,
    pub stderr: String,
}

enum Command {
    List,
    Savepoint {
        id: String,
        directory: Option<String>,
        cancel: bool,
        drain: bool,
    },
    Cancel(String),
}

fn parse(args: Vec<String>) -> std::result::Result<Option<(RestClusterClient, Command)>, String> {
    if args
        .iter()
        .any(|arg| matches!(arg.as_str(), "--help" | "-h"))
    {
        return Ok(None);
    }
    let mut args = args.into_iter();
    let mut address = None;
    let mut cancel = false;
    let mut drain = false;
    let mut positional = Vec::new();
    while let Some(arg) = args.next() {
        let (flag, inline) = arg
            .split_once('=')
            .map_or((arg.as_str(), None), |(k, v)| (k, Some(v)));
        let mut value = || {
            inline
                .map(str::to_owned)
                .or_else(|| args.next().filter(|v| !v.starts_with('-')))
                .filter(|v| !v.trim().is_empty() && !v.contains('\0'))
                .ok_or_else(|| format!("Missing value for {flag}"))
        };
        match flag {
            "-m" | "--jobmanager" | "--rest-endpoint" => {
                if address.is_some() {
                    return Err("Specify the JobManager address only once".into());
                }
                address = Some(value()?);
            }
            "--cancel" if !cancel && inline.is_none() => cancel = true,
            "--drain" if !drain && inline.is_none() => drain = true,
            _ if arg.starts_with('-') => return Err(format!("Unknown or repeated option {arg}")),
            _ => positional.push(arg),
        }
    }
    let mut args = positional.into_iter();
    let name = args.next().ok_or("Missing command")?;
    if (cancel || drain) && name != "savepoint" {
        return Err("--cancel and --drain are savepoint options".into());
    }
    let command = match name.as_str() {
        "list" => Command::List,
        "savepoint" | "cancel" => {
            let id = args
                .next()
                .filter(|id| !id.is_empty())
                .ok_or("Missing job ID")?;
            if name == "cancel" {
                Command::Cancel(id)
            } else {
                Command::Savepoint {
                    id,
                    directory: args.next(),
                    cancel,
                    drain,
                }
            }
        }
        _ => return Err(format!("Unknown command {name}")),
    };
    if let Some(extra) = args.next() {
        return Err(format!("Unexpected argument {extra}"));
    }
    let client = RestClusterClient::new(address.as_deref().unwrap_or(DEFAULT_ADDRESS))
        .map_err(|e| e.message)?;
    Ok(Some((client, command)))
}

fn format_jobs(jobs: &[JobSummary]) -> String {
    let mut output = String::new();
    for (terminal, heading) in [(false, "Running/Restarting Jobs"), (true, "Finished Jobs")] {
        writeln!(output, "---- {heading} ----").unwrap();
        let mut empty = true;
        for job in jobs
            .iter()
            .filter(|job| job.status.is_terminal() == terminal)
        {
            let status = format!("{:?}", job.status).to_ascii_uppercase();
            writeln!(output, "{}  {}  ({status})", job.job_id, job.name).unwrap();
            empty = false;
        }
        if empty {
            output.push_str("(none)\n");
        }
    }
    output
}

async fn execute(client: RestClusterClient, command: Command) -> Result<String> {
    match command {
        Command::List => Ok(format_jobs(&client.list_jobs().await?)),
        Command::Savepoint {
            id,
            directory,
            cancel,
            drain,
        } => {
            let saved = client
                .trigger_savepoint(&id, directory.as_deref(), cancel, drain)
                .await?;
            Ok(format!(
                "Savepoint completed (checkpoint-id: {}). Path: {}\n",
                saved.checkpoint_id, saved.location
            ))
        }
        Command::Cancel(id) => {
            client.cancel_job(&id).await?;
            Ok(format!("Cancellation accepted for job {id}.\n"))
        }
    }
}

/// Pass arguments following the executable name. Usage errors exit with 2,
/// REST failures with 1, and help or a successful command with 0.
pub async fn run_cli<I, S>(args: I) -> CliOutput
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    dispatch(
        args.into_iter().map(Into::into).collect(),
        &RealClusterDeployer::default(),
        true,
        None,
    )
    .await
}

/// Dispatch validated deployment plans to a provider. An explicit --dry-run
/// bypasses the injected backend, including all network calls.
pub async fn run_cli_with_deployer<I, S>(args: I, deployer: &impl ClusterDeployer) -> CliOutput
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    dispatch(
        args.into_iter().map(Into::into).collect(),
        deployer,
        false,
        None,
    )
    .await
}

type OutputSink<'a> = dyn FnMut(&str) + Send + 'a;

/// Emit run progress as it arrives, without buffering a second copy. Other
/// commands, usage messages and errors still use the returned `CliOutput`.
pub async fn run_cli_streaming<I, S>(args: I, mut emit: impl FnMut(&str) + Send) -> CliOutput
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    dispatch(
        args.into_iter().map(Into::into).collect(),
        &RealClusterDeployer::default(),
        true,
        Some(&mut emit),
    )
    .await
}

fn command_position(args: &[String]) -> usize {
    let mut i = 0;
    while let Some(arg) = args.get(i) {
        let flag = arg.split('=').next().unwrap();
        match flag {
            "-m" | "--jobmanager" | "--rest-endpoint" | "--job-graph" | "--from-savepoint" => {
                i += if arg.contains('=') { 1 } else { 2 };
            }
            _ => break,
        }
    }
    i
}

async fn dispatch(
    mut args: Vec<String>,
    deployer: &impl ClusterDeployer,
    allow_probe: bool,
    mut stream: Option<&mut OutputSink<'_>>,
) -> CliOutput {
    let position = command_position(&args);
    let mut progress = String::new();
    let target = args
        .get(position)
        .and_then(|s| s.parse::<DeploymentTarget>().ok());
    let result = if let Some(target) = target {
        args.remove(position);
        if args.iter().any(|v| matches!(v.as_str(), "--help" | "-h")) {
            Ok(deployment::help(target))
        } else {
            // A bare session overview probe predates live deployments. Explicit
            // provider settings or an application always select deployment.
            let probe_only = allow_probe
                && !target.is_application()
                && args.iter().filter(|s| s.starts_with('-')).all(|s| {
                    matches!(
                        s.split('=').next(),
                        Some("-m" | "--jobmanager" | "--rest-endpoint" | "--output")
                    )
                });
            match parse_deployment(target, args) {
                Ok(command) => deployment::execute(command, deployer, probe_only)
                    .await
                    .map_err(|e| (1, e.to_string())),
                Err(e) => Err((2, format!("{}\n\n{}", e.message, deployment::help(target)))),
            }
        }
    } else if args.get(position).is_some_and(|s| s == "run") {
        args.remove(position);
        match run::RunOptions::parse(args) {
            Ok(None) => Ok(HELP.to_string()),
            Ok(Some(options)) => {
                let mut emit = |line: &str| match stream.as_mut() {
                    Some(sink) => sink(line),
                    None => progress.push_str(line),
                };
                run::execute(options, deployer, &mut emit)
                    .await
                    .map(|()| std::mem::take(&mut progress))
            }
            Err(e) => Err(run::usage(e)),
        }
    } else {
        match parse(args) {
            Ok(None) => Ok(HELP.to_string()),
            Ok(Some((client, command))) => execute(client, command)
                .await
                .map_err(|e| (1, e.to_string())),
            Err(message) => Err((2, format!("{message}\n\n{HELP}"))),
        }
    };
    match result {
        Ok(stdout) => CliOutput {
            exit_code: 0,
            stdout,
            stderr: String::new(),
        },
        Err((exit_code, error)) => CliOutput {
            exit_code,
            stdout: progress,
            stderr: format!("flink: {}\n", error.trim_end()),
        },
    }
}

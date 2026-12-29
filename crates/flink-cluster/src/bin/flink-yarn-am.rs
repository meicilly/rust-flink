use flink_cluster::{YarnAmEntrypointConfig, YarnSessionClusterEntrypoint};
use flink_yarn::YarnApplicationState;
use rh_common_error::{ErrorCode, Result, RhError};
use std::process::ExitCode;

const HELP: &str = "Usage: flink-yarn-am [options]
  --config <path>           TOML or localized config.yaml
  --app-id <id>             YARN application_<timestamp>_<sequence>
  --rm-endpoint <url>       RM HTTP gateway (repeatable)
  --rest-bind <ip:port>     Web monitor and REST submission address
  --rpc-host <host>         Routable JobManager host (default NM_HOST)
  --rpc-port <port>         RPC port (default 0)
  --mode session|application
  --job-graph <path>        Serialized application JobGraph
  --from-savepoint <path>   Override the graph's restore path
  --tm-binary <path>        Native worker executable
  --taskmanager-slots <n>   Slots per worker
  --dry-run                 Validate without registering or binding
  -h, --help                Print this help

Environment: FLINK_CONFIG_FILE, FLINK_YARN_RM_ENDPOINTS, FLINK_YARN_APP_ID,
FLINK_YARN_REST_BIND, FLINK_JOB_GRAPH_FILE, FLINK_YARN_DELEGATION_TOKEN,
FLINK_YARN_TM_BINARY. CLI options override environment and file settings.";

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("flink-yarn-am: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.iter().any(|s| matches!(s.as_str(), "--help" | "-h")) {
        println!("{HELP}");
        return Ok(());
    }
    let config = YarnAmEntrypointConfig::from_args(args)?;
    if config.dry_run {
        config.validate()?;
        println!(
            "Dry run complete for {} at {}",
            config.mode.as_str(),
            config.rest_bind
        );
        return Ok(());
    }
    rh_common_telemetry::init_logging("info")?;
    let mut am = YarnSessionClusterEntrypoint::start(config).await?;
    if am.run_until_stopped().await? == YarnApplicationState::Failed {
        return Err(RhError::new(ErrorCode::State, "YARN application failed"));
    }
    Ok(())
}

use flink_container::{
    ApplicationStatus, ExecutionMode, StandaloneApplicationClusterConfiguration,
    StandaloneApplicationClusterEntryPoint, StandaloneSessionClusterEntryPoint,
};
use rh_common_error::Result;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let status = match run().await {
        Ok(status) => status,
        Err(error) => {
            eprintln!("flink-container: {error}");
            ApplicationStatus::Failed
        }
    };
    std::process::exit(status.process_exit_code());
}

async fn run() -> Result<ApplicationStatus> {
    let config = StandaloneApplicationClusterConfiguration::from_args(std::env::args().skip(1))?;
    rh_common_telemetry::init_logging("info")?;
    match config.entry_point.execution_mode {
        ExecutionMode::Session => {
            StandaloneSessionClusterEntryPoint::start(config.entry_point)
                .await?
                .run_until_stopped()
                .await
        }
        ExecutionMode::Application => {
            StandaloneApplicationClusterEntryPoint::start_with_configuration(config)
                .await?
                .run_until_stopped()
                .await
        }
    }
}

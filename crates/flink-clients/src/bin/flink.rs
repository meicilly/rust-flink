use flink_clients::cli::run_cli_streaming;
use std::{
    env,
    io::{self, Write},
    process::ExitCode,
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let output = run_cli_streaming(env::args().skip(1), |line| {
        print!("{line}");
        let _ = io::stdout().flush();
    })
    .await;
    print!("{}", output.stdout);
    eprint!("{}", output.stderr);
    ExitCode::from(output.exit_code)
}

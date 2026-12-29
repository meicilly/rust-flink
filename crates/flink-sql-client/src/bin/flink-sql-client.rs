use flink_sql_client::{CliOptions, Result};
use std::{env, io, process::ExitCode};

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("[ERROR] {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<()> {
    let options = CliOptions::parse(env::args().skip(1))?;
    options.run(io::stdin().lock(), io::stdout().lock()).await
}

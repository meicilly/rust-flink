mod arrow_ipc;
mod bindings;
mod config;
mod distribution;
mod environment;
mod ipc;
mod process;
mod runner;
mod worker_pool;

use crate::{PythonFunctionKind, PythonUdfDescriptor};
use flink_table_common::LogicalType;

fn descriptor(name: &str) -> PythonUdfDescriptor {
    PythonUdfDescriptor::new(
        name,
        "jobs.functions",
        "Transforms.apply",
        PythonFunctionKind::ScalarFunction,
        vec![LogicalType::VarBinary],
        LogicalType::VarBinary,
    )
}

mod vectorized;

fn python_job(
    source: &str,
) -> rh_common_error::Result<(crate::PythonEnvManager, crate::PythonConfigOptions)> {
    use crate::{PythonConfigOptions, PythonEnvManager};
    let fixture = PythonEnvManager::open(&PythonConfigOptions::default())?;
    let dir = &fixture.spec().working_dir;
    let file = dir.join("batch_job.py");
    std::fs::write(&file, source)?;
    let options = PythonConfigOptions {
        files: vec![file.display().to_string()],
        env: [("MARKER".into(), dir.join("marker").display().to_string())].into(),
        bundle_time_ms: 60_000,
        ..PythonConfigOptions::default()
    };
    Ok((fixture, options))
}

fn assert_reaped(pid: u32) {
    #[cfg(target_os = "linux")]
    assert!(
        !std::path::Path::new(&format!("/proc/{pid}")).exists(),
        "worker {pid} was not reaped"
    );
}

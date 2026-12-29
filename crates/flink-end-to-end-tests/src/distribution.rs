//! Run installed launchers without inheriting a developer's Flink paths.

use crate::TestResult;
use std::{env, path::Path, process::Command};

pub fn launcher(root: &Path, script: &str) -> Command {
    let mut command = Command::new(root.join("bin").join(script));
    command
        .current_dir(root)
        .env_clear()
        .env("PATH", env::var_os("PATH").unwrap_or_default());
    command
}

/// Arm cleanup before startup so a partially started cluster is also stopped.
pub struct RunningManagers<'a> {
    root: &'a Path,
    stopped: bool,
}

impl<'a> RunningManagers<'a> {
    pub fn start(root: &'a Path, args: &[&str]) -> TestResult<Self> {
        let guard = Self {
            root,
            stopped: false,
        };
        let output = launcher(root, "start-cluster.sh").args(args).output()?;
        if !output.status.success() {
            return Err(format!("start-cluster.sh: {output:?}").into());
        }
        Ok(guard)
    }

    pub fn stop(mut self) -> TestResult {
        let output = launcher(self.root, "stop-cluster.sh").output()?;
        if !output.status.success() {
            return Err(format!("stop-cluster.sh: {output:?}").into());
        }
        self.stopped = true;
        Ok(())
    }
}

impl Drop for RunningManagers<'_> {
    fn drop(&mut self) {
        if !self.stopped {
            let _ = launcher(self.root, "stop-cluster.sh").output();
        }
    }
}

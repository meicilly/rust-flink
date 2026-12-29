//! Process isolation and fault injection for cluster integration tests.
use flink_core::JobID;
use std::{
    collections::{hash_map::Entry, BTreeSet, HashMap},
    env,
    ffi::OsStr,
    fs::{self, File},
    io,
    net::TcpListener,
    path::{absolute, Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    sync::Mutex,
    thread,
    time::{Duration, Instant},
};

pub fn allocate_free_port() -> io::Result<u16> {
    Ok(allocate_free_ports(1)?[0])
}

/// Ports are distinct within a batch and are released when this function returns.
pub fn allocate_free_ports(count: usize) -> io::Result<Vec<u16>> {
    let listeners = (0..count)
        .map(|_| TcpListener::bind("127.0.0.1:0"))
        .collect::<io::Result<Vec<_>>>()?;
    listeners
        .iter()
        .map(|listener| Ok(listener.local_addr()?.port()))
        .collect()
}

pub struct ProcessClusterHarness {
    temp_dir: PathBuf,
    processes: HashMap<String, ManagedProcess>,
}

impl ProcessClusterHarness {
    pub fn new() -> io::Result<Self> {
        let temp_dir = absolute(env::temp_dir())?.join(format!("flink-it-{}", JobID::new()));
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            fs::DirBuilder::new().mode(0o700).create(&temp_dir)?;
        }
        #[cfg(not(unix))]
        fs::create_dir(&temp_dir)?;
        Ok(Self {
            temp_dir,
            processes: HashMap::new(),
        })
    }

    pub fn temp_dir(&self) -> &Path {
        &self.temp_dir
    }

    pub fn write_config(&self, file_name: &str, toml: &str) -> io::Result<PathBuf> {
        validate_name(file_name)?;
        let path = self.temp_dir.join(file_name);
        fs::write(&path, toml)?;
        Ok(path)
    }

    /// Run a named child in the isolated directory, with a file per output stream.
    pub fn spawn(&mut self, name: &str, command: &mut Command) -> io::Result<&mut ManagedProcess> {
        validate_name(name)?;
        let Entry::Vacant(entry) = self.processes.entry(name.to_owned()) else {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("process {name} already registered"),
            ));
        };
        let stdout = self.temp_dir.join(format!("{name}.stdout.log"));
        let stderr = self.temp_dir.join(format!("{name}.stderr.log"));
        let child = command
            .current_dir(&self.temp_dir)
            .stdin(Stdio::null())
            .stdout(File::create(&stdout)?)
            .stderr(File::create(&stderr)?)
            .spawn()?;
        Ok(entry.insert(ManagedProcess {
            child,
            stdout,
            stderr,
        }))
    }

    pub fn process_mut(&mut self, name: &str) -> io::Result<&mut ManagedProcess> {
        self.processes.get_mut(name).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("unknown process {name}"))
        })
    }

    pub fn sigkill_process(&mut self, name: &str) -> io::Result<ExitStatus> {
        self.process_mut(name)?.sigkill()
    }
}

fn validate_name(name: &str) -> io::Result<()> {
    if Path::new(name).file_name() != Some(OsStr::new(name)) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("expected a single file name, got {name:?}"),
        ));
    }
    Ok(())
}

impl Drop for ProcessClusterHarness {
    fn drop(&mut self) {
        // Signal every child before waiting, and reap even if a kill raced with exit.
        for process in self.processes.values_mut() {
            let _ = process.child.kill();
        }
        for process in self.processes.values_mut() {
            let _ = process.wait();
        }
        let _ = fs::remove_dir_all(&self.temp_dir);
    }
}

pub struct ManagedProcess {
    child: Child,
    stdout: PathBuf,
    stderr: PathBuf,
}

impl ManagedProcess {
    pub fn id(&self) -> u32 {
        self.child.id()
    }

    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.child.try_wait()
    }

    pub fn wait(&mut self) -> io::Result<ExitStatus> {
        self.child.wait()
    }

    /// A timeout leaves the process running and available for fault injection.
    pub fn wait_with_timeout(&mut self, timeout: Duration) -> io::Result<Option<ExitStatus>> {
        let start = Instant::now();
        loop {
            if let Some(status) = self.try_wait()? {
                return Ok(Some(status));
            }
            let remaining = timeout.saturating_sub(start.elapsed());
            if remaining.is_zero() {
                return Ok(None);
            }
            thread::sleep(remaining.min(Duration::from_millis(10)));
        }
    }

    /// Force termination (SIGKILL on Unix) and reap the child.
    pub fn sigkill(&mut self) -> io::Result<ExitStatus> {
        self.child.kill()?;
        self.wait()
    }

    pub fn read_stdout(&self) -> io::Result<String> {
        fs::read_to_string(&self.stdout)
    }

    pub fn read_stderr(&self) -> io::Result<String> {
        fs::read_to_string(&self.stderr)
    }

    pub fn combined_logs(&self) -> io::Result<String> {
        Ok(format!("{}\n{}", self.read_stdout()?, self.read_stderr()?))
    }
}

/// Resolve one of the two cluster processes in the running test's Cargo profile.
pub fn resolve_cluster_binary(name: &str) -> io::Result<PathBuf> {
    if !matches!(name, "flink-jobmanager" | "flink-taskmanager") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("unknown flink-cluster binary {name}"),
        ));
    }
    resolve_workspace_binary("flink-cluster", name)
}

/// Refresh each executable once per test process, even if an earlier build
/// left a file at the expected path. Never fall back to it on a build error.
pub fn resolve_workspace_binary(package: &str, bin_name: &str) -> io::Result<PathBuf> {
    static BUILT: Mutex<BTreeSet<(String, String)>> = Mutex::new(BTreeSet::new());
    validate_name(bin_name)?;
    let (mut cargo, profile) = workspace_build_command()?;
    let binary = profile.join(format!("{bin_name}{}", env::consts::EXE_SUFFIX));
    let key = (package.to_owned(), bin_name.to_owned());
    // Keep the lock through the build and verification. A failed build can be retried.
    let mut built = BUILT
        .lock()
        .map_err(|_| io::Error::other("build lock poisoned"))?;
    if !built.contains(&key) || !binary.is_file() {
        let output = cargo.args(["-p", package, "--bin", bin_name]).output()?;
        if !output.status.success() {
            return Err(io::Error::other(format!(
                "cargo build -p {package} --bin {bin_name} failed ({})\n{}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            )));
        }
        if !binary.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("cargo build did not produce {}", binary.display()),
            ));
        }
        built.insert(key);
    }
    Ok(binary)
}

/// Use the test executable's location even when --target-dir was supplied
/// on the command line and CARGO_TARGET_DIR is unset or points elsewhere.
pub fn workspace_build_command() -> io::Result<(Command, PathBuf)> {
    let exe = env::current_exe()?;
    let profile = exe
        .parent()
        .filter(|dir| dir.ends_with("deps"))
        .and_then(Path::parent)
        .ok_or_else(|| io::Error::other(format!("unexpected test path {}", exe.display())))?;
    let (Some(target_dir), Some(profile_name)) = (profile.parent(), profile.file_name()) else {
        return Err(io::Error::other(
            "missing Cargo target directory or profile",
        ));
    };
    let mut cargo = Command::new(env!("CARGO"));
    cargo
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args(["build", "--target-dir"])
        .arg(target_dir)
        .arg("--locked");
    if profile_name != "debug" {
        cargo.arg("--profile").arg(profile_name);
    }
    Ok((cargo, profile.to_path_buf()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocates_distinct_ports_in_one_batch() -> io::Result<()> {
        assert!(allocate_free_ports(0)?.is_empty());
        assert_ne!(allocate_free_port()?, 0);
        let mut ports = allocate_free_ports(32)?;
        ports.sort_unstable();
        ports.dedup();
        assert_eq!(ports.len(), 32);
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn captures_stdout_and_stderr_separately() -> io::Result<()> {
        let mut harness = ProcessClusterHarness::new()?;
        let process = harness.spawn(
            "probe",
            Command::new("sh").args(["-c", "printf out; printf err >&2"]),
        )?;
        assert!(process.wait()?.success());
        assert_eq!(process.read_stdout()?, "out");
        assert_eq!(process.read_stderr()?, "err");
        Ok(())
    }
}

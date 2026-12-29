use super::{GpuDriverOptions, GpuInfo};
use crate::{ExternalResourceDriver, ResourceHandle};
use rh_common_config::Configuration;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    borrow::Cow,
    collections::HashSet,
    fs,
    io::{self, BufRead, BufReader, Read},
    process::{Command, Stdio},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

const DISCOVERY_SCRIPT_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_DISCOVERY_LINE_BYTES: usize = 1024 * 1024;

#[derive(Debug)]
enum DiscoverySource {
    Script(GpuDriverOptions),
    Output(String),
}

/// Reads comma-separated GPU identifiers from the first line of discovery
/// output. Rejects lines over 1 MiB instead of allocating unbounded buffers.
#[derive(Debug)]
pub struct GpuDriver {
    source: DiscoverySource,
}

impl GpuDriver {
    pub fn new(config: &Configuration) -> Result<Self> {
        let options = GpuDriverOptions::from_configuration(config)?;
        let path = &options.discovery_script_path;
        let metadata = fs::metadata(path).map_err(|error| {
            RhError::new(
                ErrorCode::Io,
                format!(
                    "cannot access GPU discovery script {}: {error}",
                    path.display()
                ),
            )
        })?;
        #[cfg(unix)]
        let executable = {
            use std::os::unix::fs::PermissionsExt;
            metadata.permissions().mode() & 0o111 != 0
        };
        #[cfg(not(unix))]
        let executable = true;
        if !metadata.is_file() || !executable {
            return Err(RhError::new(
                ErrorCode::Config,
                format!("GPU discovery script {} is not executable", path.display()),
            ));
        }
        Ok(Self {
            source: DiscoverySource::Script(options),
        })
    }

    /// Use captured script stdout for discovery without running a process.
    pub fn from_discovery_output(output: impl Into<String>) -> Self {
        Self {
            source: DiscoverySource::Output(output.into()),
        }
    }
}

impl ExternalResourceDriver for GpuDriver {
    fn retrieve_resource_info(&self, amount: i64) -> Result<Vec<ResourceHandle>> {
        if amount <= 0 {
            return Err(RhError::new(
                ErrorCode::Config,
                "GPU amount must be positive",
            ));
        }
        let stdout: Cow<'_, str> = match &self.source {
            DiscoverySource::Script(options) => {
                Cow::Owned(execute_script(options, amount, DISCOVERY_SCRIPT_TIMEOUT)?)
            }
            DiscoverySource::Output(output) => Cow::Borrowed(output),
        };

        // Like GPUDriver.java, only the first line counts. A successful script
        // may return fewer indexes than requested. Keep them all, and let the
        // slot allocator enforce quotas. A non-zero script exit is an error.
        let line = stdout.split(['\r', '\n']).next().unwrap_or_default();
        if line.len() > MAX_DISCOVERY_LINE_BYTES {
            return Err(RhError::new(
                ErrorCode::Serialization,
                "GPU discovery output exceeds the 1 MiB first-line limit",
            ));
        }
        let mut seen = HashSet::new();
        let mut devices = Vec::new();
        for index in line.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            // IDs may be opaque strings, but embedded whitespace is malformed.
            if index.chars().any(|c| c.is_whitespace() || c.is_control()) {
                return Err(RhError::new(
                    ErrorCode::Serialization,
                    format!("invalid GPU discovery index {index:?}"),
                ));
            }
            if (devices.len() as i64) < amount && seen.insert(index) {
                devices.push(Arc::new(GpuInfo::new(index)?) as ResourceHandle);
            }
        }
        Ok(devices)
    }
}

fn read_discovery_output(stdout: impl Read) -> io::Result<String> {
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    // One extra byte lets the parser distinguish an oversized line from a
    // complete one. Drain the remainder so the child cannot block on a full pipe.
    reader
        .by_ref()
        .take(MAX_DISCOVERY_LINE_BYTES as u64 + 1)
        .read_line(&mut line)?;
    io::copy(&mut reader, &mut io::sink())?;
    Ok(line)
}

fn execute_script(options: &GpuDriverOptions, amount: i64, timeout: Duration) -> Result<String> {
    let path = &options.discovery_script_path;
    let mut child = Command::new(path)
        .arg(amount.to_string())
        .args(&options.discovery_script_args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|error| {
            RhError::new(
                ErrorCode::Io,
                format!(
                    "cannot execute GPU discovery script {}: {error}",
                    path.display()
                ),
            )
        })?;
    let stdout = child.stdout.take().expect("stdout is piped");
    let reader = thread::spawn(move || read_discovery_output(stdout));
    let deadline = Instant::now() + timeout;
    let error = loop {
        match child.try_wait() {
            Err(error) => break error.into(),
            Ok(Some(status)) if !status.success() => {
                return Err(RhError::new(
                    ErrorCode::Io,
                    format!(
                        "GPU discovery script {} failed with {status}",
                        path.display()
                    ),
                ));
            }
            Ok(Some(_)) if reader.is_finished() => {
                return reader
                    .join()
                    .map_err(|_| {
                        RhError::new(ErrorCode::Internal, "GPU discovery output reader panicked")
                    })?
                    .map_err(Into::into);
            }
            _ => {}
        }
        if Instant::now() >= deadline {
            break RhError::new(
                ErrorCode::Io,
                format!(
                    "GPU discovery script {} timed out after {timeout:?}",
                    path.display()
                ),
            );
        }
        thread::sleep(Duration::from_millis(5));
    };
    let _ = child.kill();
    let _ = child.wait();
    Err(error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_line_is_trimmed_deduplicated_and_limited_to_request() -> Result<()> {
        let driver = GpuDriver::from_discovery_output(" 2, ,2, GPU-b,1, \r\nignore this line\n");
        let devices = driver.retrieve_resource_info(2)?;
        assert_eq!(devices.len(), 2);
        assert_eq!(devices[0].get_property("index"), Some("2"));
        assert_eq!(devices[1].index(), "GPU-b");
        Ok(())
    }

    #[test]
    fn successful_short_discovery_returns_only_real_devices() -> Result<()> {
        let devices = GpuDriver::from_discovery_output("5,5\n6").retrieve_resource_info(4)?;
        assert_eq!(devices.len(), 1);
        assert_eq!(devices[0].index(), "5");
        Ok(())
    }

    #[test]
    fn empty_output_and_blank_fields_are_empty_sets() -> Result<()> {
        for output in ["", "\n0,1", " , \t , ,\n"] {
            assert!(GpuDriver::from_discovery_output(output)
                .retrieve_resource_info(1)?
                .is_empty());
        }
        Ok(())
    }

    #[test]
    fn malformed_first_line_fails_without_partial_devices() {
        for output in ["0,not an index\n1,2", "GPU-a\0b", "0 1 2"] {
            let error = GpuDriver::from_discovery_output(output)
                .retrieve_resource_info(3)
                .unwrap_err();
            assert_eq!(error.code(), ErrorCode::Serialization);
        }
    }

    #[test]
    fn oversized_first_line_is_bounded_and_rejected() -> Result<()> {
        let mut stdout = io::repeat(b'0').take(2 * MAX_DISCOVERY_LINE_BYTES as u64);
        let output = read_discovery_output(&mut stdout)?;
        assert_eq!(stdout.limit(), 0);
        assert_eq!(output.len(), MAX_DISCOVERY_LINE_BYTES + 1);
        let error = GpuDriver::from_discovery_output(output)
            .retrieve_resource_info(1)
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::Serialization);
        Ok(())
    }

    #[test]
    fn rejects_non_positive_discovery_amount() {
        for amount in [-1, 0] {
            let driver = GpuDriver::from_discovery_output("0");
            assert_eq!(
                driver.retrieve_resource_info(amount).unwrap_err().code(),
                ErrorCode::Config
            );
        }
    }

    #[test]
    fn invalid_paths_fail_at_driver_creation() {
        let mut config = Configuration::new();
        config.set(GpuDriverOptions::DISCOVERY_SCRIPT_PATH, " ");
        assert_eq!(
            GpuDriver::new(&config).unwrap_err().code(),
            ErrorCode::Config
        );
        config.set(
            GpuDriverOptions::DISCOVERY_SCRIPT_PATH,
            concat!(env!("CARGO_MANIFEST_DIR"), "/missing.sh"),
        );
        assert_eq!(GpuDriver::new(&config).unwrap_err().code(), ErrorCode::Io);
        config.set(
            GpuDriverOptions::DISCOVERY_SCRIPT_PATH,
            env!("CARGO_MANIFEST_DIR"),
        );
        assert_eq!(
            GpuDriver::new(&config).unwrap_err().code(),
            ErrorCode::Config
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn factory_passes_amount_before_configured_args() -> Result<()> {
        use crate::{ExternalResourceDriverFactory, GpuDriverFactory};

        // echo exposes the argument vector as a valid first CSV line.
        let mut config = Configuration::new();
        config.set(
            "external-resource.gpu.param.discovery-script.path",
            "/bin/echo",
        );
        config.set(
            "external-resource.gpu.param.discovery-script.args",
            ",GPU-b ,9",
        );
        let driver = GpuDriverFactory.create_external_resource_driver(&config)?;
        let resources = driver.retrieve_resource_info(3)?;
        let indexes: Vec<_> = resources.iter().map(|gpu| gpu.index()).collect();
        assert_eq!(indexes, ["3", "GPU-b", "9"]);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn non_executable_file_and_non_zero_exit_are_errors() -> Result<()> {
        let mut config = Configuration::new();
        config.set(
            GpuDriverOptions::DISCOVERY_SCRIPT_PATH,
            concat!(env!("CARGO_MANIFEST_DIR"), "/src/lib.rs"),
        );
        assert!(GpuDriver::new(&config)
            .unwrap_err()
            .message
            .contains("not executable"));
        config.set(GpuDriverOptions::DISCOVERY_SCRIPT_PATH, "/bin/false");
        let error = GpuDriver::new(&config)?
            .retrieve_resource_info(1)
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::Io);
        assert!(error.message.contains("exit status"));
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn discovery_timeout_is_an_error() {
        let options = GpuDriverOptions {
            discovery_script_path: "/bin/sleep".into(),
            discovery_script_args: vec![],
        };
        let error = execute_script(&options, 2, Duration::from_millis(20)).unwrap_err();
        assert_eq!(error.code(), ErrorCode::Io);
        assert!(error.message.contains("timed out"));
    }
}

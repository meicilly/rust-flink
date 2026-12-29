use rh_common_config::Configuration;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{env, path::PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GpuDriverOptions {
    pub discovery_script_path: PathBuf,
    pub discovery_script_args: Vec<String>,
}

impl GpuDriverOptions {
    pub const DISCOVERY_SCRIPT_PATH: &'static str = "discovery-script.path";
    pub const DISCOVERY_SCRIPT_ARG: &'static str = "discovery-script.args";
    pub const DEFAULT_DISCOVERY_SCRIPT_PATH: &'static str =
        "plugins/external-resource-gpu/nvidia-gpu-discovery.sh";

    /// Accept Flink's driver-local keys or their full TaskManager configuration keys.
    pub fn from_configuration(config: &Configuration) -> Result<Self> {
        let get = |key: &str| {
            config
                .get_string(key)
                .or_else(|| config.get_string(&format!("external-resource.gpu.param.{key}")))
        };
        let path = get(Self::DISCOVERY_SCRIPT_PATH).unwrap_or(Self::DEFAULT_DISCOVERY_SCRIPT_PATH);
        if path.trim().is_empty() {
            return Err(RhError::new(
                ErrorCode::Config,
                "GPU discovery-script.path must not be blank",
            ));
        }
        let mut discovery_script_path = PathBuf::from(path);
        if discovery_script_path.is_relative() {
            let home = env::var_os("FLINK_HOME").unwrap_or_else(|| ".".into());
            discovery_script_path = env::current_dir()?.join(home).join(discovery_script_path);
        }
        let discovery_script_args = get(Self::DISCOVERY_SCRIPT_ARG)
            .unwrap_or_default()
            .split_whitespace()
            .map(str::to_owned)
            .collect();
        Ok(Self {
            discovery_script_path,
            discovery_script_args,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_path_and_driver_local_keys() -> Result<()> {
        let mut config = Configuration::new();
        let home = env::current_dir()?.join(env::var_os("FLINK_HOME").unwrap_or_default());
        let defaults = GpuDriverOptions::from_configuration(&config)?;
        assert_eq!(
            defaults.discovery_script_path,
            home.join("plugins/external-resource-gpu/nvidia-gpu-discovery.sh")
        );
        assert!(defaults.discovery_script_args.is_empty());
        config.set("discovery-script.path", "bin/discover.sh");
        config.set(
            "discovery-script.args",
            "--enable-coordination-mode  --coordination-file file",
        );
        let options = GpuDriverOptions::from_configuration(&config)?;
        assert_eq!(options.discovery_script_path, home.join("bin/discover.sh"));
        assert_eq!(
            options.discovery_script_args,
            ["--enable-coordination-mode", "--coordination-file", "file"]
        );
        Ok(())
    }
}

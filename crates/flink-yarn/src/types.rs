//! Value types shared by submission, scheduling and container launch.
use crate::config_error;
use rh_common_error::{Result, RhError};
use std::{fmt, str::FromStr};

/// YARN cluster timestamp and monotonically increasing application sequence.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ApplicationId {
    /// Timestamp of the ResourceManager epoch in milliseconds.
    pub cluster_timestamp: u64,
    /// Application sequence within this epoch.
    pub id: u32,
}

impl ApplicationId {
    /// Construct an ID allocated by a ResourceManager.
    pub const fn new(cluster_timestamp: u64, id: u32) -> Self {
        Self {
            cluster_timestamp,
            id,
        }
    }
}

impl fmt::Display for ApplicationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "application_{}_{:04}", self.cluster_timestamp, self.id)
    }
}

impl FromStr for ApplicationId {
    type Err = RhError;

    fn from_str(s: &str) -> Result<Self> {
        let invalid = || config_error("expected application_<timestamp>_<sequence>");
        let (epoch, seq) = s
            .strip_prefix("application_")
            .and_then(|s| s.split_once('_'))
            .ok_or_else(invalid)?;
        if !epoch.bytes().chain(seq.bytes()).all(|b| b.is_ascii_digit()) {
            return Err(invalid());
        }
        Ok(Self::new(
            epoch.parse().map_err(|_| invalid())?,
            seq.parse().map_err(|_| invalid())?,
        ))
    }
}

/// A container is unique within its application attempt.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ContainerId {
    /// Owning application.
    pub application_id: ApplicationId,
    /// One-based ApplicationMaster attempt.
    pub attempt: u32,
    /// Container sequence within the attempt.
    pub sequence: u64,
}

impl fmt::Display for ContainerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "container_{}_{:04}_{:02}_{:06}",
            self.application_id.cluster_timestamp,
            self.application_id.id,
            self.attempt,
            self.sequence
        )
    }
}

/// Resource capability in YARN scheduler units.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResourceSpec {
    /// Process memory in MiB.
    pub memory_mb: u32,
    /// Virtual CPU cores.
    pub vcores: u32,
}

impl ResourceSpec {
    /// Construct a capability. Zeroes are useful for queue usage accounting.
    pub const fn new(memory_mb: u32, vcores: u32) -> Self {
        Self { memory_mb, vcores }
    }

    /// Requests (unlike usage counters) need positive, signed-32-bit values.
    pub fn validate(self) -> Result<()> {
        if [self.memory_mb, self.vcores]
            .iter()
            .any(|&n| n == 0 || n > i32::MAX as u32)
        {
            return Err(config_error(
                "resource memory and vcores must be positive YARN integers",
            ));
        }
        Ok(())
    }

    /// Check both dimensions independently.
    pub fn fits_in(self, limit: Self) -> bool {
        self.memory_mb <= limit.memory_mb && self.vcores <= limit.vcores
    }

    pub(crate) fn remaining(self, used: Self) -> Self {
        Self::new(
            self.memory_mb.saturating_sub(used.memory_mb),
            self.vcores.saturating_sub(used.vcores),
        )
    }
}

/// Deployment targets supported by Flink's YARN cluster descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum YarnDeploymentTarget {
    /// A long-lived session to which jobs can be submitted.
    Session,
    /// A cluster dedicated to the submitted application.
    Application,
}

impl YarnDeploymentTarget {
    /// Value of the Flink `execution.target` option.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Session => "yarn-session",
            Self::Application => "yarn-application",
        }
    }
}

impl FromStr for YarnDeploymentTarget {
    type Err = RhError;

    fn from_str(value: &str) -> Result<Self> {
        match value.to_ascii_lowercase().as_str() {
            "yarn-session" => Ok(Self::Session),
            "yarn-application" => Ok(Self::Application),
            _ => Err(config_error(
                "execution.target must be yarn-session or yarn-application",
            )),
        }
    }
}

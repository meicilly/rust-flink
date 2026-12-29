use super::invalid;
use rh_common_error::{Result, RhError};
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DeploymentTarget {
    YarnSession,
    YarnApplication,
    KubernetesSession,
    KubernetesApplication,
}

impl DeploymentTarget {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::YarnSession => "yarn-session",
            Self::YarnApplication => "yarn-application",
            Self::KubernetesSession => "kubernetes-session",
            Self::KubernetesApplication => "kubernetes-application",
        }
    }

    pub fn is_application(self) -> bool {
        matches!(self, Self::YarnApplication | Self::KubernetesApplication)
    }

    pub fn is_yarn(self) -> bool {
        matches!(self, Self::YarnSession | Self::YarnApplication)
    }
}

impl fmt::Display for DeploymentTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for DeploymentTarget {
    type Err = RhError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "yarn-session" => Ok(Self::YarnSession),
            "yarn-application" => Ok(Self::YarnApplication),
            "kubernetes-session" => Ok(Self::KubernetesSession),
            "kubernetes-application" => Ok(Self::KubernetesApplication),
            _ => Err(invalid(format!("unknown deployment target '{s}'"))),
        }
    }
}

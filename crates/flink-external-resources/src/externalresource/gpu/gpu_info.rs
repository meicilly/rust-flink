use crate::ExternalResourceInfo;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{collections::BTreeMap, fmt};

/// Flink GPU indexes are strings, so a script may also return GPU UUIDs.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GpuInfo {
    properties: BTreeMap<String, String>,
}

impl GpuInfo {
    pub const PROPERTY_KEY_INDEX: &'static str = "index";

    pub fn new(index: &str) -> Result<Self> {
        let index = index.trim();
        if index.is_empty() {
            return Err(RhError::new(ErrorCode::Config, "empty GPU index"));
        }
        Ok(Self {
            properties: BTreeMap::from([(Self::PROPERTY_KEY_INDEX.into(), index.into())]),
        })
    }
}

impl ExternalResourceInfo for GpuInfo {
    fn index(&self) -> &str {
        &self.properties[Self::PROPERTY_KEY_INDEX]
    }

    fn properties(&self) -> &BTreeMap<String, String> {
        &self.properties
    }
}

impl fmt::Display for GpuInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GPU Device({})", self.index())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gpu_info_exposes_only_the_index() -> Result<()> {
        let gpu = GpuInfo::new("GPU-abc")?;
        assert_eq!(gpu.index(), "GPU-abc");
        assert_eq!(gpu.get_keys(), ["index"]);
        assert_eq!(gpu.get_property("index"), Some("GPU-abc"));
        assert_eq!(gpu.get_property("other"), None);
        assert_eq!(gpu.to_string(), "GPU Device(GPU-abc)");
        assert!(GpuInfo::new(" \t").is_err());
        Ok(())
    }
}

use super::external_resource_utils::RegistryState;
use crate::ResourceHandle;
use flink_core::AllocationID;
use parking_lot::RwLock;
use rh_common_error::{ErrorCode, Result, RhError};
use std::sync::Weak;

/// The operator's view of external resources. An unrequested type has no handles.
pub trait ExternalResourceInfoProvider: Send + Sync {
    fn get_external_resource_infos(&self, resource_name: &str) -> Result<Vec<ResourceHandle>>;
}

/// Bound to one allocation. Operators cannot select a different slot on lookup.
#[derive(Debug, Clone)]
pub struct SlotResourceProvider {
    pub(super) state: Weak<RwLock<RegistryState>>,
    pub(super) slot_index: u32,
    pub(super) allocation_id: AllocationID,
}

impl ExternalResourceInfoProvider for SlotResourceProvider {
    fn get_external_resource_infos(&self, resource_name: &str) -> Result<Vec<ResourceHandle>> {
        let state = self.state.upgrade().ok_or_else(|| {
            RhError::new(
                ErrorCode::State,
                "TaskManager resource registry has been dropped",
            )
        })?;
        let state = state.read();
        let resources = state.resources(self.slot_index, self.allocation_id)?;
        Ok(resources.get(resource_name).cloned().unwrap_or_default())
    }
}

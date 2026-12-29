use super::ResourceHandle;
use rh_common_error::Result;

/// Discovers distinct devices for one resource type on this TaskManager.
pub trait ExternalResourceDriver: Send + Sync {
    /// Request a positive amount. Only resources actually returned are available
    /// to slots, even when discovery succeeds with fewer devices than requested.
    fn retrieve_resource_info(&self, amount: i64) -> Result<Vec<ResourceHandle>>;
}

//! External resource discovery and per-slot resource handles for a TaskManager.
//!
//! Register drivers once at startup. For each ResourceManager slot assignment,
//! reserve its quotas with [ExternalResourceRegistry::allocate_slot], pass only
//! its [SlotResourceProvider] to operators, then call
//! [ExternalResourceRegistry::release_slot] when the assignment ends.
//!
//! ```
//! use flink_core::{AllocationID, ResourceID};
//! use flink_external_resources::{ExternalResourceInfoProvider, ExternalResourceRegistry, GpuDriver};
//! use flink_runtime_control::SlotAssignment;
//! use std::collections::BTreeMap;
//!
//! let slot = SlotAssignment {
//!     resource_id: ResourceID::new("tm-1"),
//!     slot_index: 0,
//!     allocation_id: AllocationID::new(),
//!     rpc_address: "local".into(),
//! };
//! let mut registry = ExternalResourceRegistry::new(slot.resource_id.clone(), 2)?;
//! let driver = GpuDriver::from_discovery_output("3,5");
//! registry.register_driver("gpu", &driver, 2)?;
//! registry.allocate_slot(&slot, &BTreeMap::from([("gpu".into(), 1)]))?;
//! let operator = registry.provider_for_slot(&slot)?;
//! let devices = operator.get_external_resource_infos("gpu")?;
//! assert_eq!(devices[0].get_property("index"), Some("3"));
//! registry.release_slot(&slot)?;
//! assert!(operator.get_external_resource_infos("gpu").is_err());
//! # Ok::<(), rh_common_error::RhError>(())
//! ```

pub mod api;
pub mod externalresource;
pub mod runtime;

pub use api::common::externalresource::{
    ExternalResourceDriver, ExternalResourceDriverFactory, ExternalResourceInfo, ResourceHandle,
};
pub use externalresource::gpu::{GpuDriver, GpuDriverFactory, GpuDriverOptions, GpuInfo};
pub use runtime::externalresource::{
    ExternalResourceInfoProvider, ExternalResourceRegistry, SlotResourceProvider,
};

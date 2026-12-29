//! `org.apache.flink.runtime.externalresource`

pub mod external_resource_info_provider;
pub mod external_resource_utils;

pub use external_resource_info_provider::{ExternalResourceInfoProvider, SlotResourceProvider};
pub use external_resource_utils::ExternalResourceRegistry;

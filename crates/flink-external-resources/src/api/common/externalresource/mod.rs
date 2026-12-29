//! `org.apache.flink.api.common.externalresource`

pub mod external_resource_driver;
pub mod external_resource_driver_factory;
pub mod external_resource_info;

pub use external_resource_driver::ExternalResourceDriver;
pub use external_resource_driver_factory::ExternalResourceDriverFactory;
pub use external_resource_info::{ExternalResourceInfo, ResourceHandle};

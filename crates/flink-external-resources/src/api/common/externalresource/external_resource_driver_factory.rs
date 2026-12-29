use super::ExternalResourceDriver;
use rh_common_config::Configuration;
use rh_common_error::Result;

/// Creates a driver from the configuration parameters of an external resource.
pub trait ExternalResourceDriverFactory: Send + Sync {
    fn create_external_resource_driver(
        &self,
        config: &Configuration,
    ) -> Result<Box<dyn ExternalResourceDriver>>;
}

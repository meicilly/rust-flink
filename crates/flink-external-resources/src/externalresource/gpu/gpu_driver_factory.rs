use super::GpuDriver;
use crate::{ExternalResourceDriver, ExternalResourceDriverFactory};
use rh_common_config::Configuration;
use rh_common_error::Result;

#[derive(Debug, Default)]
pub struct GpuDriverFactory;

impl ExternalResourceDriverFactory for GpuDriverFactory {
    fn create_external_resource_driver(
        &self,
        config: &Configuration,
    ) -> Result<Box<dyn ExternalResourceDriver>> {
        Ok(Box::new(GpuDriver::new(config)?))
    }
}

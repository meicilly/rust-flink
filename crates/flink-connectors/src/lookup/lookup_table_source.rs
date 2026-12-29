use super::{AsyncLookupFunction, LookupOptions};
use crate::common::invalid;
use rh_common_error::Result;
use std::{collections::HashSet, sync::Arc};

/// Both key and projection indices refer to the original, unprojected schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LookupContext {
    pub key_indices: Vec<usize>,
    pub projected_fields: Option<Vec<usize>>,
}

impl LookupContext {
    pub(crate) fn validate(&self, width: Option<usize>) -> Result<()> {
        if self.key_indices.is_empty()
            || self.key_indices.iter().collect::<HashSet<_>>().len() != self.key_indices.len()
        {
            return Err(invalid("lookup requires distinct, non-empty key indices"));
        }
        if let Some(width) = width {
            if self
                .key_indices
                .iter()
                .chain(self.projected_fields.iter().flatten())
                .any(|&i| i >= width)
            {
                return Err(invalid("lookup field index outside the table schema"));
            }
        }
        Ok(())
    }
}

pub trait LookupTableSource: Send + Sync {
    fn create_async_lookup_function(
        &self,
        context: &LookupContext,
    ) -> Result<Arc<dyn AsyncLookupFunction>>;

    fn lookup_options(&self) -> &LookupOptions;
}

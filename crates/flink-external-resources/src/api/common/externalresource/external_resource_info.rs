use std::{collections::BTreeMap, fmt::Debug, sync::Arc};

/// Immutable driver metadata. The index identifies one device within its resource type.
pub trait ExternalResourceInfo: Debug + Send + Sync {
    fn index(&self) -> &str;

    fn properties(&self) -> &BTreeMap<String, String>;

    fn get_property(&self, key: &str) -> Option<&str> {
        self.properties().get(key).map(String::as_str)
    }

    fn get_keys(&self) -> Vec<&str> {
        self.properties().keys().map(String::as_str).collect()
    }
}

/// A read-only handle shared by the driver, TaskManager and its operators.
pub type ResourceHandle = Arc<dyn ExternalResourceInfo>;

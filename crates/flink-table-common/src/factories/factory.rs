/// A string-valued table or format option. The canonical key takes precedence
/// over deprecated keys, which are tried in declaration order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigOption {
    pub key: String,
    pub default_value: Option<String>,
    pub description: String,
    pub deprecated_keys: Vec<String>,
}

impl ConfigOption {
    pub fn new(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            default_value: None,
            description: String::new(),
            deprecated_keys: Vec::new(),
        }
    }

    pub fn with_default(mut self, value: impl Into<String>) -> Self {
        self.default_value = Some(value.into());
        self
    }

    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = description.into();
        self
    }

    pub fn with_deprecated_keys(
        mut self,
        keys: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.deprecated_keys
            .extend(keys.into_iter().map(Into::into));
        self
    }
}

pub trait Factory: Send + Sync {
    fn factory_identifier(&self) -> &str;
    fn required_options(&self) -> Vec<ConfigOption>;
    fn optional_options(&self) -> Vec<ConfigOption>;

    fn forward_options(&self) -> Vec<ConfigOption> {
        Vec::new()
    }
}

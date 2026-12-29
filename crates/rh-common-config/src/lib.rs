//! Dotted configuration keys. Missing settings and invalid values are distinct.
use rh_common_error::{ErrorCode, Result, RhError};
use std::{collections::BTreeMap, fs, path::Path, str::FromStr};

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Configuration(BTreeMap<String, String>);

impl Configuration {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set(&mut self, key: impl Into<String>, value: impl ToString) -> Option<String> {
        self.0.insert(key.into(), value.to_string())
    }

    pub fn get_string(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }

    fn parse<T: FromStr>(&self, key: &str) -> Result<Option<T>> {
        self.get_string(key)
            .map(|v| {
                v.parse().map_err(|_| {
                    RhError::new(
                        ErrorCode::Config,
                        format!("expected {} for {key}", std::any::type_name::<T>()),
                    )
                })
            })
            .transpose()
    }

    pub fn get_u64(&self, key: &str) -> Result<Option<u64>> {
        self.parse(key)
    }
    pub fn get_usize(&self, key: &str) -> Result<Option<usize>> {
        self.parse(key)
    }
    pub fn get_bool(&self, key: &str) -> Result<Option<bool>> {
        self.parse(key)
    }

    pub fn load_toml(path: impl AsRef<Path>) -> Result<Self> {
        Self::from_toml(&fs::read_to_string(path)?)
    }

    pub fn from_toml(input: &str) -> Result<Self> {
        let table = input
            .parse::<toml::Table>()
            .map_err(|e| RhError::new(ErrorCode::Config, e.to_string()))?;
        let mut config = Self::new();
        for (key, value) in table {
            config.flatten(key, value)?;
        }
        Ok(config)
    }

    fn flatten(&mut self, key: String, value: toml::Value) -> Result<()> {
        let text = match value {
            toml::Value::Table(table) => {
                for (k, v) in table {
                    self.flatten(format!("{key}.{k}"), v)?;
                }
                return Ok(());
            }
            toml::Value::String(s) => s,
            other => other.to_string(),
        };
        if self.set(&key, text).is_some() {
            return Err(RhError::new(
                ErrorCode::Config,
                format!("ambiguous key {key}"),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn nested_settings_and_invalid_values() -> Result<()> {
        let mut config = Configuration::from_toml("[task]\nname='demo'\nslots=2\nenabled=true")?;
        assert_eq!(config.get_string("task.name"), Some("demo"));
        assert_eq!(config.get_usize("task.slots")?, Some(2));
        assert_eq!(config.get_bool("task.enabled")?, Some(true));
        assert_eq!(config.get_u64("missing")?, None);
        config.set("task.slots", -1);
        assert_eq!(
            config.get_u64("task.slots").unwrap_err().code,
            ErrorCode::Config
        );
        assert!(Configuration::from_toml("'a.b'=1\n[a]\nb=2").is_err());
        Ok(())
    }
}

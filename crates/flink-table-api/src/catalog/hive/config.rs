use super::HiveCatalog;
use crate::{
    invalid, Catalog, CatalogFactory, CatalogFactoryContext, ConfigOption, Factory, Result,
    PROPERTY_VERSION,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const HIVE_DEFAULT_DATABASE: &str = "default";

/// A local metastore uses an explicit JSON file or hive-metastore.json under
/// the warehouse (falling back to the Hive configuration directory). Without
/// a directory, file or remote endpoint the catalog is isolated in memory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HiveCatalogConfig {
    pub default_database: String,
    pub hive_conf_dir: Option<PathBuf>,
    pub hadoop_conf_dir: Option<PathBuf>,
    pub hive_version: Option<String>,
    /// Comma-separated thrift://host:port endpoints in connection order.
    pub metastore_uris: Option<String>,
    pub warehouse: Option<PathBuf>,
    pub metadata_path: Option<PathBuf>,
}

impl Default for HiveCatalogConfig {
    fn default() -> Self {
        Self {
            default_database: HIVE_DEFAULT_DATABASE.into(),
            hive_conf_dir: None,
            hadoop_conf_dir: None,
            hive_version: None,
            metastore_uris: None,
            warehouse: None,
            metadata_path: None,
        }
    }
}

impl HiveCatalogConfig {
    pub fn with_default_database(mut self, name: impl Into<String>) -> Self {
        self.default_database = name.into();
        self
    }

    pub fn with_metadata_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.metadata_path = Some(path.into());
        self
    }

    pub fn with_warehouse(mut self, path: impl Into<PathBuf>) -> Self {
        self.warehouse = Some(path.into());
        self
    }

    pub fn with_hive_conf_dir(mut self, path: impl Into<PathBuf>) -> Self {
        self.hive_conf_dir = Some(path.into());
        self
    }

    pub fn with_metastore_uris(mut self, uris: impl Into<String>) -> Self {
        self.metastore_uris = Some(uris.into());
        self
    }

    pub(super) fn validate(&self) -> Result<()> {
        if self.default_database.trim().is_empty() {
            return Err(invalid("default-database cannot be empty"));
        }
        if self
            .hive_version
            .as_ref()
            .is_some_and(|v| v.trim().is_empty())
        {
            return Err(invalid("hive-version cannot be empty"));
        }
        if self.metastore_uris.is_some() && self.metadata_path.is_some() {
            return Err(invalid(
                "cannot combine metastore-uris with local metadata-path",
            ));
        }
        for (key, path) in [
            ("hive-conf-dir", &self.hive_conf_dir),
            ("hadoop-conf-dir", &self.hadoop_conf_dir),
            ("warehouse", &self.warehouse),
            ("metadata-path", &self.metadata_path),
        ] {
            if path
                .as_ref()
                .is_some_and(|p| p.as_os_str().as_encoded_bytes().trim_ascii().is_empty())
            {
                return Err(invalid(format!("{key} cannot be empty")));
            }
        }
        Ok(())
    }

    pub(super) fn local_path(&self) -> Result<Option<PathBuf>> {
        fn local(path: &Path) -> Result<PathBuf> {
            match path.to_str() {
                Some(uri) if uri.starts_with("file:///") => Ok(uri["file://".len()..].into()),
                Some(uri) if uri.contains("://") => {
                    Err(invalid(format!("expected a local file path, got '{uri}'")))
                }
                _ => Ok(path.to_owned()),
            }
        }
        if let Some(path) = &self.metadata_path {
            return local(path).map(Some);
        }
        self.warehouse
            .as_ref()
            .or(self.hive_conf_dir.as_ref())
            .map(|dir| Ok(local(dir)?.join("hive-metastore.json")))
            .transpose()
    }
}

#[derive(Debug, Default)]
pub struct HiveCatalogFactory;

impl Factory for HiveCatalogFactory {
    fn factory_identifier(&self) -> &str {
        "hive"
    }

    fn required_options(&self) -> Vec<ConfigOption> {
        vec![]
    }

    fn optional_options(&self) -> Vec<ConfigOption> {
        vec![
            ConfigOption::new("default-database").with_default(HIVE_DEFAULT_DATABASE),
            ConfigOption::new("hive-conf-dir"),
            ConfigOption::new("hadoop-conf-dir"),
            ConfigOption::new("hive-version"),
            ConfigOption::new("metastore-uris"),
            ConfigOption::new("warehouse"),
            ConfigOption::new("metadata-path").with_deprecated_keys(["local-metadata-path"]),
            ConfigOption::new(PROPERTY_VERSION),
        ]
    }
}

impl CatalogFactory for HiveCatalogFactory {
    fn create_catalog(&self, context: &CatalogFactoryContext) -> Result<Arc<dyn Catalog>> {
        let options = context.options();
        let config = HiveCatalogConfig {
            default_database: options
                .get("default-database")
                .cloned()
                .unwrap_or_else(|| HIVE_DEFAULT_DATABASE.into()),
            hive_conf_dir: options.get("hive-conf-dir").map(PathBuf::from),
            hadoop_conf_dir: options.get("hadoop-conf-dir").map(PathBuf::from),
            hive_version: options.get("hive-version").cloned(),
            metastore_uris: options.get("metastore-uris").cloned(),
            warehouse: options.get("warehouse").map(PathBuf::from),
            metadata_path: options.get("metadata-path").map(PathBuf::from),
        };
        Ok(Arc::new(HiveCatalog::new(context.name(), config)?))
    }
}

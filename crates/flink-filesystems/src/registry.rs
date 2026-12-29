use crate::{path::scheme_name, poisoned, FileSystem, LocalFileSystem, MemoryFileSystem, Path};
use crate::{
    OssConfig, OssFileSystemFactory, S3Config, S3FileSystemFactory, TlsConfig, WebHdfsConfig,
    WebHdfsFileSystemFactory,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
};

/// A plugin can choose a client by authority and share it across resolutions.
pub trait FileSystemFactory: Send + Sync {
    fn create(&self, path: &Path) -> Result<Arc<dyn FileSystem>>;
}

struct Builtin(Arc<dyn FileSystem>);

impl FileSystemFactory for Builtin {
    fn create(&self, _: &Path) -> Result<Arc<dyn FileSystem>> {
        Ok(self.0.clone())
    }
}

pub struct FileSystemRegistry {
    factories: RwLock<HashMap<String, Arc<dyn FileSystemFactory>>>,
}

impl Default for FileSystemRegistry {
    fn default() -> Self {
        let mut factories: HashMap<String, Arc<dyn FileSystemFactory>> = HashMap::new();
        factories.insert("file".into(), Arc::new(Builtin(Arc::new(LocalFileSystem))));
        factories.insert(
            "mem".into(),
            Arc::new(Builtin(Arc::new(MemoryFileSystem::default()))),
        );
        Self {
            factories: RwLock::new(factories),
        }
    }
}

impl FileSystemRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// The default registry contains only file:// and mem://.
    pub fn with_defaults() -> Self {
        Self::default()
    }

    /// Register hdfs://, webhdfs:// and swebhdfs://, using system roots for HTTPS.
    pub fn register_hdfs(&self, config: WebHdfsConfig) -> Result<()> {
        self.install_hdfs(WebHdfsFileSystemFactory::new(config))
    }

    /// Register all WebHDFS schemes with a shared, validated TLS configuration.
    pub fn register_hdfs_with_tls(&self, config: WebHdfsConfig, tls: TlsConfig) -> Result<()> {
        self.install_hdfs(WebHdfsFileSystemFactory::with_tls(config, tls)?)
    }

    fn install_hdfs(&self, factory: WebHdfsFileSystemFactory) -> Result<()> {
        let factory = Arc::new(factory);
        let mut factories = self.factories.write().map_err(poisoned)?;
        for scheme in ["hdfs", "webhdfs", "swebhdfs"] {
            factories.insert(scheme.into(), factory.clone());
        }
        Ok(())
    }

    /// Install both S3 URI spellings together, preserving the resolved scheme.
    pub fn register_s3(&self, config: S3Config) -> Result<()> {
        let factory = Arc::new(S3FileSystemFactory::new(config));
        let mut factories = self.factories.write().map_err(poisoned)?;
        factories.insert("s3".into(), factory.clone());
        factories.insert("s3a".into(), factory);
        Ok(())
    }

    pub fn register_oss(&self, config: OssConfig) -> Result<()> {
        self.register_factory("oss", Arc::new(OssFileSystemFactory::new(config)))?;
        Ok(())
    }

    /// Replace the factory for a scheme and return the previous registration.
    /// Already resolved handles keep their original filesystem.
    pub fn register_factory(
        &self,
        scheme: &str,
        factory: Arc<dyn FileSystemFactory>,
    ) -> Result<Option<Arc<dyn FileSystemFactory>>> {
        let key = scheme_name(scheme)?;
        Ok(self
            .factories
            .write()
            .map_err(poisoned)?
            .insert(key, factory))
    }

    pub fn unregister_factory(&self, scheme: &str) -> Result<Option<Arc<dyn FileSystemFactory>>> {
        let key = scheme_name(scheme)?;
        Ok(self.factories.write().map_err(poisoned)?.remove(&key))
    }

    pub fn get_for_uri(&self, uri: &str) -> Result<Arc<dyn FileSystem>> {
        self.resolve(uri).map(|(fs, _)| fs)
    }

    /// Parse once and return both the client and the path it should operate on.
    pub fn resolve(&self, uri: &str) -> Result<(Arc<dyn FileSystem>, Path)> {
        let path = Path::parse(uri)?;
        let scheme = path.scheme();
        // Never run plugin code under the registry lock.
        let factory = self
            .factories
            .read()
            .map_err(poisoned)?
            .get(scheme)
            .cloned();
        let factory = factory.ok_or_else(|| {
            RhError::new(
                ErrorCode::Config,
                format!(
                    "no factory registered for {scheme}://. Install a plugin with register_factory"
                ),
            )
        })?;
        let fs = factory.create(&path)?;
        path.ensure_scheme(fs.scheme())?;
        Ok((fs, path))
    }
}

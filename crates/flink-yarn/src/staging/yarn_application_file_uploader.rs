//! Application staging transactions and read-only resource registration.
use super::{LocalResource, LocalResources, ResourceType, Visibility};
use crate::{config_error, nonempty, state_error, ApplicationId};
use flink_filesystems::{FileStatus, FileSystem, FileSystemRegistry, Path, WriteMode};
use rh_common_error::Result;
use std::sync::Arc;

const MARKER: &str = ".flink-yarn-owner";

/// Source of a single container resource. Only uploads belong to the transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum YarnResourceSource {
    /// Publish an in-memory payload under the application directory.
    Bytes(Vec<u8>),
    /// Copy a local path or `file://` URI into the application directory.
    LocalPath(String),
    /// Reference an existing file in any registered filesystem in place.
    RemoteUri(String),
}

/// Reject paths that could escape staging or replace the ownership marker.
pub(crate) fn validate_key(key: &str) -> Result<()> {
    nonempty("resource key", key)?;
    if key.contains(['\\', ':'])
        || key
            .split('/')
            .any(|name| matches!(name, "" | "." | ".." | MARKER))
    {
        return Err(config_error(format!("unsafe resource key: {key}")));
    }
    Ok(())
}

/// Return a safe, container-relative basename.
pub(crate) fn file_name(path: &Path) -> Result<&str> {
    let name = path
        .path()
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or_default();
    validate_key(name)?;
    Ok(name)
}

/// Owns one staging transaction. Dropping it rolls back all uploads unless
/// [`commit`](Self::commit) has transferred ownership to the application.
pub struct YarnApplicationFileUploader<'a> {
    registry: &'a FileSystemRegistry,
    fs: Arc<dyn FileSystem>,
    id: ApplicationId,
    directory: Path,
    resources: LocalResources,
    open: bool,
}

/// Compatibility name for the application-scoped staging transaction.
pub type StagingDirectory<'a> = YarnApplicationFileUploader<'a>;

impl<'a> YarnApplicationFileUploader<'a> {
    /// Reserve `<root>/.flink/<application-id>`. Refuse to adopt existing data.
    pub fn new(registry: &'a FileSystemRegistry, root: &str, id: ApplicationId) -> Result<Self> {
        let (fs, base) = registry.resolve(root)?;
        let directory = base.join(&format!(".flink/{id}"))?;
        if fs.exists(&directory)? {
            return Err(state_error(format!(
                "staging directory already exists: {directory}"
            )));
        }
        // NoOverwrite also arbitrates concurrent attempts that both saw a missing directory.
        fs.write_atomic(
            &directory.join(MARKER)?,
            id.to_string().as_bytes(),
            WriteMode::NoOverwrite,
        )?;
        Ok(Self {
            registry,
            fs,
            id,
            directory,
            resources: LocalResources::new(),
            open: true,
        })
    }

    /// Directory shared by the AM and its TaskManagers.
    pub fn application_dir(&self) -> &Path {
        &self.directory
    }

    /// All resources uploaded or registered so far.
    pub fn local_resources(&self) -> &LocalResources {
        &self.resources
    }

    fn check_key(&self, key: &str, is_dir: bool) -> Result<()> {
        if !self.open {
            return Err(state_error("staging transaction is closed"));
        }
        validate_key(key)?;
        if self.resources.contains_key(key) {
            return Err(config_error(format!("duplicate resource key: {key}")));
        }
        // A read-only reference has no entry in the staging filesystem. Check
        // both directions of file/directory conflicts in the localization map.
        if key
            .match_indices('/')
            .any(|(end, _)| self.resources.contains_key(&key[..end]))
        {
            return Err(config_error(format!("resource parent is a file: {key}")));
        }
        if !is_dir {
            let prefix = format!("{key}/");
            if self
                .resources
                .range(prefix.clone()..)
                .next()
                .is_some_and(|(name, _)| name.starts_with(&prefix))
            {
                return Err(config_error(format!("resource key is a directory: {key}")));
            }
        }
        Ok(())
    }

    /// Stage one local payload or reference an existing remote file in place.
    /// Select the source explicitly so a shared URI is never copied by accident.
    pub fn register_single_local_resource(
        &mut self,
        key: &str,
        source: &YarnResourceSource,
        visibility: Visibility,
        resource_type: ResourceType,
    ) -> Result<LocalResource> {
        match source {
            YarnResourceSource::Bytes(bytes) => {
                self.upload_bytes(key, bytes, visibility, resource_type)
            }
            YarnResourceSource::LocalPath(path) => {
                if Path::parse(path)?.scheme() != "file" {
                    return Err(config_error("expected a local file path"));
                }
                self.upload_file(key, path, visibility, resource_type)
            }
            YarnResourceSource::RemoteUri(uri) => {
                self.register_remote_resource(key, uri, visibility, resource_type)
            }
        }
    }

    /// Verify and record an existing file without uploading it or taking ownership.
    pub fn register_remote_resource(
        &mut self,
        key: &str,
        source: &str,
        visibility: Visibility,
        resource_type: ResourceType,
    ) -> Result<LocalResource> {
        self.check_key(key, false)?;
        let (fs, path) = self.registry.resolve(source)?;
        let resource =
            LocalResource::inspect(key, fs.as_ref(), &path, None, visibility, resource_type)?;
        Ok(self.record(resource))
    }

    fn record(&mut self, resource: LocalResource) -> LocalResource {
        self.resources
            .insert(resource.resource_key.clone(), resource.clone());
        resource
    }

    /// Publish generated configuration, JAR or executable bytes atomically.
    pub fn upload_bytes(
        &mut self,
        key: &str,
        data: &[u8],
        visibility: Visibility,
        resource_type: ResourceType,
    ) -> Result<LocalResource> {
        self.check_key(key, false)?;
        let dst = self.directory.join(key)?;
        self.fs.write_atomic(&dst, data, WriteMode::NoOverwrite)?;
        let resource = LocalResource::inspect(
            key,
            self.fs.as_ref(),
            &dst,
            Some(data),
            visibility,
            resource_type,
        )?;
        Ok(self.record(resource))
    }

    /// Copy a local path or registered filesystem URI into this application.
    pub fn upload_file(
        &mut self,
        key: &str,
        source: &str,
        visibility: Visibility,
        resource_type: ResourceType,
    ) -> Result<LocalResource> {
        self.check_key(key, false)?;
        let (fs, path) = self.registry.resolve(source)?;
        let bytes = fs.read(&path)?;
        self.upload_bytes(key, &bytes, visibility, resource_type)
    }

    /// Ship a file or a tree, preserving its top-level name and subdirectories.
    pub fn ship(&mut self, source: &str, kind: ResourceType) -> Result<()> {
        let (fs, path) = self.registry.resolve(source)?;
        let status = fs.stat(&path)?;
        if status.is_dir && kind != ResourceType::File {
            return Err(config_error("an archive resource must be a file"));
        }
        self.walk(
            fs.as_ref(),
            status,
            file_name(&path)?.to_owned(),
            kind,
            false,
        )
    }

    /// Register pre-uploaded libraries in place. Cleanup never touches the source.
    pub fn register_provided_directory(&mut self, source: &str, key: &str) -> Result<()> {
        let (fs, path) = self.registry.resolve(source)?;
        let status = fs.stat(&path)?;
        if !status.is_dir {
            return Err(config_error(format!("expected library directory: {path}")));
        }
        self.walk(
            fs.as_ref(),
            status,
            key.to_owned(),
            ResourceType::File,
            true,
        )
    }

    fn walk(
        &mut self,
        fs: &dyn FileSystem,
        status: FileStatus,
        key: String,
        kind: ResourceType,
        provided: bool,
    ) -> Result<()> {
        self.check_key(&key, status.is_dir)?;
        if status.is_dir {
            // Bound recursion on filesystems that follow symbolic links.
            if key.split('/').count() > 128 || status.path == self.directory {
                return Err(config_error(format!(
                    "recursive staging source: {}",
                    status.path
                )));
            }
            for child in fs.list_status(&status.path)? {
                let child_key = format!("{key}/{}", file_name(&child.path)?);
                self.walk(fs, child, child_key, kind, provided)?;
            }
        } else if provided {
            let resource =
                LocalResource::inspect(&key, fs, &status.path, None, Visibility::Public, kind)?;
            self.record(resource);
        } else {
            let bytes = fs.read(&status.path)?;
            self.upload_bytes(&key, &bytes, Visibility::Application, kind)?;
        }
        Ok(())
    }

    /// Leave resources in place after a successful submission.
    pub fn commit(mut self) {
        self.open = false;
    }

    /// Roll back once. Later calls are harmless and cannot delete a new owner.
    pub fn cleanup(&mut self) -> Result<()> {
        if self.open {
            Self::delete_owned(self.fs.as_ref(), &self.directory, self.id)?;
            self.open = false;
            self.resources.clear();
        }
        Ok(())
    }

    /// Clean up a committed application after the RM confirms termination.
    /// Only an application directory with our matching marker can be removed.
    pub fn cleanup_application(
        registry: &FileSystemRegistry,
        root: &str,
        id: ApplicationId,
    ) -> Result<()> {
        let (fs, base) = registry.resolve(root)?;
        let dir = base.join(&format!(".flink/{id}"))?;
        Self::delete_owned(fs.as_ref(), &dir, id)
    }

    fn delete_owned(fs: &dyn FileSystem, dir: &Path, id: ApplicationId) -> Result<()> {
        if fs.exists(dir)? {
            let marker = dir.join(MARKER)?;
            if !fs.exists(&marker)? || fs.read(&marker)? != id.to_string().as_bytes() {
                return Err(state_error(format!("unowned staging directory: {dir}")));
            }
            fs.delete(dir, true)?;
        }
        Ok(())
    }
}

impl Drop for YarnApplicationFileUploader<'_> {
    fn drop(&mut self) {
        if let Err(error) = self.cleanup() {
            tracing::warn!(%error, directory = %self.directory, "failed to roll back YARN staging");
        }
    }
}

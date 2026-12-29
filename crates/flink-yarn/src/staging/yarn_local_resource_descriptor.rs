//! YARN resource metadata and content verification.
use flink_filesystems::{FileSystem, FileSystemRegistry, Path};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Which NodeManager cache can reuse a localized resource.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Visibility {
    /// Shared across all users, for public, pre-provisioned libraries.
    Public,
    /// Shared only within a user account.
    Private,
    /// Scoped to this application.
    Application,
}

/// Action taken by YARN during localization.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ResourceType {
    /// A regular file, including a JAR or native executable.
    File,
    /// Extract the archive before launch.
    Archive,
    /// YARN pattern-based JAR localization.
    Pattern,
}

/// YARN local resource descriptor with an extra transport integrity checksum.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalResource {
    /// Relative path inside the container.
    pub resource_key: String,
    /// URI of the published file.
    #[serde(rename = "path")]
    pub remote_path: String,
    /// Byte length on the destination filesystem.
    pub size: u64,
    /// Destination modification time in Unix milliseconds.
    #[serde(rename = "modificationTime")]
    pub timestamp: i64,
    /// IEEE CRC-32 of the bytes at the registered URI.
    pub checksum: u32,
    /// Localization cache policy.
    pub visibility: Visibility,
    /// Localization operation.
    pub resource_type: ResourceType,
}

/// Flink name for the serialized local resource.
pub type YarnLocalResourceDescriptor = LocalResource;

/// Deterministic map keyed by container-relative resource names.
pub type LocalResources = BTreeMap<String, LocalResource>;

impl LocalResource {
    /// Read the published file once, rejecting metadata changes during the read.
    pub(super) fn inspect(
        key: &str,
        fs: &dyn FileSystem,
        path: &Path,
        expected: Option<&[u8]>,
        visibility: Visibility,
        resource_type: ResourceType,
    ) -> Result<Self> {
        let status = fs.stat(path)?;
        if status.is_dir || status.modified_time_ms < 0 {
            return Err(verification_error(path));
        }
        let bytes = fs.read(path)?;
        if status.len != bytes.len() as u64
            || expected.is_some_and(|data| data != bytes)
            || fs.stat(path)? != status
        {
            return Err(verification_error(path));
        }
        Ok(Self {
            resource_key: key.to_owned(),
            remote_path: path.to_string(),
            size: status.len,
            timestamp: status.modified_time_ms,
            checksum: crc32(&bytes),
            visibility,
            resource_type,
        })
    }

    /// Detect stale metadata, truncation or changed bytes before localization.
    pub fn verify(&self, registry: &FileSystemRegistry) -> Result<()> {
        let (fs, path) = registry.resolve(&self.remote_path)?;
        let current = Self::inspect(
            &self.resource_key,
            fs.as_ref(),
            &path,
            None,
            self.visibility,
            self.resource_type,
        )?;
        if current.size != self.size
            || current.timestamp != self.timestamp
            || current.checksum != self.checksum
        {
            return Err(verification_error(&path));
        }
        Ok(())
    }
}

fn verification_error(path: &Path) -> RhError {
    RhError::new(
        ErrorCode::Io,
        format!("resource verification failed: {path}"),
    )
}

// Reflected IEEE CRC-32, also used by the workspace's storage formats.
fn crc32(data: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0; 256];
        let mut i = 0;
        while i < table.len() {
            let mut entry = i as u32;
            let mut bit = 0;
            while bit < 8 {
                entry = (entry >> 1) ^ if entry & 1 == 1 { 0xedb8_8320 } else { 0 };
                bit += 1;
            }
            table[i] = entry;
            i += 1;
        }
        table
    };
    !data.iter().fold(!0u32, |crc, &b| {
        (crc >> 8) ^ TABLE[(crc as u8 ^ b) as usize]
    })
}

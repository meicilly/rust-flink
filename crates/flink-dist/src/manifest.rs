use crate::{
    checksum::crc32,
    config::{validate_identifier, DistributionConfig},
    invalid, io_error,
    paths::{basename, directory, regular_file, validate_component},
    scripts::SCRIPTS,
    DIRECTORIES, MANIFEST,
};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, Metadata},
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

/// A regular file relative to the root, with a lowercase IEEE CRC-32 digest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestFileEntry {
    pub path: String,
    pub size_bytes: u64,
    pub crc32: String,
    pub executable: bool,
}

/// Inventory of a release. Scripts and binaries are basenames in bin/ and
/// lib/ respectively. The manifest excludes itself to avoid a circular digest.
/// CRC-32 detects accidental corruption and provides no publisher authentication.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DistributionManifest {
    pub name: String,
    pub version: String,
    pub rust_flink_version: String,
    pub flink_compat_version: String,
    pub created_at_epoch_secs: u64,
    pub root_dir_name: String,
    pub scripts: Vec<String>,
    pub binaries: Vec<String>,
    pub files: Vec<ManifestFileEntry>,
}

impl DistributionManifest {
    pub(crate) fn build(
        root: &Path,
        root_dir_name: &str,
        config: &DistributionConfig,
        binaries: Vec<String>,
    ) -> Result<Self> {
        let mut files = Vec::new();
        for (path, meta) in inventory(root)? {
            let executable = path.starts_with("bin/")
                || path
                    .strip_prefix("lib/")
                    .is_some_and(|name| binaries.iter().any(|b| b == name));
            files.push(ManifestFileEntry {
                size_bytes: meta.len(),
                crc32: digest(&root.join(&path))?,
                path,
                executable,
            });
        }
        Ok(Self {
            name: config.distribution_name.clone(),
            version: config.version.clone(),
            rust_flink_version: config.rust_flink_version.clone(),
            flink_compat_version: config.flink_compat_version.clone(),
            created_at_epoch_secs: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|e| RhError::new(ErrorCode::Internal, e.to_string()))?
                .as_secs(),
            root_dir_name: root_dir_name.to_owned(),
            scripts: SCRIPTS.iter().map(|s| s.to_string()).collect(),
            binaries,
            files,
        })
    }

    /// Deserialize the manifest at the given distribution root without
    /// verifying the payload. Use verify_directory before trusting its contents.
    pub fn read_from(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref();
        directory(root)?;
        let path = root.join(MANIFEST);
        regular_file(&path)?;
        serde_json::from_slice(&fs::read(&path)?).map_err(|e| {
            RhError::new(
                ErrorCode::Serialization,
                format!("invalid {}: {e}", path.display()),
            )
        })
    }

    pub(crate) fn write_to(&self, root: &Path) -> Result<()> {
        let mut json = serde_json::to_vec_pretty(self)
            .map_err(|e| RhError::new(ErrorCode::Serialization, e.to_string()))?;
        json.push(b'\n');
        fs::write(root.join(MANIFEST), json)?;
        Ok(())
    }

    /// Verify a clean distribution, including the required layout, file set,
    /// sizes, checksums and (on Unix) executable permissions. Never follow a
    /// path from JSON until it has matched a regular file in the inventory.
    pub fn verify_directory(&self, root: impl AsRef<Path>) -> Result<()> {
        let root = root.as_ref();
        validate_component(&self.root_dir_name)?;
        for (field, value) in [
            ("name", &self.name),
            ("version", &self.version),
            ("rust_flink_version", &self.rust_flink_version),
            ("flink_compat_version", &self.flink_compat_version),
        ] {
            validate_identifier(field, value)?;
        }
        if self.scripts.len() != SCRIPTS.len()
            || SCRIPTS
                .iter()
                .any(|s| !self.scripts.iter().any(|listed| listed == s))
        {
            return Err(invalid("manifest must list all seven launcher scripts"));
        }
        let mut programs: BTreeSet<_> = SCRIPTS.iter().map(|s| format!("bin/{s}")).collect();
        for name in &self.binaries {
            validate_identifier("binary", name)?;
            if !programs.insert(format!("lib/{name}")) {
                return Err(invalid(format!("duplicate binary {name}")));
            }
        }

        let mut actual = inventory(root)?;
        regular_file(&root.join(MANIFEST))?;
        for required in ["VERSION", "conf/config.yaml"]
            .into_iter()
            .chain(programs.iter().map(String::as_str))
        {
            if !actual.contains_key(required) {
                return Err(io_error(format!("missing required file: {required}")));
            }
        }
        for entry in &self.files {
            let path = &entry.path;
            let meta = actual.remove(path).ok_or_else(|| {
                io_error(format!(
                    "missing, duplicate or unsafe manifest file: {path}"
                ))
            })?;
            if meta.len() != entry.size_bytes {
                return Err(io_error(format!(
                    "size mismatch for {path}: expected {}, found {}",
                    entry.size_bytes,
                    meta.len()
                )));
            }
            if programs.contains(path) && !entry.executable {
                return Err(invalid(format!("manifest must mark {path} executable")));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if entry.executable && meta.permissions().mode() & 0o111 == 0 {
                    return Err(io_error(format!("{path} is not executable")));
                }
            }
            if digest(&root.join(path))? != entry.crc32 {
                return Err(io_error(format!("CRC-32 checksum mismatch for {path}")));
            }
        }
        if let Some(path) = actual.keys().next() {
            return Err(invalid(format!("file not listed in manifest: {path}")));
        }
        if fs::read_to_string(root.join("VERSION"))? != format!("{}\n", self.version) {
            return Err(invalid("VERSION does not match manifest version"));
        }
        Ok(())
    }
}

fn digest(path: &Path) -> Result<String> {
    File::open(path)
        .and_then(crc32)
        .map_err(|e| io_error(format!("{}: {e}", path.display())))
}

/// The release has exactly two levels. Reject links, special files and
/// untracked directories before tar is allowed to recurse over the tree.
fn inventory(root: &Path) -> Result<BTreeMap<String, Metadata>> {
    directory(root)?;
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(root)? {
        let path = entry?.path();
        let name = basename(&path)?;
        if !DIRECTORIES.contains(&name) && !matches!(name, "VERSION" | MANIFEST) {
            return Err(invalid(format!("unexpected distribution entry: {name}")));
        }
    }
    files.insert("VERSION".into(), regular_file(&root.join("VERSION"))?);
    for dir in DIRECTORIES {
        let path = root.join(dir);
        directory(&path)?;
        for child in fs::read_dir(path)? {
            let child = child?.path();
            files.insert(
                format!("{dir}/{}", basename(&child)?),
                regular_file(&child)?,
            );
        }
    }
    Ok(files)
}

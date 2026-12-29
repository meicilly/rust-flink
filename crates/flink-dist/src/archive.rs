use crate::{
    invalid, io_error,
    paths::{
        basename, check_target, directory, output_path, regular_file, validate_component,
        StagingDir,
    },
    DistributionManifest,
};
use rh_common_error::Result;
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

/// Result of packing a verified distribution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchiveInfo {
    pub archive_path: PathBuf,
    pub root_dir_name: String,
    pub size_bytes: u64,
}

/// Standard tar+gzip archives with a single directory at the top level.
/// Requires the system tar command with gzip support.
pub struct DistributionArchive;

impl DistributionArchive {
    /// Pack only a complete, verified release. The output must be outside it.
    pub fn pack_tar_gz(
        dist_dir: impl AsRef<Path>,
        archive_path: impl AsRef<Path>,
    ) -> Result<ArchiveInfo> {
        let dist_dir = dist_dir.as_ref();
        directory(dist_dir)?;
        let root = dist_dir.canonicalize()?;
        let manifest = Self::verify_extracted(&root)?;
        let archive_path = output_path(archive_path.as_ref())?;
        if archive_path.starts_with(&root) {
            return Err(invalid("archive output must be outside the distribution"));
        }
        if archive_path.is_symlink() || archive_path.try_exists()? {
            regular_file(&archive_path)?;
        }
        let stage = StagingDir::beside(&archive_path)?;
        let archive = stage.path.join("release.tar.gz");
        tar(command()
            .arg("-czf")
            .arg(&archive)
            .arg("-C")
            .arg(
                root.parent()
                    .ok_or_else(|| invalid("missing distribution parent"))?,
            )
            .arg("--")
            .arg(&manifest.root_dir_name))?;
        let size_bytes = regular_file(&archive)?.len();
        fs::rename(archive, &archive_path)?;
        Ok(ArchiveInfo {
            archive_path,
            root_dir_name: manifest.root_dir_name,
            size_bytes,
        })
    }

    /// Extract to a new or empty destination. Unsafe members and invalid
    /// releases are rejected before any files are published to the destination.
    pub fn extract_tar_gz(
        archive_path: impl AsRef<Path>,
        dest_dir: impl AsRef<Path>,
    ) -> Result<PathBuf> {
        let archive_path = archive_path.as_ref();
        regular_file(archive_path)?;
        let archive = archive_path.canonicalize()?;
        let dest = output_path(dest_dir.as_ref())?;
        check_target(&dest, false)?;
        let name = inspect_archive(&archive)?;
        let stage = StagingDir::beside(&dest)?;
        let unpacked = stage.path.join("unpacked");
        fs::create_dir(&unpacked)?;
        tar(command()
            .arg("-xzf")
            .arg(&archive)
            .args([
                "--no-same-owner",
                "--no-same-permissions",
                "--keep-old-files",
            ])
            .arg("-C")
            .arg(&unpacked))?;
        Self::verify_extracted(unpacked.join(&name))?;
        stage.publish(&unpacked, &dest, false)?;
        Ok(dest.join(name))
    }

    /// Read the on-disk manifest and check the complete unpacked release.
    pub fn verify_extracted(extracted_root: impl AsRef<Path>) -> Result<DistributionManifest> {
        let root = extracted_root.as_ref();
        let manifest = DistributionManifest::read_from(root)?;
        if manifest.root_dir_name != basename(root)? {
            return Err(invalid(
                "distribution root does not match manifest root_dir_name",
            ));
        }
        manifest.verify_directory(root)?;
        Ok(manifest)
    }
}

fn command() -> Command {
    let mut command = Command::new("tar");
    command.env_remove("TAR_OPTIONS").env_remove("GZIP");
    command
}

fn tar(command: &mut Command) -> Result<Vec<u8>> {
    let output = command
        .output()
        .map_err(|e| io_error(format!("cannot run tar: {e}")))?;
    if !output.status.success() {
        return Err(io_error(format!(
            "tar failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(output.stdout)
}

fn inspect_archive(archive: &Path) -> Result<String> {
    // Use the plain listing for names: splitting verbose metadata on
    // whitespace would lose spaces in filenames and depend on tar's dialect.
    let listing = tar(command().arg("-tzf").arg(archive))?;
    let listing = std::str::from_utf8(&listing).map_err(|_| invalid("non-UTF-8 archive entry"))?;
    let root = archive_root(listing)?;

    // Only inspect the type flag of the verbose listing. In particular,
    // disallow symlinks and hard links before tar creates any archive members.
    let types = tar(command().arg("-tvzf").arg(archive))?;
    for entry in types.split(|&b| b == b'\n').filter(|s| !s.is_empty()) {
        if !matches!(entry[0], b'-' | b'd') {
            return Err(invalid(
                "archive may contain only regular files and directories",
            ));
        }
    }
    Ok(root.to_owned())
}

fn archive_root(listing: &str) -> Result<&str> {
    let mut root = None;
    for line in listing.lines() {
        let name = line.strip_suffix('/').unwrap_or(line);
        for part in name.split('/') {
            validate_component(part)?;
        }
        let first = name.split_once('/').map_or(name, |(first, _)| first);
        if *root.get_or_insert(first) != first {
            return Err(invalid("archive must contain a single root directory"));
        }
    }
    root.ok_or_else(|| invalid("empty distribution archive"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archive_members_must_stay_beneath_one_root() {
        assert_eq!(archive_root("a b/\na b/lib/test file\n").unwrap(), "a b");
        for bad in [
            "",
            "/absolute",
            "../release",
            "release/../escape",
            "release/./file",
            "release//file",
            "release/dir\\file",
            "C:/file",
            "a/\nb/file",
        ] {
            assert!(archive_root(bad).is_err(), "{bad:?}");
        }
    }
}

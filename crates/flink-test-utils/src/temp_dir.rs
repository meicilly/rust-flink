//! Isolated local storage for tests.
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsPath, LocalFileSystem};
use std::{
    ffi::OsStr,
    fs,
    path::{absolute, Component, Path},
};
use uuid::Uuid;

#[derive(Debug)]
#[must_use = "dropping the guard recursively removes its directory"]
pub struct TempDirGuard {
    root: FsPath,
    keep: bool,
}

impl TempDirGuard {
    pub fn new(prefix: &str) -> Result<Self> {
        if Path::new(prefix).file_name() != Some(OsStr::new(prefix)) {
            return Err(RhError::new(
                ErrorCode::Config,
                "expected a single directory prefix",
            ));
        }
        let path = absolute(std::env::temp_dir())?.join(format!("{prefix}-{}", Uuid::new_v4()));
        // Create exclusively so a guard can never take ownership of an existing directory.
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&path)?;
        Ok(Self {
            root: FsPath::new(path),
            keep: false,
        })
    }

    pub fn path(&self) -> &Path {
        self.root.as_path()
    }

    pub fn fs_path(&self) -> &FsPath {
        &self.root
    }

    /// Resolve a relative path without traversing parent directories or symlinks.
    pub fn child(&self, relative: impl AsRef<Path>) -> Result<FsPath> {
        let mut path = self.path().to_owned();
        for component in relative.as_ref().components() {
            let Component::Normal(name) = component else {
                return Err(RhError::new(
                    ErrorCode::Config,
                    "expected a relative child path",
                ));
            };
            path.push(name);
            if path.is_symlink() {
                return Err(RhError::new(ErrorCode::Config, "symlink in temporary path"));
            }
        }
        if path == self.path() {
            return Err(RhError::new(ErrorCode::Config, "empty child path"));
        }
        Ok(FsPath::new(path))
    }

    /// Create parent directories and atomically publish the file.
    pub fn write_file(&self, relative: impl AsRef<Path>, data: impl AsRef<[u8]>) -> Result<FsPath> {
        let file = self.child(relative)?;
        let parent = file.as_path().parent().expect("child has a parent");
        LocalFileSystem.mkdirs(&FsPath::new(parent))?;
        LocalFileSystem.atomic_write(&file, data.as_ref())?;
        Ok(file)
    }

    /// Leave the directory in place for inspection after the test.
    pub fn keep_on_drop(&mut self) {
        self.keep = true;
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        if !self.keep {
            if let Err(error) = LocalFileSystem.delete(&self.root, true) {
                tracing::warn!(path = ?self.path(), %error, "failed to remove temporary directory");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    #[test]
    fn unique_directories_and_nested_files_are_cleaned_up() -> Result<()> {
        let first = TempDirGuard::new("flink-storage")?;
        let second = TempDirGuard::new("flink-storage")?;
        let root = first.fs_path().clone();
        assert_ne!(first.path(), second.path());
        assert_eq!(first.path(), root.as_path());
        let file = first.write_file("state/part-0", b"old contents")?;
        assert_eq!(file, first.child("state/part-0")?);
        first.write_file("state/part-0", b"new")?;
        let mut output = String::new();
        LocalFileSystem.open(&file)?.read_to_string(&mut output)?;
        assert_eq!(output, "new");
        drop(first);
        assert!(!LocalFileSystem.exists(&root)?);
        assert!(second.path().is_dir());
        Ok(())
    }

    #[test]
    fn kept_directory_survives_drop() -> Result<()> {
        let mut dir = TempDirGuard::new("flink-keep")?;
        let file = dir.write_file("result", "saved")?;
        let root = dir.fs_path().clone();
        dir.keep_on_drop();
        drop(dir);
        let contents = fs::read_to_string(file.as_path());
        LocalFileSystem.delete(&root, true)?;
        assert_eq!(contents?, "saved");
        Ok(())
    }

    #[test]
    fn rejects_paths_outside_the_guard() -> Result<()> {
        assert!(TempDirGuard::new("../flink").is_err());
        let dir = TempDirGuard::new("flink-child")?;
        assert!(dir.child("").is_err());
        assert!(dir.child(dir.path()).is_err());
        assert!(dir.write_file("../outside", b"").is_err());
        #[cfg(unix)]
        {
            let other = TempDirGuard::new("flink-other")?;
            std::os::unix::fs::symlink(other.path(), dir.path().join("link"))?;
            assert!(dir.write_file("link/outside", b"").is_err());
            assert!(!other.path().join("outside").exists());
        }
        Ok(())
    }
}

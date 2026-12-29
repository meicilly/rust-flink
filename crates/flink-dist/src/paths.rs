use crate::{invalid, io_error};
use rh_common_error::Result;
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

/// Portable, unambiguous single component for manifest and archive paths.
pub(crate) fn validate_component(value: &str) -> Result<()> {
    if value.trim().is_empty()
        || matches!(value, "." | "..")
        || value.contains(['/', '\\', ':'])
        || value.contains(char::is_control)
    {
        return Err(invalid(format!("unsafe path component {value:?}")));
    }
    Ok(())
}

pub(crate) fn basename(path: &Path) -> Result<&str> {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| invalid(format!("expected a UTF-8 filename: {}", path.display())))?;
    validate_component(name)?;
    Ok(name)
}

pub(crate) fn regular_file(path: &Path) -> Result<fs::Metadata> {
    let meta =
        fs::symlink_metadata(path).map_err(|e| io_error(format!("{}: {e}", path.display())))?;
    if !meta.is_file() {
        return Err(io_error(format!(
            "expected a regular file: {}",
            path.display()
        )));
    }
    Ok(meta)
}

pub(crate) fn directory(path: &Path) -> Result<()> {
    let meta =
        fs::symlink_metadata(path).map_err(|e| io_error(format!("{}: {e}", path.display())))?;
    if !meta.is_dir() {
        return Err(io_error(format!(
            "expected a directory: {}",
            path.display()
        )));
    }
    Ok(())
}

/// Resolve existing parents without creating anything until the target has
/// been checked. Never follow the final component when replacing a directory.
pub(crate) fn output_path(path: &Path) -> Result<PathBuf> {
    let name = basename(path)?;
    let path = std::path::absolute(path)?;
    let parent = path
        .parent()
        .ok_or_else(|| invalid("missing output parent"))?;
    let mut existing = parent;
    while !existing.try_exists()? {
        existing = existing
            .parent()
            .ok_or_else(|| invalid("missing output parent"))?;
    }
    let remaining = parent
        .strip_prefix(existing)
        .expect("ancestor of output parent");
    if remaining
        .components()
        .any(|part| part == std::path::Component::ParentDir)
    {
        return Err(invalid("cannot traverse a nonexistent output directory"));
    }
    Ok(existing.canonicalize()?.join(remaining).join(name))
}

pub(crate) fn check_target(target: &Path, overwrite: bool) -> Result<()> {
    match fs::symlink_metadata(target) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
        Ok(meta) if !meta.is_dir() => {
            return Err(invalid(format!(
                "target is not a directory: {}",
                target.display()
            )))
        }
        Ok(_) => {}
    }
    if std::env::current_dir()?.starts_with(target) {
        return Err(invalid(
            "cannot replace the working directory or its ancestors",
        ));
    }
    if !overwrite && fs::read_dir(target)?.next().transpose()?.is_some() {
        return Err(invalid(format!(
            "target directory is not empty: {}",
            target.display()
        )));
    }
    Ok(())
}

/// Keep work on the same filesystem as the output so publishing is a rename.
/// Failed writes, partial extractions and replaced trees are cleaned on drop.
pub(crate) struct StagingDir {
    pub path: PathBuf,
    keep: bool,
}

impl StagingDir {
    pub fn beside(target: &Path) -> Result<Self> {
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        fs::create_dir_all(
            target
                .parent()
                .ok_or_else(|| invalid("missing output parent"))?,
        )?;
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        loop {
            let id = SEQUENCE.fetch_add(1, Ordering::Relaxed);
            let path = target.with_file_name(format!(".flink-dist-{}-{id}", std::process::id()));
            if path == target {
                continue;
            }
            match builder.create(&path) {
                Ok(()) => return Ok(Self { path, keep: false }),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e.into()),
            }
        }
    }

    pub fn publish(mut self, source: &Path, target: &Path, overwrite: bool) -> Result<()> {
        check_target(target, overwrite)?;
        let previous = self.path.join("previous");
        let replace = overwrite && target.try_exists()?;
        if replace {
            fs::rename(target, &previous)?;
        }
        if let Err(error) = fs::rename(source, target) {
            if replace {
                if let Err(restore) = fs::rename(&previous, target) {
                    self.keep = true;
                    return Err(io_error(format!("publish failed: {error}; restore failed: {restore}. Original retained at {}", previous.display())));
                }
            }
            return Err(error.into());
        }
        Ok(())
    }
}

impl Drop for StagingDir {
    fn drop(&mut self) {
        if !self.keep {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

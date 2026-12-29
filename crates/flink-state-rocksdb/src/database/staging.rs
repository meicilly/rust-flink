//! A cut has its own local names for new SSTs. The stream factory remains
//! responsible for remote storage, including inline and non-local streams.
use super::filename;
use flink_core::OperatorID;
use rh_common_error::Result;
use rh_common_fs::FsPath;
use std::{
    collections::HashMap,
    fs::{self, File},
    io,
    path::{Path, PathBuf},
};

#[derive(Clone, Copy)]
pub(crate) enum SstStaging {
    /// Existing factories pin the live manifest directly.
    Direct,
    LinkOrCopy,
    Copy,
}

/// The snapshot owns the files until upload, cancellation or failure. Using
/// unique .sst names also lets the normal orphan sweep recover after a crash.
#[derive(Default)]
pub(super) struct StagedSsts {
    paths: HashMap<OperatorID, PathBuf>,
}

impl StagedSsts {
    pub fn capture(
        dir: &FsPath,
        files: impl Iterator<Item = OperatorID>,
        mode: SstStaging,
    ) -> Result<Self> {
        let mut staged = Self::default();
        if !matches!(mode, SstStaging::Direct) {
            for id in files {
                staged.add(dir, id, mode, |from, to| fs::hard_link(from, to))?;
            }
        }
        Ok(staged)
    }

    fn add(
        &mut self,
        dir: &FsPath,
        id: OperatorID,
        mode: SstStaging,
        link: impl FnOnce(&Path, &Path) -> io::Result<()>,
    ) -> Result<()> {
        let source = dir.join(filename(id));
        let target = dir
            .as_path()
            .join(format!("cut-{}-{id}.sst", OperatorID::new()));
        if matches!(mode, SstStaging::LinkOrCopy) && link(source.as_path(), &target).is_ok() {
            self.paths.insert(id, target);
        } else {
            // Never overwrite a collision. Register the file before copying so
            // a partial copy is also removed on error.
            let mut input = File::open(source.as_path())?;
            let mut output = File::create_new(&target)?;
            self.paths.insert(id, target);
            io::copy(&mut input, &mut output)?;
        }
        Ok(())
    }

    pub fn path(&self, id: OperatorID) -> Option<&Path> {
        self.paths.get(&id).map(PathBuf::as_path)
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.paths.values().filter_map(|p| p.file_name()?.to_str())
    }
}

impl Drop for StagedSsts {
    fn drop(&mut self) {
        for path in self.paths.values() {
            let _ = fs::remove_file(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unavailable_hard_links_fall_back_to_an_independent_copy() -> Result<()> {
        let id = OperatorID::new();
        let dir = FsPath::new(env!("CARGO_MANIFEST_DIR")).join(format!(".test-{id}"));
        fs::create_dir(dir.as_path())?;
        let source = dir.join(filename(id));
        fs::write(source.as_path(), b"immutable")?;
        let mut cut = StagedSsts::default();
        cut.add(&dir, id, SstStaging::LinkOrCopy, |_, _| {
            Err(io::ErrorKind::Unsupported.into())
        })?;
        fs::write(source.as_path(), b"mutated")?;
        assert_eq!(fs::read(cut.path(id).unwrap())?, b"immutable");
        drop(cut);
        fs::remove_file(source.as_path())?;
        fs::remove_dir(dir.as_path())?;
        Ok(())
    }
}

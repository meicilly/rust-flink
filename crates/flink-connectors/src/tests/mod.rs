use crate::*;
use flink_core::OperatorID;
use flink_filesystems::{FileSystem, FileSystemRegistry, Path, WriteMode};
use rh_common_error::{ErrorCode, Result};
use serde::{de::DeserializeOwned, Serialize};
use std::path::PathBuf;

mod file_sink;
mod file_source;
mod socket_text;

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn both(check: impl Fn(&FileSystemRegistry, &dyn FileSystem, &Path) -> Result<()>) -> Result<()> {
    let dir = std::env::temp_dir().join(format!("flink-connectors-{}", OperatorID::new()));
    std::fs::create_dir(&dir)?;
    let temp = TempDir(dir);
    #[cfg(windows)]
    let local = format!(
        "file:///{}",
        temp.0.display().to_string().replace('\\', "/")
    );
    #[cfg(not(windows))]
    let local = format!("file://{}", temp.0.display());

    let registry = FileSystemRegistry::new();
    for uri in ["mem://bucket/data", &local] {
        let (fs, root) = registry.resolve(uri)?;
        fs.mkdirs(&root)?;
        check(&registry, fs.as_ref(), &root)?;
    }
    Ok(())
}

fn roundtrip<T: Serialize + DeserializeOwned>(value: &T) -> T {
    serde_json::from_slice(&serde_json::to_vec(value).unwrap()).unwrap()
}

fn drain<T>(source: &impl Source<T>, output: &mut impl ReaderOutput<T>) -> Result<()> {
    let mut enumerator = source.create_enumerator()?;
    let mut reader = source.create_reader()?;
    enumerator.start()?;
    reader.start()?;
    loop {
        match reader.poll_next(output)? {
            InputStatus::MoreAvailable => {}
            InputStatus::NothingAvailable => {
                enumerator.handle_split_request(0)?.assign_to(&mut reader)?
            }
            InputStatus::EndOfInput => break,
        }
    }
    reader.close()?;
    enumerator.close()
}

fn read_all<T>(source: &impl Source<T>) -> Result<Vec<T>> {
    let mut output = CollectingReaderOutput::new();
    drain(source, &mut output)?;
    Ok(output.records.into_iter().map(|r| r.value).collect())
}

//! Stream contracts shared by checkpoint storage and state backends.
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, Write},
    path::{Path, PathBuf},
};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FsPath(PathBuf);

impl FsPath {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self(path.into())
    }
    pub fn as_path(&self) -> &Path {
        &self.0
    }
    pub fn join(&self, child: impl AsRef<Path>) -> Self {
        Self(self.0.join(child))
    }

    fn local(&self) -> Result<&Path> {
        if let Some(uri) = self.0.to_str() {
            if let Some(path) = uri.strip_prefix("file://").filter(|s| s.starts_with('/')) {
                return Ok(Path::new(path));
            }
            if uri.contains("://") {
                return Err(RhError::new(ErrorCode::Io, "expected a local file path"));
            }
        }
        Ok(&self.0)
    }
}

pub trait FsDataInputStream: Read + Seek + Send {}
pub trait FsDataOutputStream: Write + Send {
    fn position(&mut self) -> io::Result<u64>;
    fn sync(&mut self) -> io::Result<()>;
}

impl FsDataInputStream for File {}
impl FsDataOutputStream for File {
    fn position(&mut self) -> io::Result<u64> {
        self.stream_position()
    }
    fn sync(&mut self) -> io::Result<()> {
        self.sync_all()
    }
}

pub trait FileSystem: Send + Sync {
    fn open(&self, path: &FsPath) -> Result<Box<dyn FsDataInputStream>>;
    fn create(&self, path: &FsPath, overwrite: bool) -> Result<Box<dyn FsDataOutputStream>>;
    fn exists(&self, path: &FsPath) -> Result<bool>;
    fn mkdirs(&self, path: &FsPath) -> Result<()>;
    fn rename(&self, src: &FsPath, dst: &FsPath) -> Result<()>;
    fn delete(&self, path: &FsPath, recursive: bool) -> Result<()>;
}

#[derive(Debug, Default, Clone, Copy)]
pub struct LocalFileSystem;

impl FileSystem for LocalFileSystem {
    fn open(&self, path: &FsPath) -> Result<Box<dyn FsDataInputStream>> {
        Ok(Box::new(File::open(path.local()?)?))
    }

    fn create(&self, path: &FsPath, overwrite: bool) -> Result<Box<dyn FsDataOutputStream>> {
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .create_new(!overwrite)
            .truncate(overwrite)
            .open(path.local()?)?;
        Ok(Box::new(file))
    }

    fn exists(&self, path: &FsPath) -> Result<bool> {
        Ok(path.local()?.try_exists()?)
    }
    fn mkdirs(&self, path: &FsPath) -> Result<()> {
        Ok(fs::create_dir_all(path.local()?)?)
    }
    fn rename(&self, src: &FsPath, dst: &FsPath) -> Result<()> {
        Ok(fs::rename(src.local()?, dst.local()?)?)
    }
    fn delete(&self, path: &FsPath, recursive: bool) -> Result<()> {
        let path = path.local()?;
        if !path.symlink_metadata()?.is_dir() {
            fs::remove_file(path)?;
        } else if recursive {
            fs::remove_dir_all(path)?;
        } else {
            fs::remove_dir(path)?;
        }
        Ok(())
    }
}

struct Temporary {
    path: PathBuf,
    published: bool,
}
impl Drop for Temporary {
    fn drop(&mut self) {
        if !self.published {
            let _ = fs::remove_file(&self.path);
        }
    }
}

impl LocalFileSystem {
    pub fn atomic_write(&self, dst: &FsPath, data: &[u8]) -> Result<()> {
        self.write_atomically(dst, |stream| Ok(stream.write_all(data)?))
    }

    /// Publish only after the writer and fsync succeed. The temporary is on
    /// the same filesystem so rename cannot cross a mount point.
    pub fn write_atomically(
        &self,
        dst: &FsPath,
        write: impl FnOnce(&mut dyn FsDataOutputStream) -> Result<()>,
    ) -> Result<()> {
        let dst = dst.local()?;
        let parent = dst
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let temp = parent.join(format!(".{}.tmp", Uuid::new_v4()));
        let mut file = File::create_new(&temp)?;
        let mut guard = Temporary {
            path: temp,
            published: false,
        };
        write(&mut file)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&guard.path, dst)?;
        guard.published = true;
        #[cfg(unix)]
        File::open(parent)?.sync_all()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::SeekFrom;

    #[test]
    fn atomic_replace_and_abort() -> Result<()> {
        let fs = LocalFileSystem;
        let dir = FsPath::new(std::env::temp_dir().join(Uuid::new_v4().to_string()));
        fs.mkdirs(&dir)?;
        let path = dir.join("checkpoint");
        fs.atomic_write(&path, b"old")?;
        assert!(fs.create(&path, false).is_err());
        let error = fs
            .write_atomically(&path, |out| {
                out.write_all(b"partial")?;
                assert_eq!(out.position()?, 7);
                Err(RhError::new(ErrorCode::Cancelled, "abort"))
            })
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Cancelled);
        assert_eq!(fs::read_dir(dir.as_path())?.count(), 1);
        let mut old = fs.open(&path)?;
        fs.atomic_write(&path, b"new")?;
        let mut data = String::new();
        old.read_to_string(&mut data)?;
        assert_eq!(data, "old");
        let mut current = fs.open(&path)?;
        current.seek(SeekFrom::Start(1))?;
        data.clear();
        current.read_to_string(&mut data)?;
        assert_eq!(data, "ew");
        fs.delete(&dir, true)?;
        assert!(!fs.exists(&dir)?);
        Ok(())
    }

    #[test]
    fn remote_uri_is_not_a_local_path() {
        assert!(LocalFileSystem
            .exists(&FsPath::new("s3://bucket/key"))
            .is_err());
    }
}

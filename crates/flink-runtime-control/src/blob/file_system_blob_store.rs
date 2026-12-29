use super::{
    blob_store::{blocking, directory},
    BlobKey, BlobStore, BlobStoreService,
};
use async_trait::async_trait;
use flink_core::JobID;
use flink_filesystems::{FileSystem, FileSystemRegistry, Path, WriteMode};
use rh_common_error::Result;
use std::{borrow::Borrow, sync::Arc};

/// The registry chooses the client (including the URI authority) once at open.
pub struct FileSystemBlobStore {
    fs: Arc<dyn FileSystem>,
    storage_dir: Path,
}

impl FileSystemBlobStore {
    pub fn new(
        registry: impl Borrow<FileSystemRegistry>,
        storage_dir: impl AsRef<str>,
    ) -> Result<Self> {
        let (fs, storage_dir) = registry.borrow().resolve(storage_dir.as_ref())?;
        Ok(Self { fs, storage_dir })
    }

    pub fn blob_path(&self, job: Option<JobID>, key: BlobKey) -> Result<Path> {
        key.validate_job(job)?;
        self.storage_dir
            .join(&directory(job))?
            .join(&key.path_segment())
    }

    async fn remove(&self, path: Path, recursive: bool) -> Result<()> {
        let fs = self.fs.clone();
        blocking(move || {
            if fs.exists(&path)? {
                fs.delete(&path, recursive)?;
            }
            Ok(())
        })
        .await
    }
}

#[async_trait]
impl BlobStore for FileSystemBlobStore {
    async fn put(&self, job: Option<JobID>, key: BlobKey, data: &[u8]) -> Result<()> {
        let path = self.blob_path(job, key)?;
        let fs = self.fs.clone();
        let data = data.to_owned();
        blocking(move || {
            key.verify(&data)?;
            fs.write_atomic(&path, &data, WriteMode::Overwrite)
        })
        .await
    }

    async fn get(&self, job: Option<JobID>, key: BlobKey) -> Result<Vec<u8>> {
        let path = self.blob_path(job, key)?;
        let fs = self.fs.clone();
        blocking(move || {
            let data = fs.read(&path)?;
            key.verify(&data)?;
            Ok(data)
        })
        .await
    }

    async fn delete(&self, job: Option<JobID>, key: BlobKey) -> Result<()> {
        self.remove(self.blob_path(job, key)?, false).await
    }

    async fn delete_all(&self, job: JobID) -> Result<()> {
        self.remove(self.storage_dir.join(&directory(Some(job)))?, true)
            .await
    }
}

#[async_trait]
impl BlobStoreService for FileSystemBlobStore {
    async fn cleanup_all(&self) -> Result<()> {
        let fs = self.fs.clone();
        let root = self.storage_dir.clone();
        blocking(move || {
            // The storage URI may also be a shared cluster or bucket root.
            if fs.exists(&root)? {
                for entry in fs.list_status(&root)? {
                    let name = entry
                        .path
                        .path()
                        .trim_end_matches('/')
                        .rsplit('/')
                        .next()
                        .unwrap();
                    let job = name
                        .strip_prefix("job_")
                        .is_some_and(|id| id.len() == 32 && id.parse::<JobID>().is_ok());
                    if entry.is_dir && (job || name == "no_job") {
                        fs.delete(&entry.path, true)?;
                    }
                }
            }
            Ok(())
        })
        .await
    }
}

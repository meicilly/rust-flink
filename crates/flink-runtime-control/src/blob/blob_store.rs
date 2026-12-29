use super::BlobKey;
use async_trait::async_trait;
use flink_core::JobID;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{collections::HashMap, sync::Mutex};

pub(super) type BlobId = (Option<JobID>, BlobKey);

pub(super) fn directory(job: Option<JobID>) -> String {
    job.map_or_else(|| "no_job".into(), |id| format!("job_{id}"))
}

/// The registered filesystems provide synchronous whole-file operations.
pub(super) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|e| RhError::new(ErrorCode::Internal, e.to_string()))?
}

/// None denotes the global transient namespace. Missing blobs are I/O errors.
/// Implementations must publish entire objects and verify reads before returning.
#[async_trait]
pub trait BlobStore: Send + Sync {
    async fn put(&self, job_id: Option<JobID>, key: BlobKey, data: &[u8]) -> Result<()>;
    async fn get(&self, job_id: Option<JobID>, key: BlobKey) -> Result<Vec<u8>>;
    async fn delete(&self, job_id: Option<JobID>, key: BlobKey) -> Result<()>;
    async fn delete_all(&self, job_id: JobID) -> Result<()>;
}

#[async_trait]
pub trait BlobStoreService: BlobStore {
    async fn cleanup_all(&self) -> Result<()>;

    /// Release service resources without erasing recovery data.
    async fn close(&self) -> Result<()> {
        Ok(())
    }
}

#[derive(Default)]
pub struct InMemoryBlobStore {
    blobs: Mutex<HashMap<BlobId, Vec<u8>>>,
}

impl InMemoryBlobStore {
    pub fn new() -> Self {
        Self::default()
    }
}

fn missing(key: BlobKey) -> RhError {
    RhError::new(ErrorCode::Io, format!("blob {key} not found"))
}

#[async_trait]
impl BlobStore for InMemoryBlobStore {
    async fn put(&self, job: Option<JobID>, key: BlobKey, data: &[u8]) -> Result<()> {
        key.validate_job(job)?;
        key.verify(data)?;
        self.blobs.lock().unwrap().insert((job, key), data.to_vec());
        Ok(())
    }

    async fn get(&self, job: Option<JobID>, key: BlobKey) -> Result<Vec<u8>> {
        key.validate_job(job)?;
        let data = self
            .blobs
            .lock()
            .unwrap()
            .get(&(job, key))
            .cloned()
            .ok_or_else(|| missing(key))?;
        key.verify(&data)?;
        Ok(data)
    }

    async fn delete(&self, job: Option<JobID>, key: BlobKey) -> Result<()> {
        key.validate_job(job)?;
        self.blobs.lock().unwrap().remove(&(job, key));
        Ok(())
    }

    async fn delete_all(&self, job: JobID) -> Result<()> {
        self.blobs
            .lock()
            .unwrap()
            .retain(|(id, _), _| *id != Some(job));
        Ok(())
    }
}

#[async_trait]
impl BlobStoreService for InMemoryBlobStore {
    async fn cleanup_all(&self) -> Result<()> {
        self.blobs.lock().unwrap().clear();
        Ok(())
    }
}

/// Non-HA mode. Only the local cache retains a copy, so eviction is final.
#[derive(Default)]
pub struct VoidBlobStore;

#[async_trait]
impl BlobStore for VoidBlobStore {
    async fn put(&self, job: Option<JobID>, key: BlobKey, data: &[u8]) -> Result<()> {
        key.validate_job(job)?;
        key.verify(data)
    }

    async fn get(&self, job: Option<JobID>, key: BlobKey) -> Result<Vec<u8>> {
        key.validate_job(job)?;
        Err(missing(key))
    }

    async fn delete(&self, job: Option<JobID>, key: BlobKey) -> Result<()> {
        key.validate_job(job)
    }

    async fn delete_all(&self, _: JobID) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl BlobStoreService for VoidBlobStore {
    async fn cleanup_all(&self) -> Result<()> {
        Ok(())
    }
}

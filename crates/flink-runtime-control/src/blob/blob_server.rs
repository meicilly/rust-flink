use super::{
    blob_store::{blocking, directory, BlobId},
    BlobKey, BlobStoreService, PermanentBlobKey, TransientBlobKey,
};
use crate::JobGraph;
use flink_core::JobID;
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{
    collections::{BTreeMap, HashMap},
    fs, io,
    ops::Deref,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::sync::{RwLock, RwLockReadGuard};

#[derive(Debug, Clone)]
pub struct BlobServerConfig {
    pub cache_dir: PathBuf,
    pub max_cache_bytes: u64,
    pub max_cache_entries: usize,
}

impl BlobServerConfig {
    pub fn new(
        cache_dir: impl Into<PathBuf>,
        max_cache_bytes: u64,
        max_cache_entries: usize,
    ) -> Self {
        Self {
            cache_dir: cache_dir.into(),
            max_cache_bytes,
            max_cache_entries,
        }
    }
}

/// A cached path is valid until eviction or cleanup. Oversized blobs use a
/// private, uncached file which is unlinked when this handle is dropped.
#[derive(Debug)]
pub struct BlobFile {
    path: PathBuf,
    temporary: bool,
}

impl Deref for BlobFile {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.path
    }
}

impl AsRef<Path> for BlobFile {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}

impl Drop for BlobFile {
    fn drop(&mut self) {
        if self.temporary {
            let _ = fs::remove_file(&self.path);
        }
    }
}

struct Cache {
    config: BlobServerConfig,
    bytes: u64,
    next: u64,
    // Each hit moves one entry to the end without scanning the cache.
    index: HashMap<BlobId, u64>,
    lru: BTreeMap<u64, (BlobId, u64)>,
}

fn ignore_missing(result: io::Result<()>) -> Result<()> {
    match result {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        other => Ok(other?),
    }
}

impl Cache {
    fn new(mut config: BlobServerConfig) -> Result<Self> {
        // Isolate overlapping server lifetimes and never trust a stale cache
        // after a restart or remove files owned by another service.
        fs::create_dir_all(&config.cache_dir)?;
        config
            .cache_dir
            .push(format!("blob-cache-{}", JobID::new()));
        fs::create_dir(&config.cache_dir)?;
        Ok(Self {
            config,
            bytes: 0,
            next: 0,
            index: HashMap::new(),
            lru: BTreeMap::new(),
        })
    }

    fn path(&self, (job, key): BlobId) -> PathBuf {
        self.config
            .cache_dir
            .join(directory(job))
            .join(key.path_segment())
    }

    fn record(&mut self, id: BlobId, size: u64) {
        self.next += 1;
        if let Some(old) = self.index.insert(id, self.next) {
            self.bytes -= self.lru.remove(&old).unwrap().1;
        }
        self.lru.insert(self.next, (id, size));
        self.bytes += size;
    }

    fn remove(&mut self, id: BlobId) -> Result<()> {
        if let Some(&old) = self.index.get(&id) {
            ignore_missing(fs::remove_file(self.path(id)))?;
            self.index.remove(&id);
            self.bytes -= self.lru.remove(&old).unwrap().1;
        }
        Ok(())
    }

    fn read(&mut self, id: BlobId) -> Result<Option<Vec<u8>>> {
        if !self.index.contains_key(&id) {
            return Ok(None);
        }
        let bytes = match fs::read(self.path(id)) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                self.remove(id)?;
                return Ok(None);
            }
            Err(e) => return Err(e.into()),
        };
        if let Err(error) = id.1.verify(&bytes) {
            self.remove(id)?;
            return Err(error);
        }
        self.record(id, bytes.len() as u64);
        Ok(Some(bytes))
    }

    fn insert(&mut self, id: BlobId, bytes: &[u8]) -> Result<()> {
        let size = bytes.len() as u64;
        if self.config.max_cache_entries == 0 || size > self.config.max_cache_bytes {
            return Ok(());
        }
        // Concurrent misses for the same immutable key only need one write.
        if self.index.contains_key(&id) {
            self.record(id, size);
            return Ok(());
        }
        while self.bytes > self.config.max_cache_bytes - size
            || self.index.len() >= self.config.max_cache_entries
        {
            let &(oldest, _) = self.lru.first_key_value().unwrap().1;
            self.remove(oldest)?;
        }
        let path = self.path(id);
        fs::create_dir_all(path.parent().unwrap())?;
        LocalFileSystem.atomic_write(&FsPath::new(path), bytes)?;
        self.record(id, size);
        Ok(())
    }

    fn file(&self, id: BlobId, bytes: Vec<u8>) -> Result<BlobFile> {
        if self.index.contains_key(&id) {
            return Ok(BlobFile {
                path: self.path(id),
                temporary: false,
            });
        }
        let dir = self.config.cache_dir.join(directory(id.0));
        fs::create_dir_all(&dir)?;
        let path = dir.join(format!("download-{}", JobID::new()));
        LocalFileSystem.atomic_write(&FsPath::new(&path), &bytes)?;
        Ok(BlobFile {
            path,
            temporary: true,
        })
    }

    fn cleanup_job(&mut self, job: JobID) -> Result<()> {
        let ids: Vec<_> = self
            .index
            .keys()
            .filter(|id| id.0 == Some(job))
            .copied()
            .collect();
        for id in ids {
            self.remove(id)?;
        }
        ignore_missing(fs::remove_dir_all(
            self.config.cache_dir.join(directory(Some(job))),
        ))
    }

    fn clear(&mut self) -> Result<()> {
        ignore_missing(fs::remove_dir_all(&self.config.cache_dir))?;
        self.index.clear();
        self.lru.clear();
        self.bytes = 0;
        Ok(())
    }
}

impl Drop for Cache {
    fn drop(&mut self) {
        let _ = self.clear();
    }
}

/// Write through to the store before publishing a local copy. Remote reads can
/// proceed concurrently. Deletion excludes in-flight fills, so a completed
/// cleanup cannot be undone by a late cache insertion.
pub struct BlobServer {
    store: Arc<dyn BlobStoreService>,
    cache: Arc<Mutex<Cache>>,
    closed: RwLock<bool>,
}

fn closed() -> RhError {
    RhError::new(ErrorCode::Cancelled, "blob server closed")
}

impl BlobServer {
    pub fn new(config: BlobServerConfig, store: Arc<dyn BlobStoreService>) -> Result<Self> {
        Ok(Self {
            store,
            cache: Arc::new(Mutex::new(Cache::new(config)?)),
            closed: RwLock::new(false),
        })
    }

    async fn open(&self) -> Result<RwLockReadGuard<'_, bool>> {
        let guard = self.closed.read().await;
        if *guard {
            return Err(closed());
        }
        Ok(guard)
    }

    async fn local<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Cache) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let cache = self.cache.clone();
        blocking(move || work(&mut cache.lock().unwrap())).await
    }

    pub fn cache_bytes(&self) -> u64 {
        self.cache.lock().unwrap().bytes
    }

    pub fn cache_entries(&self) -> usize {
        self.cache.lock().unwrap().index.len()
    }

    async fn put(&self, id: BlobId, data: Vec<u8>) -> Result<()> {
        let _open = self.open().await?;
        self.store.put(id.0, id.1, &data).await?;
        self.local(move |cache| cache.insert(id, &data)).await
    }

    pub async fn put_permanent(
        &self,
        job: JobID,
        data: impl Into<Vec<u8>>,
    ) -> Result<PermanentBlobKey> {
        let data = data.into();
        let (key, data) = blocking(move || Ok((PermanentBlobKey::new(&data), data))).await?;
        self.put((Some(job), key.into()), data).await?;
        Ok(key)
    }

    pub async fn put_transient(
        &self,
        job: impl Into<Option<JobID>>,
        data: impl Into<Vec<u8>>,
    ) -> Result<TransientBlobKey> {
        let data = data.into();
        let (key, data) = blocking(move || Ok((TransientBlobKey::new(&data), data))).await?;
        self.put((job.into(), key.into()), data).await?;
        Ok(key)
    }

    pub async fn put_job_graph(&self, graph: &JobGraph) -> Result<PermanentBlobKey> {
        let data = serde_json::to_vec(graph).map_err(serialization)?;
        self.put_permanent(graph.job_id, data).await
    }

    pub async fn get_job_graph(&self, job: JobID, key: PermanentBlobKey) -> Result<JobGraph> {
        let graph: JobGraph =
            serde_json::from_slice(&self.get_bytes(job, key).await?).map_err(serialization)?;
        if graph.job_id != job {
            return Err(RhError::new(
                ErrorCode::State,
                "blob contains a different job graph",
            ));
        }
        Ok(graph)
    }

    // Resolve bytes or a file in the same cache critical section as the
    // verified read. No second lookup or disk write can race with eviction.
    async fn load<T: Send + 'static>(
        &self,
        id: BlobId,
        resolve: fn(&Cache, BlobId, Vec<u8>) -> Result<T>,
    ) -> Result<T> {
        let _open = self.open().await?;
        id.1.validate_job(id.0)?;
        if let Some(hit) = self
            .local(move |cache| {
                cache
                    .read(id)?
                    .map(|bytes| resolve(cache, id, bytes))
                    .transpose()
            })
            .await?
        {
            return Ok(hit);
        }
        let bytes = self.store.get(id.0, id.1).await?;
        self.local(move |cache| {
            id.1.verify(&bytes)?;
            cache.insert(id, &bytes)?;
            resolve(cache, id, bytes)
        })
        .await
    }

    pub async fn get_bytes(
        &self,
        job: impl Into<Option<JobID>>,
        key: impl Into<BlobKey>,
    ) -> Result<Vec<u8>> {
        self.load((job.into(), key.into()), |_, _, bytes| Ok(bytes))
            .await
    }

    pub async fn get_file(
        &self,
        job: impl Into<Option<JobID>>,
        key: impl Into<BlobKey>,
    ) -> Result<BlobFile> {
        self.load((job.into(), key.into()), Cache::file).await
    }

    async fn delete(&self, id: BlobId) -> Result<()> {
        let closed_guard = self.closed.write().await;
        if *closed_guard {
            return Err(closed());
        }
        self.local(move |cache| cache.remove(id)).await?;
        self.store.delete(id.0, id.1).await
    }

    pub async fn delete_permanent(&self, job: JobID, key: PermanentBlobKey) -> Result<()> {
        self.delete((Some(job), key.into())).await
    }

    pub async fn delete_transient(
        &self,
        job: impl Into<Option<JobID>>,
        key: TransientBlobKey,
    ) -> Result<()> {
        self.delete((job.into(), key.into())).await
    }

    pub async fn cleanup_job(&self, job: JobID) -> Result<()> {
        let closed_guard = self.closed.write().await;
        if *closed_guard {
            return Err(closed());
        }
        self.local(move |cache| cache.cleanup_job(job)).await?;
        self.store.delete_all(job).await
    }

    pub async fn close(&self) -> Result<()> {
        let mut closed = self.closed.write().await;
        if !*closed {
            self.local(Cache::clear).await?;
            self.store.close().await?;
            *closed = true;
        }
        Ok(())
    }
}

fn serialization(error: serde_json::Error) -> RhError {
    RhError::new(ErrorCode::Serialization, error.to_string())
}

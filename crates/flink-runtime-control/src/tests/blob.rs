use super::*;
use flink_filesystems::{
    FileSystem, FileSystemFactory, FileSystemRegistry, MemoryFileSystem, Path, WriteMode,
};
use rh_common_error::{ErrorCode, Result};
use std::{fs, path::PathBuf, sync::Arc};

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("flink-blob-test-{}", JobID::new())))
    }

    fn config(&self, bytes: u64, entries: usize) -> BlobServerConfig {
        BlobServerConfig::new(self.0.join("cache"), bytes, entries)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Remote(Arc<MemoryFileSystem>);

impl FileSystemFactory for Remote {
    fn create(&self, path: &Path) -> Result<Arc<dyn FileSystem>> {
        assert_eq!(path.authority(), Some("bucket"));
        Ok(self.0.clone())
    }
}

#[test]
fn typed_keys_round_trip_and_reject_bad_path_segments() -> Result<()> {
    let key = PermanentBlobKey::new(b"abc");
    let another = PermanentBlobKey::new(b"abc");
    assert_ne!(key.salt, another.salt);
    assert_eq!(key.hash, another.hash);
    assert_eq!(
        flink_filesystems::crypto::hex(&key.hash),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    key.verify(b"abc")?;
    assert!(key.verify(b"abd").is_err());
    assert_eq!(key.to_string().parse::<PermanentBlobKey>()?, key);
    assert!(key.to_string().parse::<TransientBlobKey>().is_err());
    let transient = TransientBlobKey::new(b"");
    assert_eq!(
        transient.to_string().parse::<TransientBlobKey>()?,
        transient
    );
    for key in [BlobKey::from(key), transient.into()] {
        assert_eq!(key.to_string().parse::<BlobKey>()?, key);
        let segment = key.path_segment();
        assert_eq!(BlobKey::from_path_segment(&segment)?, key);
        for invalid in [
            format!("../{segment}"),
            format!("{segment}/x"),
            segment[1..].to_owned(),
            format!("{segment}0"),
            segment.replace('-', "é"),
        ] {
            assert!(BlobKey::from_path_segment(&invalid).is_err());
        }
    }
    assert!(format!("x-{}-{}", "a".repeat(64), "b".repeat(32))
        .parse::<BlobKey>()
        .is_err());
    assert!(format!("p-{}-{}", "a".repeat(64), "g".repeat(32))
        .parse::<BlobKey>()
        .is_err());
    Ok(())
}

#[tokio::test]
async fn registered_filesystems_restore_job_graph_artifacts_and_state_after_restart() -> Result<()>
{
    let temp = TempDir::new();
    let registry = FileSystemRegistry::new();
    registry.register_factory(
        "remote",
        Arc::new(Remote(Arc::new(MemoryFileSystem::with_scheme("remote")?))),
    )?;
    let mut from = vertex("source", 2);
    let mut to = vertex("sink", 2);
    connect(
        &mut from,
        &mut to,
        DistributionPattern::Pointwise,
        ResultPartitionType::PipelinedBounded,
    );
    let graph = job(vec![from, to]);
    let id = graph.job_id;
    let state: Vec<u8> = (0..=255).cycle().take(256 * 1024).collect();
    for uri in [
        format!("file://{}/ha", temp.0.display()),
        "mem://cluster/ha".into(),
        "remote://bucket/ha".into(),
    ] {
        let config = temp.config(512 * 1024, 8);
        let store = Arc::new(FileSystemBlobStore::new(&registry, &uri)?);
        let server = BlobServer::new(config.clone(), store.clone())?;
        let graph_key = server.put_job_graph(&graph).await?;
        let jar = server.put_permanent(id, b"PK\x03\x04user.jar").await?;
        let native = server.put_permanent(id, b"\x7fELF\0native").await?;
        let metadata = server.put_permanent(id, state.clone()).await?;
        let first = server.get_file(id, jar).await?;
        assert_eq!(fs::read(&first)?, b"PK\x03\x04user.jar");
        let (fs, root) = registry.resolve(&uri)?;
        let path = store.blob_path(Some(id), jar.into())?;
        assert_eq!(
            path,
            root.join(&format!("job_{id}"))?.join(&jar.path_segment())?
        );
        assert!(jar.path_segment().starts_with("blob_p_"));
        assert_eq!(fs.read(&path)?, b"PK\x03\x04user.jar");
        server.close().await?;
        assert!(!first.exists());
        assert_eq!(
            server.get_bytes(id, jar).await.unwrap_err().code(),
            ErrorCode::Cancelled
        );
        drop(server);
        drop(store);

        // New service, empty local cache, independently resolved backend.
        let store = Arc::new(FileSystemBlobStore::new(&registry, &uri)?);
        let restarted = BlobServer::new(config, store.clone())?;
        assert_eq!(restarted.cache_entries(), 0);
        let restored = restarted.get_job_graph(id, graph_key).await?;
        assert_eq!(
            json::to_value(&restored).unwrap(),
            json::to_value(&graph).unwrap()
        );
        assert_eq!(
            DefaultExecutionGraphBuilder::build(&restored)?
                .execution_vertices()
                .len(),
            4
        );
        assert_eq!(restarted.get_bytes(id, jar).await?, b"PK\x03\x04user.jar");
        assert_eq!(restarted.get_bytes(id, native).await?, b"\x7fELF\0native");
        let local = restarted.get_file(id, metadata).await?;
        assert_eq!(fs::read(&local)?, state);
        assert_eq!(restarted.cache_entries(), 4);
        restarted.cleanup_job(id).await?;
        assert!(!local.exists());
        assert!(!fs.exists(&root.join(&format!("job_{id}"))?)?);
        assert!(restarted.get_bytes(id, jar).await.is_err());
        restarted.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn byte_and_entry_limits_evict_in_access_order_and_refill_from_store() -> Result<()> {
    let temp = TempDir::new();
    let id = JobID::new();
    for (bytes, entries) in [(8, 10), (128, 2)] {
        let store = Arc::new(FileSystemBlobStore::new(
            FileSystemRegistry::new(),
            "mem://ha/lru",
        )?);
        let server = BlobServer::new(temp.config(bytes, entries), store.clone())?;
        let a = server.put_permanent(id, b"aaaa").await?;
        let file_a = server.get_file(id, a).await?;
        let b = server.put_permanent(id, b"bbbb").await?;
        let file_b = server.get_file(id, b).await?;
        assert_eq!(server.get_bytes(id, a).await?, b"aaaa");
        let c = server.put_permanent(id, b"cccc").await?;
        let file_c = server.get_file(id, c).await?;
        assert!(file_a.exists() && !file_b.exists() && file_c.exists());
        assert_eq!((server.cache_entries(), server.cache_bytes()), (2, 8));
        assert_eq!(store.get(Some(id), b.into()).await?, b"bbbb");
        let refill = server.get_bytes(id, b).await?;
        b.verify(&refill)?;
        assert_eq!(refill, b"bbbb");
        assert!(!file_a.exists() && file_b.exists() && file_c.exists());
        assert_eq!((server.cache_entries(), server.cache_bytes()), (2, 8));
        // A cache hit must not require any access to the backing object.
        store.delete(Some(id), c.into()).await?;
        assert_eq!(server.get_bytes(id, c).await?, b"cccc");
        assert_eq!(server.get_bytes(id, a).await?, b"aaaa");
        assert!(file_a.exists() && !file_b.exists() && file_c.exists());
    }
    Ok(())
}

#[tokio::test]
async fn cleanup_is_job_scoped_and_preserves_unrelated_objects() -> Result<()> {
    let temp = TempDir::new();
    let registry = FileSystemRegistry::new();
    let uri = "mem://ha/root";
    let (fs, root) = registry.resolve(uri)?;
    let unrelated = root.join("job_scheduler/config")?;
    fs.write(&unrelated, b"other service", WriteMode::NoOverwrite)?;
    let store = Arc::new(FileSystemBlobStore::new(&registry, uri)?);
    let server = BlobServer::new(temp.config(4096, 12), store.clone())?;
    let first = JobID::new();
    let second = JobID::new();
    let key = server.put_permanent(first, b"job").await?;
    let scoped = server.put_transient(first, b"scratch").await?;
    let global = server.put_transient(None, b"global").await?;
    assert_eq!(
        store.blob_path(None, global.into())?,
        root.join("no_job")?.join(&global.path_segment())?
    );
    assert!(global.path_segment().starts_with("blob_t_"));
    assert!(store.put(None, key.into(), b"job").await.is_err());
    assert!(server.get_bytes(second, key).await.is_err());
    store.put(Some(second), key.into(), b"job").await?;
    let first_path = server.get_file(first, key).await?;
    let second_path = server.get_file(second, key).await?;
    server.cleanup_job(first).await?;
    server.cleanup_job(first).await?;
    assert!(!first_path.exists() && second_path.exists());
    assert!(server.get_bytes(first, key).await.is_err());
    assert!(store.get(Some(first), scoped.into()).await.is_err());
    assert_eq!(store.get(Some(second), key.into()).await?, b"job");
    assert_eq!(server.get_bytes(None, global).await?, b"global");
    server.delete_permanent(second, key).await?;
    assert!(!second_path.exists());
    assert!(store.get(Some(second), key.into()).await.is_err());
    server.close().await?;
    store.cleanup_all().await?;
    assert!(store.get(None, global.into()).await.is_err());
    assert_eq!(fs.read(&unrelated)?, b"other service");
    Ok(())
}

#[tokio::test]
async fn reject_tampering_before_publication_on_local_hit_and_on_remote_read() -> Result<()> {
    let temp = TempDir::new();
    let id = JobID::new();
    let uri = "mem://ha/check";
    let registry = FileSystemRegistry::new();
    let store = Arc::new(FileSystemBlobStore::new(&registry, uri)?);
    let server = BlobServer::new(temp.config(1024, 8), store.clone())?;
    let key = server.put_permanent(id, b"abcd").await?;
    let path = store.blob_path(Some(id), key.into())?;
    assert!(store.put(Some(id), key.into(), b"abce").await.is_err());
    assert_eq!(store.get(Some(id), key.into()).await?, b"abcd");
    let local = server.get_file(id, key).await?;
    fs::write(&local, b"abce")?;
    let error = server.get_file(id, key).await.unwrap_err();
    assert!(error.message.contains("SHA-256"));
    assert!(!local.exists());
    assert_eq!(server.cache_bytes(), 0);
    assert_eq!(server.get_bytes(id, key).await?, b"abcd");
    fs::remove_file(&local)?;
    registry
        .get_for_uri(uri)?
        .write_atomic(&path, b"abce", WriteMode::Overwrite)?;
    assert!(store
        .get(Some(id), key.into())
        .await
        .unwrap_err()
        .message
        .contains("SHA-256"));
    assert!(server
        .get_bytes(id, key)
        .await
        .unwrap_err()
        .message
        .contains("SHA-256"));
    assert!(!local.exists());
    assert_eq!(server.cache_entries(), 0);
    Ok(())
}

#[tokio::test]
async fn oversized_or_uncached_blobs_have_bounded_lifetimes() -> Result<()> {
    let temp = TempDir::new();
    let id = JobID::new();
    let store = Arc::new(InMemoryBlobStore::new());
    for (bytes, entries) in [(2, 10), (1024, 0)] {
        let server = BlobServer::new(temp.config(bytes, entries), store.clone())?;
        let key = server.put_permanent(id, b"large").await?;
        assert_eq!(server.get_bytes(id, key).await?, b"large");
        let download = server.get_file(id, key).await?;
        let path = download.to_path_buf();
        assert_eq!(fs::read(&download)?, b"large");
        drop(download);
        assert!(!path.exists());
        assert_eq!((server.cache_entries(), server.cache_bytes()), (0, 0));
        server.close().await?;
        assert_eq!(store.get(Some(id), key.into()).await?, b"large");
    }
    let server = BlobServer::new(temp.config(10, 2), Arc::new(VoidBlobStore))?;
    let transient = server.put_transient(None, b"local").await?;
    assert_eq!(server.get_bytes(None, transient).await?, b"local");
    server.delete_transient(None, transient).await?;
    assert!(server.get_bytes(None, transient).await.is_err());
    Ok(())
}

#[tokio::test]
async fn concurrent_refills_share_one_entry_and_cannot_undo_job_cleanup() -> Result<()> {
    let temp = TempDir::new();
    let job = JobID::new();
    let store = Arc::new(FileSystemBlobStore::new(
        FileSystemRegistry::new(),
        "mem://ha/race",
    )?);
    let data = vec![0x5a; 32 * 1024];
    let key = PermanentBlobKey::new(&data);
    store.put(Some(job), key.into(), &data).await?;
    let server = BlobServer::new(temp.config(64 * 1024, 2), store.clone())?;
    let (file, bytes) = tokio::join!(server.get_file(job, key), server.get_bytes(job, key));
    let file = file?;
    assert_eq!(bytes?, data);
    assert_eq!(fs::read(&file)?, data);
    assert_eq!(
        (server.cache_entries(), server.cache_bytes()),
        (1, data.len() as u64)
    );
    fs::remove_file(&file)?;
    // Start the reads first so cleanup has to wait for the in-flight fills.
    let (one, two, cleanup) = tokio::join!(
        biased;
        server.get_bytes(job, key),
        server.get_bytes(job, key),
        server.cleanup_job(job),
    );
    assert_eq!(one?, data);
    assert_eq!(two?, data);
    cleanup?;
    assert_eq!((server.cache_entries(), server.cache_bytes()), (0, 0));
    assert!(!file.exists());
    assert!(server.get_file(job, key).await.is_err());
    assert!(store.get(Some(job), key.into()).await.is_err());
    Ok(())
}

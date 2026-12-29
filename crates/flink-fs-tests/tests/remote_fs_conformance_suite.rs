//! Every test owns its service and exercises the public registry and HTTP clients.
use flink_filesystems::{
    FileSystem, FileSystemRegistry, Path, S3Config,
    WriteMode::{NoOverwrite, Overwrite},
};
use flink_fs_tests::{
    harness::retry_transient,
    mock_servers::{Backend, Fault, MockServer, Peer},
    run_atomic_rename_suite, run_concurrent_write_suite, run_consistency_suite,
    run_error_recovery_suite,
    tls_fixtures::TlsMode,
    DEFAULT_CONCURRENCY,
};
use rh_common_error::{ErrorCode, Result};
use std::{sync::Arc, time::Duration};
use tokio::task::spawn_blocking;

async fn start(backend: Backend) -> Result<(MockServer, Arc<dyn FileSystem>, Path)> {
    let server = MockServer::start(backend, TlsMode::Plain).await?;
    let (fs, root) = server.registry()?.resolve(backend.root_uri())?;
    assert_eq!(fs.scheme(), root.scheme());
    Ok((server, fs, root))
}

macro_rules! backend_tests {
    ($module:ident, $backend:expr) => {
        mod $module {
            use super::*;

            #[tokio::test]
            async fn consistency() -> Result<()> {
                let (_server, fs, root) = start($backend).await?;
                run_consistency_suite(fs, &root).await
            }

            #[tokio::test]
            async fn atomic_rename() -> Result<()> {
                let (_server, fs, root) = start($backend).await?;
                run_atomic_rename_suite(fs, &root).await
            }

            #[tokio::test]
            async fn concurrent_writes_and_rename_delete_races() -> Result<()> {
                let (_server, fs, root) = start($backend).await?;
                run_concurrent_write_suite(fs, &root, DEFAULT_CONCURRENCY).await
            }

            #[tokio::test]
            async fn error_recovery() -> Result<()> {
                let (_server, fs, root) = start($backend).await?;
                run_error_recovery_suite(fs, &root).await
            }

            #[tokio::test]
            async fn transient_500_and_503_then_retry() -> Result<()> {
                transient_recovery($backend).await
            }

            #[tokio::test]
            async fn interrupted_upload_and_truncated_download() -> Result<()> {
                interrupted_transfer($backend).await
            }

            #[tokio::test]
            async fn failed_publish_deletes_the_staged_file() -> Result<()> {
                failed_publish($backend).await
            }
        }
    };
}

backend_tests!(webhdfs, Backend::WebHdfs);
backend_tests!(s3, Backend::S3);
backend_tests!(oss, Backend::Oss);

async fn transient_recovery(backend: Backend) -> Result<()> {
    let (server, fs, root) = start(backend).await?;
    let file = root.join("retry")?;
    server.inject(Fault::WriteStatus(500));
    let client = Arc::clone(&fs);
    let dest = file.clone();
    spawn_blocking(move || -> Result<()> {
        let err = client.write(&dest, b"first", NoOverwrite).unwrap_err();
        assert_eq!(err.code, ErrorCode::Io);
        assert!(err.message.contains("HTTP 500"), "{err}");
        assert!(!client.exists(&dest)?);
        client.write(&dest, b"second\0\xff", NoOverwrite)
    })
    .await
    .unwrap()?;

    // The blocking transport has no implicit retry. Exercise a bounded caller
    // retry and require both injected statuses to make it back to the caller.
    server.take_requests();
    server.inject(Fault::ReadStatus(500));
    server.inject(Fault::ReadStatus(503));
    let bytes = retry_transient(3, Duration::ZERO, |attempt| {
        let fs = Arc::clone(&fs);
        let file = file.clone();
        async move {
            let result = spawn_blocking(move || fs.read(&file)).await.unwrap();
            if attempt <= 2 {
                let err = result.as_ref().unwrap_err();
                let code = if attempt == 1 { 500 } else { 503 };
                assert_eq!(err.code, ErrorCode::Io);
                assert!(err.message.contains(&format!("HTTP {code}")), "{err}");
            }
            result
        }
    })
    .await?;
    assert_eq!(bytes, b"second\0\xff");
    let statuses: Vec<_> = server
        .take_requests()
        .iter()
        .filter(|req| req.peer != Peer::NameNode)
        .map(|req| req.status)
        .collect();
    assert_eq!(statuses, [Some(500), Some(503), Some(200)]);
    Ok(())
}

async fn interrupted_transfer(backend: Backend) -> Result<()> {
    let (server, fs, root) = start(backend).await?;
    spawn_blocking(move || {
        let file = root.join("checkpoint")?;
        let data: Vec<_> = (0..32_769).map(|i| (i * 37) as u8).collect();
        fs.mkdirs(&root)?;
        for existing in [false, true] {
            if existing {
                fs.write(&file, b"old", NoOverwrite)?;
            }
            server.inject(Fault::DisconnectUpload);
            let err = fs.write_atomic(&file, &data, Overwrite).unwrap_err();
            assert_eq!(err.code, ErrorCode::Network, "{err}");
            let events = server.take_requests();
            let interrupted = events.iter().find(|req| req.status.is_none()).unwrap();
            assert!(interrupted.path.ends_with(".tmp"));
            assert_eq!(interrupted.declared_len, data.len());
            assert_eq!(interrupted.received_len, data.len() / 2);
            assert!(!events
                .iter()
                .any(|req| req.is_copy() || req.param("op") == Some("RENAME")));
            if existing {
                assert_eq!(fs.read(&file)?, b"old");
                assert_eq!(fs.list_status(&root)?, [fs.stat(&file)?]);
            } else {
                assert!(!fs.exists(&file)?);
                assert!(fs.list_status(&root)?.is_empty());
            }
        }
        fs.write_atomic(&file, &data, Overwrite)?;
        server.inject(Fault::TruncateDownload);
        let err = fs.read(&file).unwrap_err();
        assert_eq!(err.code, ErrorCode::Network, "{err}");
        assert!(err.message.contains("truncated HTTP body"), "{err}");
        assert_eq!(fs.read(&file)?, data);
        assert_eq!(fs.list_status(&root)?, [fs.stat(&file)?]);
        Ok(())
    })
    .await
    .unwrap()
}

async fn failed_publish(backend: Backend) -> Result<()> {
    let (server, fs, root) = start(backend).await?;
    spawn_blocking(move || {
        let file = root.join("checkpoint")?;
        fs.write(&file, b"committed", NoOverwrite)?;
        server.take_requests();
        server.inject(Fault::RenameStatus(503));
        let error = fs
            .write_atomic(&file, b"replacement", Overwrite)
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Io);
        assert!(error.message.contains("HTTP 503"), "{error}");
        let requests = server.take_requests();
        let stage = requests
            .iter()
            .find(|req| req.path.ends_with(".tmp") && req.received_len == b"replacement".len())
            .unwrap();
        assert!(matches!(stage.status, Some(200 | 201)));
        let failure = requests.iter().find(|req| req.status == Some(503)).unwrap();
        assert!(failure.is_copy() || failure.param("op") == Some("RENAME"));
        let cleanup = requests.last().unwrap();
        assert_eq!(cleanup.method, "DELETE");
        assert_eq!(cleanup.path, stage.path);
        assert!(matches!(cleanup.status, Some(200 | 204)));
        assert_eq!(fs.read(&file)?, b"committed");
        assert_eq!(fs.list_status(&root)?, [fs.stat(&file)?]);
        fs.write_atomic(&file, b"replacement", Overwrite)?;
        assert_eq!(fs.read(&file)?, b"replacement");
        assert_eq!(fs.list_status(&root)?, [fs.stat(&file)?]);
        Ok(())
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn s3_multipart_failure_aborts_the_upload_before_retry() -> Result<()> {
    let server = MockServer::start(Backend::S3, TlsMode::Plain).await?;
    let registry = FileSystemRegistry::new();
    registry.register_s3(S3Config {
        multipart_threshold_bytes: 8,
        multipart_part_size_bytes: 4,
        ..server.s3_config()
    })?;
    let (fs, root) = registry.resolve("s3a://bucket/parts")?;
    spawn_blocking(move || {
        let file = root.join("state")?;
        let data = b"part-one\0\xffend";
        fs.write(&file, b"old", NoOverwrite)?;
        server.inject(Fault::FailUploadPart(2));
        let err = fs.write_atomic(&file, data, Overwrite).unwrap_err();
        assert!(
            err.message.contains("UploadPart failed with HTTP 503"),
            "{err}"
        );
        let requests = server.take_requests();
        let parts: Vec<_> = requests
            .iter()
            .filter(|req| req.param("uploadId").is_some())
            .collect();
        assert_eq!(parts.len(), 3);
        assert_eq!(parts[0].param("partNumber"), Some("1"));
        assert_eq!(parts[0].status, Some(200));
        assert_eq!(parts[1].param("partNumber"), Some("2"));
        assert_eq!(parts[1].status, Some(503));
        assert_eq!(parts[2].method, "DELETE");
        assert_eq!(parts[2].param("uploadId"), parts[0].param("uploadId"));
        assert_eq!(parts[2].status, Some(204));
        assert_eq!(server.pending_uploads(), 0);
        assert_eq!(fs.read(&file)?, b"old");
        assert_eq!(fs.list_status(&root)?, [fs.stat(&file)?]);
        fs.write_atomic(&file, data, Overwrite)?;
        assert_eq!(fs.read(&file)?, data);
        assert_eq!(server.pending_uploads(), 0);
        assert_eq!(fs.list_status(&root)?, [fs.stat(&file)?]);
        Ok(())
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn registry_aliases_reach_the_same_storage_without_accepting_wrong_schemes() -> Result<()> {
    let (hdfs, s3) = (
        MockServer::start(Backend::WebHdfs, TlsMode::Plain).await?,
        MockServer::start(Backend::S3, TlsMode::Plain).await?,
    );
    let registry = hdfs.registry()?;
    registry.register_s3(s3.s3_config())?;
    assert!(registry.resolve("swebhdfs://cluster/plain").is_err());
    spawn_blocking(move || {
        for (uri, alias) in [
            ("hdfs://cluster/data", "webhdfs://cluster/data"),
            ("s3://bucket/data", "s3a://bucket/data"),
        ] {
            let (writer, file) = registry.resolve(uri)?;
            let (reader, other) = registry.resolve(alias)?;
            writer.write(&file, b"same storage", NoOverwrite)?;
            assert_eq!(reader.read(&other)?, b"same storage");
            assert_eq!(reader.read(&file).unwrap_err().code, ErrorCode::Config);
        }
        Ok(())
    })
    .await
    .unwrap()
}

// Object stores publish with CopyObject, then remove the source. A failure in
// either step must leave enough information to retry without losing bytes.
async fn object_rename_failures(backend: Backend) -> Result<()> {
    let (server, fs, root) = start(backend).await?;
    spawn_blocking(move || {
        let src = root.join("source")?;
        let dst = root.join("destination")?;
        let bytes = b"complete\0\xffchunk";
        fs.write(&src, bytes, NoOverwrite)?;
        for existing in [false, true] {
            if existing {
                fs.write(&dst, b"previous", NoOverwrite)?;
            }
            server.take_requests();
            server.inject(Fault::CopyErrorBody);
            let err = fs.rename_atomic(&src, &dst, Overwrite).unwrap_err();
            assert_eq!(err.code, ErrorCode::Io);
            let requests = server.take_requests();
            assert_eq!(requests.len(), 1, "a failed copy must not trigger deletion");
            assert!(requests[0].is_copy());
            assert_eq!(requests[0].status, Some(200));
            assert_eq!(fs.read(&src)?, bytes);
            if existing {
                assert_eq!(fs.read(&dst)?, b"previous");
            } else {
                assert!(!fs.exists(&dst)?);
            }
        }

        server.inject(Fault::DeleteStatus(503));
        let err = fs.rename_atomic(&src, &dst, Overwrite).unwrap_err();
        assert!(
            err.message.contains("DeleteObject failed with HTTP 503"),
            "{err}"
        );
        assert_eq!(fs.read(&src)?, bytes);
        assert_eq!(fs.read(&dst)?, bytes);
        fs.rename_atomic(&src, &dst, Overwrite)?;
        assert!(!fs.exists(&src)?);
        assert_eq!(fs.read(&dst)?, bytes);
        Ok(())
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn s3_rename_handles_embedded_copy_errors_and_source_delete_failures() -> Result<()> {
    object_rename_failures(Backend::S3).await
}

#[tokio::test]
async fn oss_rename_handles_embedded_copy_errors_and_source_delete_failures() -> Result<()> {
    object_rename_failures(Backend::Oss).await
}

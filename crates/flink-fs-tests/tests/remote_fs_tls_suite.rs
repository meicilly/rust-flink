//! Real TLS handshakes on every hop, using only test roots and loopback sockets.

use flink_filesystems::{
    FileSystem, FileSystemRegistry, HadoopFileSystem, Path, TlsConfig, WriteMode::NoOverwrite,
};
use flink_fs_tests::{
    mock_servers::{Backend, MockServer, Peer, DELEGATION_TOKEN},
    run_consistency_suite,
    tls_fixtures::{TlsMaterials, TlsMode, CA_PEM, UNTRUSTED_CA_PEM},
    ScopedTempDir,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{env, fs, process::Command};
use tokio::task::spawn_blocking;

async fn webhdfs_round_trip(mode: TlsMode, data_token: Option<&str>) -> Result<()> {
    let server = MockServer::webhdfs(mode, mode, data_token).await?;
    let registry = FileSystemRegistry::new();
    let tls = if mode == TlsMode::Mtls {
        // Exercise the DNS SAN as well as the default IP SAN used without this override.
        TlsConfig {
            server_name: Some("localhost".into()),
            ..TlsMaterials::client_mtls_config()
        }
    } else {
        TlsMaterials::client_tls_config()
    };
    registry.register_hdfs_with_tls(server.hdfs_config(), tls)?;
    let (fs, file) = registry.resolve("swebhdfs://nameservice/dir/a +& b")?;
    let data = b"\x00\xffredirected\nbytes";
    spawn_blocking(move || -> Result<()> {
        fs.write(&file, data, NoOverwrite)?;
        assert_eq!(fs.read(&file)?, data);
        Ok(())
    })
    .await
    .unwrap()?;

    let events = server.take_requests();
    assert_eq!(events.len(), 4);
    for (pair, (op, method, length, status)) in events
        .chunks_exact(2)
        .zip([("CREATE", "PUT", data.len(), 201), ("OPEN", "GET", 0, 200)])
    {
        let (nn, dn) = (&pair[0], &pair[1]);
        assert_eq!((nn.peer, nn.status), (Peer::NameNode, Some(307)));
        assert_eq!((dn.peer, dn.status), (Peer::DataNode, Some(status)));
        assert_ne!(nn.header("host"), dn.header("host"));
        for req in [nn, dn] {
            assert_eq!(req.client_authenticated, mode == TlsMode::Mtls);
            assert_eq!(req.method, method);
            assert_eq!(req.path, "/webhdfs/v1/dir/a +& b");
            assert_eq!(req.param("op"), Some(op));
            assert_eq!(req.declared_len, length);
        }
        assert_eq!(nn.received_len, 0);
        if length > 0 {
            assert_eq!(nn.header("expect"), Some("100-continue"));
        }
        assert_eq!(nn.param("delegation"), Some(DELEGATION_TOKEN));
        assert_eq!(
            nn.header("x-hadoop-delegation-token"),
            Some(DELEGATION_TOKEN)
        );
        assert_eq!(nn.header("authorization"), Some("Negotiate ticket"));
        assert_eq!(dn.received_len, length);
        assert_eq!(
            dn.param("delegation"),
            Some(data_token.unwrap_or(DELEGATION_TOKEN))
        );
        assert_eq!(dn.header("x-hadoop-delegation-token"), None);
        assert_eq!(dn.header("authorization"), None);
    }
    Ok(())
}

#[tokio::test]
async fn webhdfs_https_307_forwards_delegation_to_the_datanode() -> Result<()> {
    webhdfs_round_trip(TlsMode::Tls, None).await
}

#[tokio::test]
async fn webhdfs_mutual_tls_authenticates_both_hops_and_prefers_the_datanode_token() -> Result<()> {
    webhdfs_round_trip(TlsMode::Mtls, Some("node+/=&access")).await
}

async fn failed_open(server: &MockServer, tls: TlsConfig) -> Result<RhError> {
    let fs = HadoopFileSystem::with_tls(server.hdfs_config(), tls)?;
    let file = Path::parse("hdfs://nameservice/secret")?;
    let err = spawn_blocking(move || fs.read(&file))
        .await
        .unwrap()
        .unwrap_err();
    assert!(!err.message.contains(DELEGATION_TOKEN));
    assert!(!err.message.contains("ticket"));
    Ok(err)
}

fn assert_unknown_issuer(error: &RhError) {
    assert_eq!(error.code, ErrorCode::Network);
    assert!(
        error.message.contains("TLS") && error.message.contains("UnknownIssuer"),
        "{error}"
    );
}

#[tokio::test]
async fn webhdfs_rejects_an_untrusted_ca_before_sending_credentials() -> Result<()> {
    let server = MockServer::start(Backend::WebHdfs, TlsMode::Tls).await?;
    let wrong_root = TlsConfig {
        ca_pem: Some(UNTRUSTED_CA_PEM.to_vec()),
        ..TlsConfig::default()
    };
    assert_unknown_issuer(&failed_open(&server, wrong_root).await?);
    assert!(server.take_requests().is_empty());
    Ok(())
}

#[tokio::test]
async fn webhdfs_does_not_trust_an_unrelated_datanode_after_a_trusted_redirect() -> Result<()> {
    let server = MockServer::webhdfs(TlsMode::Tls, TlsMode::UntrustedTls, None).await?;
    assert_unknown_issuer(&failed_open(&server, TlsMaterials::client_tls_config()).await?);
    let events = server.take_requests();
    assert_eq!(events.len(), 1);
    assert_eq!(
        (events[0].peer, events[0].status),
        (Peer::NameNode, Some(307))
    );
    Ok(())
}

#[tokio::test]
async fn webhdfs_requires_a_client_identity_at_each_mutual_tls_peer() -> Result<()> {
    for (name_mode, data_mode, accepted) in [
        (TlsMode::Mtls, TlsMode::Tls, 0),
        (TlsMode::Tls, TlsMode::Mtls, 1),
    ] {
        let server = MockServer::webhdfs(name_mode, data_mode, None).await?;
        let err = failed_open(&server, TlsMaterials::client_tls_config()).await?;
        assert_eq!(err.code, ErrorCode::Network, "{err}");
        assert!(err.message.contains("TLS"), "{err}");
        let events = server.take_requests();
        assert_eq!(events.len(), accepted);
        assert!(events
            .iter()
            .all(|req| req.peer == Peer::NameNode && req.status == Some(307)));
    }
    Ok(())
}

#[tokio::test]
async fn webhdfs_rejects_a_hostname_mismatch_even_with_the_right_ca() -> Result<()> {
    let server = MockServer::start(Backend::WebHdfs, TlsMode::Tls).await?;
    let tls = TlsMaterials::client_tls_config_with_server_name("other.example.test");
    let err = failed_open(&server, tls).await?;
    assert_eq!(err.code, ErrorCode::Network);
    assert!(
        err.message.contains("certificate") && err.message.contains("TLS"),
        "{err}"
    );
    assert!(server.take_requests().is_empty());
    Ok(())
}

#[tokio::test]
async fn webhdfs_blocks_a_redirect_to_plaintext() -> Result<()> {
    let server = MockServer::webhdfs(TlsMode::Tls, TlsMode::Plain, None).await?;
    let err = failed_open(&server, TlsMaterials::client_tls_config()).await?;
    assert_eq!(err.code, ErrorCode::Config);
    assert!(err.message.contains("HTTPS to HTTP"), "{err}");
    let events = server.take_requests();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status, Some(307));
    Ok(())
}

// S3 and OSS use a process-wide, cached system trust store. Give the real
// filesystem client its own process so no other test sees a changed environment.
async fn object_https(backend: Backend, name: &str) -> Result<()> {
    const CHILD: &str = "FLINK_FS_TEST_TLS_CHILD";
    if env::var(CHILD).as_deref() != Ok(name) {
        let dir = ScopedTempDir::new_in(env!("CARGO_MANIFEST_DIR"))?;
        let ca = dir.join("ca.pem");
        fs::write(&ca, CA_PEM)?;
        let output = Command::new(env::current_exe()?)
            .args(["--exact", name, "--nocapture"])
            .env(CHILD, name)
            .env("SSL_CERT_FILE", ca)
            .output()?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{stderr}"
        );
        return Ok(());
    }

    let server = MockServer::start(backend, TlsMode::Tls).await?;
    assert!(server.endpoint.starts_with("https://"));
    let (fs, root) = server.registry()?.resolve(backend.root_uri())?;
    run_consistency_suite(fs, &root).await?;
    let events = server.take_requests();
    assert!(events
        .iter()
        .any(|req| req.method == "PUT" && req.received_len > 0));
    assert!(events
        .iter()
        .any(|req| req.is_copy() && req.status == Some(200)));
    assert!(events
        .iter()
        .any(|req| req.method == "GET" && req.param("prefix").is_some()));
    assert!(events
        .iter()
        .any(|req| req.method == "HEAD" && req.status == Some(200)));
    assert!(events.iter().any(|req| req.method == "DELETE"));
    assert!(events
        .iter()
        .all(|req| req.header("authorization").is_some()));

    let unrelated = MockServer::start(backend, TlsMode::UntrustedTls).await?;
    let (client, path) = unrelated.registry()?.resolve(backend.root_uri())?;
    let err = spawn_blocking(move || client.read(&path))
        .await
        .unwrap()
        .unwrap_err();
    assert_unknown_issuer(&err);
    assert!(unrelated.take_requests().is_empty());
    Ok(())
}

#[tokio::test]
async fn s3_over_https() -> Result<()> {
    object_https(Backend::S3, "s3_over_https").await
}

#[tokio::test]
async fn oss_over_https() -> Result<()> {
    object_https(Backend::Oss, "oss_over_https").await
}

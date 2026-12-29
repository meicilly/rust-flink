//! Real TLS handshakes with a private test CA. The keys in tests/tls are
//! loopback fixtures only. The server certificate has no IP address SAN.
use flink_yarn::{
    DefaultYarnResourceManagerClientFactory, HttpYarnClient, RenewingDelegationTokenManager,
    StaticDelegationTokenProvider, YarnClient, YarnClientTransportConfig, YarnSecurityConfig,
    YarnTlsConfig,
};
use rh_common_error::{ErrorCode, Result};
use rustls::{
    pki_types::CertificateDer, server::WebPkiClientVerifier, RootCertStore, ServerConfig,
};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    task::JoinHandle,
    time::timeout,
};
use tokio_rustls::TlsAcceptor;

const CA: &[u8] = include_bytes!("tls/ca.pem");
const NAME: &str = "rm.example.test";

fn cert(mut pem: &[u8]) -> CertificateDer<'static> {
    rustls_pemfile::certs(&mut pem).next().unwrap().unwrap()
}

fn acceptor(mutual: bool) -> TlsAcceptor {
    #[allow(deprecated, reason = "ring is the workspace TLS provider")]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap();
    let builder = if mutual {
        let mut roots = RootCertStore::empty();
        roots.add(cert(CA)).unwrap();
        let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
            .build()
            .unwrap();
        builder.with_client_cert_verifier(verifier)
    } else {
        builder.with_no_client_auth()
    };
    let key = rustls_pemfile::private_key(&mut include_bytes!("tls/server-key.pem").as_slice())
        .unwrap()
        .unwrap();
    TlsAcceptor::from(Arc::new(
        builder
            .with_single_cert(vec![cert(include_bytes!("tls/server.pem"))], key)
            .unwrap(),
    ))
}

fn tls() -> YarnTlsConfig {
    YarnTlsConfig {
        ca_pem: Some(CA.to_vec()),
        server_name: Some(NAME.into()),
        ..Default::default()
    }
}

fn config(url: String) -> YarnClientTransportConfig {
    YarnClientTransportConfig {
        rm_endpoints: vec![url],
        max_retries: 0,
        connect_timeout_ms: 2000,
        read_timeout_ms: 2000,
        ..Default::default()
    }
}

async fn server(mutual: bool, response: String) -> (String, JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let stream = acceptor(mutual).accept(stream).await.unwrap();
        assert_eq!(stream.get_ref().1.server_name(), Some(NAME));
        if mutual {
            assert_eq!(
                stream.get_ref().1.peer_certificates().unwrap(),
                [cert(include_bytes!("tls/client.pem"))]
            );
        }
        let mut stream = BufReader::new(stream);
        let mut request = String::new();
        while !request.ends_with("\r\n\r\n") {
            assert_ne!(stream.read_line(&mut request).await.unwrap(), 0);
        }
        let length: usize = request
            .lines()
            .find_map(|line| line.strip_prefix("Content-Length: "))
            .unwrap()
            .parse()
            .unwrap();
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await.unwrap();
        request.push_str(std::str::from_utf8(&body).unwrap());
        stream.write_all(response.as_bytes()).await.unwrap();
        stream.shutdown().await.unwrap();
        request
    });
    (url, task)
}

fn ok(json: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{json}",
        json.len()
    )
}

#[tokio::test]
async fn https_ha_replays_put_and_refreshes_authentication_on_the_tls_hop() -> Result<()> {
    let (active, active_task) = server(false, ok("{}")).await;
    let location =
        format!("{active}/ws/v1/cluster/apps/application_123_0007/state?ha=1&delegation=stale");
    let (standby, standby_task) = server(
        false,
        format!("HTTP/1.1 307 Redirect\r\nLocation: {location}\r\nContent-Length: 0\r\n\r\n"),
    )
    .await;
    let mut policy = config(standby);
    policy.rm_endpoints.push(active);
    let client = DefaultYarnResourceManagerClientFactory::new(policy)?
        .with_tls(tls())?
        .with_token_provider(Arc::new(StaticDelegationTokenProvider::new(
            YarnSecurityConfig {
                spnego_token: Some("ticket".into()),
                delegation_token: Some("dt+/=".into()),
                ..Default::default()
            },
        )))
        .create_yarn_client();
    client
        .kill_application("application_123_0007".parse()?)
        .await?;
    let standby = standby_task.await.unwrap();
    let active = active_task.await.unwrap();
    for request in [&standby, &active] {
        assert!(request.starts_with("PUT /ws/v1/cluster/apps/application_123_0007/state?"));
        assert!(request.ends_with(r#"{"state":"KILLED"}"#));
        assert!(request.contains("\r\nAuthorization: Negotiate ticket\r\n"));
        assert!(request.contains("\r\nX-Hadoop-Delegation-Token: dt+/=\r\n"));
        assert_eq!(request.matches("delegation=").count(), 1);
        assert!(request.contains("delegation=dt%2B%2F%3D HTTP/1.1"));
        assert!(!request.contains("stale"));
    }
    assert!(active.contains("?ha=1&"));
    Ok(())
}

#[tokio::test]
async fn mutual_tls_authenticates_the_renewal_client_with_a_pem_identity() -> Result<()> {
    let (url, task) = server(true, ok(r#"{"expiration-time":4102444800000}"#)).await;
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/tls");
    let identity = YarnTlsConfig {
        server_name: Some(NAME.into()),
        ..Default::default()
    }
    .with_ca_file(dir.join("ca.pem"))?
    .with_client_identity_files(dir.join("client.pem"), dir.join("client-key.pem"))?;
    assert!(!format!("{identity:?}").contains("PRIVATE KEY"));
    let service = RenewingDelegationTokenManager::new_with_tls(
        YarnSecurityConfig {
            spnego_token: Some("ticket".into()),
            delegation_token: Some("original".into()),
            ..Default::default()
        },
        config(url),
        identity,
    )?;
    assert_eq!(
        service.renew().await?.delegation_token.as_deref(),
        Some("original")
    );
    let request = task.await.unwrap();
    assert!(request.starts_with("POST /ws/v1/cluster/delegation-token/expiration HTTP/1.1"));
    assert!(request.contains("\r\nHadoop-YARN-RM-Delegation-Token: original\r\n"));
    assert!(request.contains("\r\nAuthorization: Negotiate ticket\r\n"));
    Ok(())
}

#[tokio::test]
async fn https_rejects_unknown_issuer_wrong_name_and_missing_client_certificate() -> Result<()> {
    let untrusted = YarnTlsConfig {
        ca_pem: Some(include_bytes!("tls/untrusted.pem").to_vec()),
        ..tls()
    };
    let wrong_name = YarnTlsConfig {
        server_name: None,
        ..tls()
    };
    for (mutual, tls) in [(false, untrusted), (false, wrong_name), (true, tls())] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            assert!(acceptor(mutual).accept(socket).await.is_err());
        });
        let error = HttpYarnClient::new(config(url))?
            .with_tls(tls)?
            .list_applications()
            .await
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::Network);
        timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap();
    }
    Ok(())
}

#[tokio::test]
async fn https_rejects_downgrade_even_to_an_explicit_http_origin() -> Result<()> {
    let (url, task) = server(
        false,
        "HTTP/1.1 307 Redirect\r\nLocation: http://127.0.0.1:1/apps\r\n\r\n".into(),
    )
    .await;
    let mut policy = config(url);
    policy.rm_endpoints.push("http://127.0.0.1:1".into());
    let error = HttpYarnClient::new(policy)?
        .with_tls(tls())?
        .list_applications()
        .await
        .unwrap_err();
    assert!(error.message.contains("HTTPS to HTTP"));
    task.await.unwrap();
    Ok(())
}

#[test]
fn incomplete_or_mismatched_client_keys_fail_before_connecting() -> Result<()> {
    let client = HttpYarnClient::new(config("https://localhost".into()))?;
    for key in [None, Some(include_bytes!("tls/server-key.pem").to_vec())] {
        let identity = YarnTlsConfig {
            client_certificate_pem: Some(include_bytes!("tls/client.pem").to_vec()),
            client_key_pem: key,
            ..tls()
        };
        assert!(client.clone().with_tls(identity).is_err());
    }
    Ok(())
}

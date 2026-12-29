//! Loopback WebHDFS peers with independent TLS handshakes. The private keys
//! under tests/tls are test fixtures only. No CA signing key is stored.
use flink_filesystems::{
    FileSystem, FileSystemRegistry, HadoopFileSystem, Path, TlsConfig, WebHdfsConfig, WriteMode,
};
use rh_common_error::{ErrorCode, Result};
use rustls::{
    pki_types::CertificateDer, server::WebPkiClientVerifier, RootCertStore, ServerConfig,
};
use std::{io, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_rustls::{server::TlsStream, TlsAcceptor};

const CA: &[u8] = include_bytes!("tls/ca.pem");
const SERVER: &[u8] = include_bytes!("tls/server.pem");
const UNTRUSTED: &[u8] = include_bytes!("tls/untrusted-server.pem");
const CLIENT: &[u8] = include_bytes!("tls/client.pem");
const CLIENT_KEY: &[u8] = include_bytes!("tls/client-key.pem");
const TOKEN: &str = "token+/=&";
const WAIT: Duration = Duration::from_secs(5);

fn certificate(mut pem: &[u8]) -> CertificateDer<'static> {
    rustls_pemfile::certs(&mut pem).next().unwrap().unwrap()
}

fn tls() -> TlsConfig {
    TlsConfig {
        ca_pem: Some(CA.to_vec()),
        ..TlsConfig::default()
    }
}

fn config(endpoint: String) -> WebHdfsConfig {
    WebHdfsConfig {
        endpoint,
        delegation_token: Some(TOKEN.into()),
        kerberos_auth_header: Some("ticket".into()),
        connect_timeout_ms: 3000,
        read_timeout_ms: 3000,
        ..WebHdfsConfig::default()
    }
}

struct Request {
    head: String,
    body: Vec<u8>,
    sni: Option<String>,
}

impl Request {
    fn check(&self, method: &str, target: &str) {
        assert!(
            self.head
                .starts_with(&format!("{method} {target} HTTP/1.1\r\n")),
            "{}",
            self.head
        );
    }

    fn check_name_node(&self, method: &str, operation: &str) {
        self.check(
            method,
            &format!("/webhdfs/v1{operation}&delegation=token%2B%2F%3D%26"),
        );
        assert!(self
            .head
            .contains(&format!("\r\nx-hadoop-delegation-token: {TOKEN}\r\n")));
        assert!(self
            .head
            .contains("\r\nauthorization: Negotiate ticket\r\n"));
        assert!(self.body.is_empty());
    }

    fn check_data_node(&self, method: &str, target: &str) {
        self.check(method, target);
        assert!(!self.head.contains("authorization:"));
        assert!(!self.head.contains("x-hadoop-delegation-token:"));
    }
}

struct Node {
    listener: TcpListener,
    acceptor: TlsAcceptor,
    addr: SocketAddr,
}

impl Node {
    async fn new(server: &[u8], mutual: bool) -> Self {
        #[allow(
            deprecated,
            reason = "ring is the only TLS provider enabled in this workspace"
        )]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap();
        let builder = if mutual {
            let mut roots = RootCertStore::empty();
            roots.add(certificate(CA)).unwrap();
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
        let config = builder
            .with_single_cert(vec![certificate(server)], key)
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        Self {
            listener,
            acceptor: TlsAcceptor::from(Arc::new(config)),
            addr,
        }
    }

    async fn accept(&self) -> io::Result<TlsStream<TcpStream>> {
        timeout(WAIT, async {
            let (socket, _) = self.listener.accept().await?;
            self.acceptor.accept(socket).await
        })
        .await
        .unwrap()
    }

    async fn redirect(&self, location: &str) -> Request {
        self.respond(307, &format!("Location: {location}\r\n"), &[])
            .await
    }

    async fn respond(&self, status: u16, headers: &str, bytes: &[u8]) -> Request {
        let stream = self.accept().await.unwrap();
        let session = stream.get_ref().1;
        let sni = session.server_name().map(str::to_owned);
        if let Some(chain) = session.peer_certificates() {
            assert_eq!(chain, [certificate(CLIENT)]);
        }
        let mut reader = BufReader::new(stream);
        let mut head = String::new();
        while !head.ends_with("\r\n\r\n") {
            assert_ne!(reader.read_line(&mut head).await.unwrap(), 0);
        }
        assert!(
            head.contains(&format!("\r\nhost: {}\r\n", self.addr))
                || head.contains(&format!("\r\nhost: localhost:{}\r\n", self.addr.port()))
        );
        let len = head
            .lines()
            .find_map(|line| line.strip_prefix("Content-Length: "))
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let mut body = Vec::new();
        if status == 307 && len > 0 {
            assert!(head.contains("Expect: 100-continue\r\n"));
            assert!(reader.buffer().is_empty());
        } else {
            if head.contains("Expect: 100-continue\r\n") {
                reader
                    .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
                    .await
                    .unwrap();
                reader.flush().await.unwrap();
            }
            body.resize(len, 0);
            reader.read_exact(&mut body).await.unwrap();
        }
        let response = format!(
            "HTTP/1.1 {status} Mock\r\n{headers}Content-Length: {}\r\n\r\n",
            bytes.len()
        );
        reader.write_all(response.as_bytes()).await.unwrap();
        reader.write_all(bytes).await.unwrap();
        reader.flush().await.unwrap();
        Request { head, body, sni }
    }
}

#[tokio::test]
async fn https_create_open_and_metadata_forward_delegation_on_both_hops() -> Result<()> {
    let nn = Node::new(SERVER, false).await;
    let dn = Node::new(SERVER, false).await;
    let registry = FileSystemRegistry::new();
    registry.register_hdfs_with_tls(config(format!("https://{}", nn.addr)), tls())?;
    let (fs, dir) = registry.resolve("hdfs://nameservice/dir")?;
    let file = dir.join("a b")?;
    let data = b"\0\xffabc";
    // Exercise the synchronous API from a thread without a Tokio runtime.
    let client = std::thread::spawn(move || -> Result<()> {
        fs.write(&file, data, WriteMode::NoOverwrite)?;
        assert_eq!(fs.read(&file)?, data);
        let status = fs.stat(&file)?;
        assert_eq!(status.len, data.len() as u64);
        assert_eq!(status.path, file);
        assert_eq!(status.modified_time_ms, 123);
        assert_eq!(fs.list_status(&dir)?, [status]);
        fs.delete(&file, false)
    });

    let create = nn
        .redirect(&format!(
            "https://localhost:{}/write?op=CREATE",
            dn.addr.port()
        ))
        .await;
    create.check_name_node("PUT", "/dir/a%20b?op=CREATE&overwrite=false");
    let upload = dn.respond(201, "", &[]).await;
    upload.check_data_node("PUT", "/write?op=CREATE&delegation=token%2B%2F%3D%26");
    assert_eq!(upload.sni.as_deref(), Some("localhost"));
    assert_eq!(upload.body, data);
    let open = nn
        .redirect(&format!("https://{}/read?offset=0", dn.addr))
        .await;
    open.check_name_node("GET", "/dir/a%20b?op=OPEN");
    let download = dn.respond(200, "", &upload.body).await;
    download.check_data_node("GET", "/read?offset=0&delegation=token%2B%2F%3D%26");
    assert_eq!(download.sni, None);

    nn.respond(
        200,
        "",
        br#"{"FileStatus":{"type":"FILE","length":5,"modificationTime":123}}"#,
    )
    .await
    .check_name_node("GET", "/dir/a%20b?op=GETFILESTATUS");
    nn.respond(200, "", br#"{"FileStatuses":{"FileStatus":[{"pathSuffix":"a b","type":"FILE","length":5,"modificationTime":123}]}}"#)
        .await.check_name_node("GET", "/dir?op=LISTSTATUS");
    nn.respond(200, "", br#"{"boolean":true}"#)
        .await
        .check_name_node("DELETE", "/dir/a%20b?op=DELETE&recursive=false");
    client.join().unwrap()
}

#[tokio::test]
async fn swebhdfs_append_uses_mutual_tls_and_preserves_the_datanode_token() -> Result<()> {
    let nn = Node::new(SERVER, true).await;
    let dn = Node::new(SERVER, true).await;
    let identity = TlsConfig {
        ca_file: Some(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/tls/ca.pem")),
        client_cert_pem: Some(CLIENT.to_vec()),
        client_key_pem: Some(CLIENT_KEY.to_vec()),
        server_name: Some("localhost".into()),
        ..TlsConfig::default()
    };
    let file = Path::parse(&format!("swebhdfs://{}/file", nn.addr))?;
    let fs =
        HadoopFileSystem::with_tls(config(String::new()), identity)?.with_scheme(file.scheme())?;
    // A blocking caller inside Tokio must not attempt a nested block_on.
    let client = tokio::task::spawn_blocking(move || fs.append(&file, b"more"));
    let append = nn
        .redirect(&format!(
            "//{}/append?delegation=dn%2B%3D&op=APPEND",
            dn.addr
        ))
        .await;
    append.check_name_node("POST", "/file?op=APPEND");
    let upload = dn.respond(200, "", &[]).await;
    upload.check_data_node("POST", "/append?delegation=dn%2B%3D&op=APPEND");
    assert_eq!(upload.body, b"more");
    for request in [append, upload] {
        assert_eq!(request.sni.as_deref(), Some("localhost"));
        assert!(request
            .head
            .contains("content-type: application/octet-stream\r\n"));
    }
    client.await.unwrap()
}

#[tokio::test]
async fn untrusted_namenode_and_datanode_certificates_fail_before_http() -> Result<()> {
    let trusted = Node::new(SERVER, false).await;
    let unrelated = Node::new(UNTRUSTED, false).await;
    for redirect in [false, true] {
        let addr = if redirect {
            trusted.addr
        } else {
            unrelated.addr
        };
        let fs = HadoopFileSystem::with_tls(config(format!("https://{addr}")), tls())?;
        let file = Path::parse("hdfs://cluster/file")?;
        let client = tokio::task::spawn_blocking(move || fs.read(&file));
        if redirect {
            trusted
                .redirect(&format!("https://{}/open", unrelated.addr))
                .await
                .check_name_node("GET", "/file?op=OPEN");
        }
        assert!(unrelated.accept().await.is_err());
        let err = client.await.unwrap().unwrap_err();
        assert_eq!(err.code, ErrorCode::Network);
        assert!(
            err.message.contains("TLS") && err.message.contains("UnknownIssuer"),
            "{err}"
        );
        assert!(!err.message.contains("token"));
    }
    Ok(())
}

#[tokio::test]
async fn trusted_ca_does_not_bypass_server_name_verification() -> Result<()> {
    let nn = Node::new(SERVER, false).await;
    let tls = TlsConfig {
        server_name: Some("other.example.test".into()),
        ..tls()
    };
    let fs = HadoopFileSystem::with_tls(config(format!("swebhdfs://{}", nn.addr)), tls)?;
    let path = Path::parse("hdfs://cluster/file")?;
    let client = tokio::task::spawn_blocking(move || fs.exists(&path));
    assert!(nn.accept().await.is_err());
    let err = client.await.unwrap().unwrap_err();
    assert_eq!(err.code, ErrorCode::Network);
    assert!(
        err.message.contains("TLS") && err.message.contains("certificate"),
        "{err}"
    );
    Ok(())
}

#[tokio::test]
async fn plaintext_redirect_requires_opt_in_and_does_not_forward_credentials() -> Result<()> {
    let nn = Node::new(SERVER, false).await;
    let plain = TcpListener::bind("127.0.0.1:0").await?;
    let location = format!("http://{}/read", plain.local_addr()?);
    for allow_http_redirects in [false, true] {
        let fs = HadoopFileSystem::with_tls(
            config(format!("https://{}", nn.addr)),
            TlsConfig {
                allow_http_redirects,
                ..tls()
            },
        )?;
        let path = Path::parse("hdfs://cluster/file")?;
        let client = tokio::task::spawn_blocking(move || fs.read(&path));
        nn.redirect(&location)
            .await
            .check_name_node("GET", "/file?op=OPEN");
        if allow_http_redirects {
            let (socket, _) = timeout(WAIT, plain.accept()).await.unwrap()?;
            let mut stream = BufReader::new(socket);
            let mut request = String::new();
            while !request.ends_with("\r\n\r\n") {
                assert_ne!(stream.read_line(&mut request).await?, 0);
            }
            assert!(request.starts_with("GET /read HTTP/1.1\r\n"));
            assert!(!request.contains("authorization:") && !request.contains("token"));
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .await?;
            assert_eq!(client.await.unwrap()?, b"ok");
        } else {
            let err = client.await.unwrap().unwrap_err();
            assert_eq!(err.code, ErrorCode::Config);
            assert!(err.message.contains("HTTPS to HTTP"));
        }
    }
    Ok(())
}

#[test]
fn tls_rejects_malformed_roots_incomplete_identities_and_key_mismatches() {
    for invalid in [
        TlsConfig {
            ca_pem: Some(b"not PEM".to_vec()),
            ..tls()
        },
        TlsConfig {
            client_cert_pem: Some(CLIENT.to_vec()),
            ..tls()
        },
        TlsConfig {
            client_key_pem: Some(CLIENT_KEY.to_vec()),
            ..tls()
        },
        TlsConfig {
            client_cert_pem: Some(SERVER.to_vec()),
            client_key_pem: Some(CLIENT_KEY.to_vec()),
            ..tls()
        },
        TlsConfig {
            server_name: Some("localhost:443".into()),
            ..tls()
        },
    ] {
        let err = HadoopFileSystem::with_tls(WebHdfsConfig::default(), invalid)
            .err()
            .unwrap();
        assert_eq!(err.code, ErrorCode::Config);
        assert!(!err.message.contains("PRIVATE KEY"));
    }
}

#[tokio::test]
async fn registry_preserves_aliases_and_rejects_plaintext_swebhdfs_endpoints() -> Result<()> {
    let nn = Node::new(SERVER, false).await;
    let registry = FileSystemRegistry::new();
    registry.register_hdfs_with_tls(config(format!("swebhdfs://{}/gateway", nn.addr)), tls())?;
    for scheme in ["swebhdfs", "webhdfs"] {
        let (fs, file) = registry.resolve(&format!("{scheme}://cluster/file"))?;
        assert_eq!(fs.scheme(), scheme);
        let client =
            tokio::task::spawn_blocking(move || fs.write(&file, b"direct", WriteMode::Overwrite));
        let request = nn.respond(201, "", &[]).await;
        request.check(
            "PUT",
            "/gateway/webhdfs/v1/file?op=CREATE&overwrite=true&delegation=token%2B%2F%3D%26",
        );
        assert_eq!(request.body, b"direct");
        client.await.unwrap()?;
    }
    for scheme in ["http", "webhdfs"] {
        registry.register_hdfs(config(format!("{scheme}://node")))?;
        assert!(registry.resolve("swebhdfs://node/file").is_err());
    }
    Ok(())
}

#[test]
fn stalled_tls_handshake_respects_the_connect_timeout() -> Result<()> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let mut settings = config(format!("https://{}", listener.local_addr()?));
    settings.connect_timeout_ms = 30;
    let fs = HadoopFileSystem::with_tls(settings, tls())?;
    let err = fs.read(&Path::parse("hdfs://node/file")?).unwrap_err();
    assert_eq!(err.code, ErrorCode::Network);
    assert!(err.message.contains("TLS handshake timed out"), "{err}");
    Ok(())
}

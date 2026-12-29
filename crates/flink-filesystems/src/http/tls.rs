use super::config;
use rh_common_error::Result;
use rustls::{
    pki_types::{CertificateDer, ServerName},
    ClientConfig, ClientConnection, RootCertStore,
};
use std::{
    env, fs, io,
    net::TcpStream,
    path::PathBuf,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::runtime::{Builder, Handle};
use tokio_rustls::TlsConnector;

/// Trust and client identity for HTTPS connections, including redirects.
///
/// By default, load the system PEM bundle from `SSL_CERT_FILE` or a standard
/// Unix location. Supplying custom CAs replaces the system trust store.
#[derive(Clone, Default)]
pub struct TlsConfig {
    /// One or more PEM-encoded CA certificates.
    pub ca_pem: Option<Vec<u8>>,
    /// A PEM bundle on disk. Can be combined with `ca_pem`.
    pub ca_file: Option<PathBuf>,
    /// Client certificate chain, leaf first. Requires `client_key_pem`.
    pub client_cert_pem: Option<Vec<u8>>,
    /// Unencrypted PKCS#1, PKCS#8 or SEC1 private key for mutual TLS.
    pub client_key_pem: Option<Vec<u8>>,
    /// Override certificate verification name and SNI for every HTTPS hop.
    /// By default each connection verifies its own URL host.
    pub server_name: Option<String>,
    /// Permit redirects from HTTPS to plaintext HTTP. Disabled by default.
    pub allow_http_redirects: bool,
}

fn certificates(mut pem: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
    let certs = rustls_pemfile::certs(&mut pem)
        .collect::<io::Result<Vec<_>>>()
        .map_err(|_| config("invalid TLS certificate PEM"))?;
    if certs.is_empty() {
        return Err(config("no TLS certificates in PEM"));
    }
    Ok(certs)
}

fn system_bundle() -> Result<Vec<u8>> {
    if let Some(path) = env::var_os("SSL_CERT_FILE") {
        return fs::read(path).map_err(|e| config(format!("cannot read SSL_CERT_FILE: {e}")));
    }
    [
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/ca-bundle.pem",
        "/etc/ssl/cert.pem",
        "/usr/local/share/certs/ca-root-nss.crt",
    ]
    .iter()
    .find_map(|path| fs::read(path).ok())
    .ok_or_else(|| config("no system TLS CA bundle found; set SSL_CERT_FILE or supply a CA"))
}

impl TlsConfig {
    fn roots(&self) -> Result<RootCertStore> {
        let mut roots = RootCertStore::empty();
        if self.ca_pem.is_none() && self.ca_file.is_none() {
            // System bundles can contain legacy certificates unsupported by webpki.
            roots.add_parsable_certificates(certificates(&system_bundle()?)?);
            if roots.is_empty() {
                return Err(config("no usable system TLS roots"));
            }
        } else {
            let file = self
                .ca_file
                .as_ref()
                .map(fs::read)
                .transpose()
                .map_err(|e| config(format!("cannot read TLS CA file: {e}")))?;
            for pem in [self.ca_pem.as_deref(), file.as_deref()]
                .into_iter()
                .flatten()
            {
                for cert in certificates(pem)? {
                    roots
                        .add(cert)
                        .map_err(|_| config("invalid TLS CA certificate"))?;
                }
            }
        }
        Ok(roots)
    }

    pub(crate) fn build(self) -> Result<TlsClient> {
        // Keep the provider local to this client. Applications may install their
        // own process-wide provider independently.
        #[allow(
            deprecated,
            reason = "ring is the only TLS provider enabled in this workspace"
        )]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| config(format!("invalid TLS protocol configuration: {e}")))?
            .with_root_certificates(self.roots()?);
        let client = match (self.client_cert_pem, self.client_key_pem) {
            (None, None) => builder.with_no_client_auth(),
            (Some(cert), Some(key)) => {
                let key = rustls_pemfile::private_key(&mut key.as_slice())
                    .map_err(|_| config("invalid TLS client private key PEM"))?
                    .ok_or_else(|| config("missing TLS client private key"))?;
                builder
                    .with_client_auth_cert(certificates(&cert)?, key)
                    .map_err(|_| {
                        config("invalid TLS client certificate or mismatched private key")
                    })?
            }
            _ => {
                return Err(config(
                    "TLS client certificate and key must be provided together",
                ))
            }
        };
        let server_name = self
            .server_name
            .map(ServerName::try_from)
            .transpose()
            .map_err(|_| config("invalid TLS server name override"))?;
        Ok(TlsClient {
            connector: TlsConnector::from(Arc::new(client)),
            server_name,
            allow_http_redirects: self.allow_http_redirects,
        })
    }
}

#[derive(Clone)]
pub(crate) struct TlsClient {
    connector: TlsConnector,
    server_name: Option<ServerName<'static>>,
    pub allow_http_redirects: bool,
}

impl TlsClient {
    pub fn system() -> Result<&'static Self> {
        static SYSTEM: OnceLock<TlsClient> = OnceLock::new();
        if let Some(client) = SYSTEM.get() {
            return Ok(client);
        }
        let client = TlsConfig::default().build()?;
        Ok(SYSTEM.get_or_init(|| client))
    }

    pub fn server_name(&self, host: &str) -> Result<ServerName<'static>> {
        if let Some(name) = &self.server_name {
            return Ok(name.clone());
        }
        ServerName::try_from(host.to_owned()).map_err(|_| config("invalid TLS server name"))
    }

    /// Negotiate with Tokio, then hand the same socket and rustls session back
    /// to the blocking HTTP/1.1 codec, including any buffered application data.
    pub fn connect(
        &self,
        socket: TcpStream,
        name: ServerName<'static>,
        timeout: Duration,
    ) -> io::Result<(TcpStream, ClientConnection)> {
        let connector = self.connector.clone();
        let handshake = move || {
            Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(async {
                    socket.set_nonblocking(true)?;
                    let socket = tokio::net::TcpStream::from_std(socket)?;
                    let stream = tokio::time::timeout(timeout, connector.connect(name, socket))
                        .await
                        .map_err(|_| {
                            io::Error::new(io::ErrorKind::TimedOut, "TLS handshake timed out")
                        })??;
                    let (socket, session) = stream.into_inner();
                    let socket = socket.into_std()?;
                    socket.set_nonblocking(false)?;
                    Ok((socket, session))
                })
        };
        // A synchronous filesystem call can also originate inside Tokio. Do
        // not nest block_on or depend on that caller's runtime making progress.
        if Handle::try_current().is_ok() {
            std::thread::Builder::new()
                .spawn(handshake)?
                .join()
                .map_err(|_| io::Error::other("TLS handshake worker panicked"))?
        } else {
            handshake()
        }
    }
}

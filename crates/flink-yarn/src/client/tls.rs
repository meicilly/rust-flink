//! Verified HTTPS for YARN REST and gateway requests.
use crate::config_error;
use rh_common_error::Result;
use rustls::{
    pki_types::{CertificateDer, ServerName},
    ClientConfig, RootCertStore,
};
use std::{fmt, fs, io, path::Path, sync::Arc};
use tokio_rustls::TlsConnector;

/// Trust anchors and optional client identity for YARN HTTPS endpoints.
/// The default uses SSL_CERT_FILE or the platform's PEM bundle. Explicit
/// anchors replace that bundle. Certificate and key bytes are never logged.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct YarnTlsConfig {
    /// One or more trusted CA certificates in PEM format.
    pub ca_pem: Option<Vec<u8>>,
    /// Client certificate chain, leaf first, for mutual TLS.
    pub client_certificate_pem: Option<Vec<u8>>,
    /// Unencrypted PEM private key matching the client leaf certificate.
    pub client_key_pem: Option<Vec<u8>>,
    /// Override the verified server name and SNI, leaving DNS and Host untouched.
    pub server_name: Option<String>,
}

impl fmt::Debug for YarnTlsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("YarnTlsConfig")
            .field("custom_ca", &self.ca_pem.is_some())
            .field("client_identity", &self.client_certificate_pem.is_some())
            .finish_non_exhaustive()
    }
}

impl YarnTlsConfig {
    /// Load a custom PEM trust bundle from a local file.
    pub fn with_ca_file(mut self, path: impl AsRef<Path>) -> Result<Self> {
        self.ca_pem = Some(fs::read(path)?);
        Ok(self)
    }

    /// Load a PEM client certificate chain and key from local files.
    pub fn with_client_identity_files(
        mut self,
        chain: impl AsRef<Path>,
        key: impl AsRef<Path>,
    ) -> Result<Self> {
        self.client_certificate_pem = Some(fs::read(chain)?);
        self.client_key_pem = Some(fs::read(key)?);
        Ok(self)
    }

    pub(super) fn build(self) -> Result<TlsSettings> {
        let mut roots = RootCertStore::empty();
        if let Some(pem) = self.ca_pem {
            for cert in certificates(&pem)? {
                roots
                    .add(cert)
                    .map_err(|_| config_error("invalid YARN CA certificate"))?;
            }
        } else {
            let bundle = std::env::var_os("SSL_CERT_FILE")
                .map(Into::into)
                .or_else(|| {
                    [
                        "/etc/ssl/certs/ca-certificates.crt",
                        "/etc/pki/tls/certs/ca-bundle.crt",
                        "/etc/ssl/cert.pem",
                    ]
                    .into_iter()
                    .map(std::path::PathBuf::from)
                    .find(|path| path.is_file())
                })
                .ok_or_else(|| config_error("no system CA bundle, configure YARN TLS anchors"))?;
            let (added, _) = roots.add_parsable_certificates(certificates(&fs::read(bundle)?)?);
            if added == 0 {
                return Err(config_error("no usable YARN trust anchors"));
            }
        }
        let builder = ClientConfig::builder_with_provider(crate::crypto_provider())
            .with_safe_default_protocol_versions()
            .map_err(|_| config_error("invalid YARN TLS protocol versions"))?
            .with_root_certificates(roots);
        let client_auth = self.client_certificate_pem.is_some();
        let config = match (self.client_certificate_pem, self.client_key_pem) {
            (None, None) => builder.with_no_client_auth(),
            (Some(chain), Some(key)) => {
                let key = rustls_pemfile::private_key(&mut key.as_slice())
                    .map_err(|_| config_error("invalid YARN client key PEM"))?
                    .ok_or_else(|| config_error("missing YARN client key"))?;
                builder
                    .with_client_auth_cert(certificates(&chain)?, key)
                    .map_err(|_| config_error("invalid YARN client certificate or key mismatch"))?
            }
            _ => {
                return Err(config_error(
                    "YARN mutual TLS requires both certificate and key",
                ))
            }
        };
        Ok(TlsSettings {
            connector: TlsConnector::from(Arc::new(config)),
            server_name: self.server_name.map(server_name).transpose()?,
            client_auth,
        })
    }
}

fn certificates(mut pem: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
    let chain = rustls_pemfile::certs(&mut pem)
        .collect::<io::Result<Vec<_>>>()
        .map_err(|_| config_error("invalid YARN certificate PEM"))?;
    if chain.is_empty() {
        return Err(config_error("missing YARN PEM certificate"));
    }
    Ok(chain)
}

fn server_name(host: String) -> Result<ServerName<'static>> {
    ServerName::try_from(host).map_err(|_| config_error("invalid YARN TLS server name"))
}

pub(super) struct TlsSettings {
    pub connector: TlsConnector,
    server_name: Option<ServerName<'static>>,
    client_auth: bool,
}

impl TlsSettings {
    pub fn name(&self, host: &str) -> Result<ServerName<'static>> {
        self.server_name
            .clone()
            .map_or_else(|| server_name(host.to_owned()), Ok)
    }

    pub fn requires_trusted_origin(&self) -> bool {
        self.client_auth || self.server_name.is_some()
    }
}

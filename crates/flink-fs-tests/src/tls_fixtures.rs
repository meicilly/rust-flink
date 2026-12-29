//! Embedded TLS certificates and helpers for loopback HTTPS/mTLS testing.
//!
//! All certificates and private keys in this module are **test fixtures only**
//! (EC P-256, valid 2020–2049, SAN `DNS:localhost, IP:127.0.0.1`), following the pattern
//! in `flink-filesystems/tests/tls/`. No CA signing key is stored.

use flink_filesystems::TlsConfig;
use rh_common_error::{ErrorCode, Result, RhError};
use rustls::{
    pki_types::{CertificateDer, PrivateKeyDer},
    server::WebPkiClientVerifier,
    ClientConfig, RootCertStore, ServerConfig,
};
use std::sync::Arc;
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// PEM-encoded test CA certificate trusted by [`TlsMaterials::client_tls_config`].
pub const CA_PEM: &[u8] = br#"-----BEGIN CERTIFICATE-----
MIIBqDCCAU6gAwIBAgIUMC9a9ocwJvnFaiFkRe3EyDzdVHgwCgYIKoZIzj0EAwIw
IDEeMBwGA1UEAwwVRmxpbmsgV2ViSERGUyB0ZXN0IENBMB4XDTIwMDEwMTAwMDAw
MFoXDTQ5MTIzMTAwMDAwMFowIDEeMBwGA1UEAwwVRmxpbmsgV2ViSERGUyB0ZXN0
IENBMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEm5C5EZaHY6j7EeMzx/3MBI9x
G5c1WdVO4EtD99uJrGQ8O7AO2sJQW95TYwAePD1CaqxJFIymBnm6UYVvLsjtM6Nm
MGQwEgYDVR0TAQH/BAgwBgEB/wIBADAOBgNVHQ8BAf8EBAMCAYYwHQYDVR0OBBYE
FKMVZCFu/hc70vKOo0nJGpGg6PblMB8GA1UdIwQYMBaAFKMVZCFu/hc70vKOo0nJ
GpGg6PblMAoGCCqGSM49BAMCA0gAMEUCIAR5MedgGayI4NJE0BH6yi1Bng/Ix5H5
TSLbQUjIJtkOAiEAwdpmRSIBq3HGYIgTjhRpOngTa6aCbyFhVsffsQq6LDc=
-----END CERTIFICATE-----
"#;

/// PEM-encoded server leaf certificate signed by [`CA_PEM`].
pub const SERVER_CERT_PEM: &[u8] = br#"-----BEGIN CERTIFICATE-----
MIIB2TCCAX+gAwIBAgIUBq9+vyce95vx0EUDsnZW4k8PIPgwCgYIKoZIzj0EAwIw
IDEeMBwGA1UEAwwVRmxpbmsgV2ViSERGUyB0ZXN0IENBMB4XDTIwMDEwMTAwMDAw
MFoXDTQ5MTIzMTAwMDAwMFowJDEiMCAGA1UEAwwZRmxpbmsgV2ViSERGUyB0ZXN0
IHNlcnZlcjBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABEOpCq0bt3fbIxOzF1/X
kZFq9vERS/x/zUZZBbgHz2a3x8lb+pjeug13sPvIOaRbJlyTZW4USm61VufAjlUC
PYijgZIwgY8wDAYDVR0TAQH/BAIwADAOBgNVHQ8BAf8EBAMCB4AwHQYDVR0OBBYE
FLOHqy4AU6Keis/VRZb0Y2mpHj0TMB8GA1UdIwQYMBaAFKMVZCFu/hc70vKOo0nJ
GpGg6PblMBMGA1UdJQQMMAoGCCsGAQUFBwMBMBoGA1UdEQQTMBGCCWxvY2FsaG9z
dIcEfwAAATAKBggqhkjOPQQDAgNIADBFAiBM67JLoLWqSEUL+f6aXIxJdRrgVLds
xh2yYnDWn8AFzAIhANMsnpIzqEuVryu6z/RAJEk5K/k6cBr7HxO+nl3Hcqby
-----END CERTIFICATE-----
"#;

/// PEM-encoded PKCS#8 private key matching [`SERVER_CERT_PEM`] and [`UNTRUSTED_SERVER_CERT_PEM`].
pub const SERVER_KEY_PEM: &[u8] = br#"-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg8LSS8uqys+jDbrjO
cbCAP4QGuLQHSp091yT7ywTIaxqhRANCAARDqQqtG7d32yMTsxdf15GRavbxEUv8
f81GWQW4B89mt8fJW/qY3roNd7D7yDmkWyZck2VuFEputVbnwI5VAj2I
-----END PRIVATE KEY-----
"#;

/// PEM-encoded client leaf certificate signed by [`CA_PEM`] for mutual TLS.
pub const CLIENT_CERT_PEM: &[u8] = br#"-----BEGIN CERTIFICATE-----
MIIBvDCCAWGgAwIBAgIUCEWdgfyleYEuN8dOpK7yKEqpGY4wCgYIKoZIzj0EAwIw
IDEeMBwGA1UEAwwVRmxpbmsgV2ViSERGUyB0ZXN0IENBMB4XDTIwMDEwMTAwMDAw
MFoXDTQ5MTIzMTAwMDAwMFowJDEiMCAGA1UEAwwZRmxpbmsgV2ViSERGUyB0ZXN0
IGNsaWVudDBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABDUSIUCqmP41fjd1M7zS
EXMkcVNEu29qRXVrt7ip0zqo6hwWPP4aCIH3bgYrn20p6q1u8Ng55kdCq2eKMKFn
XrKjdTBzMAwGA1UdEwEB/wQCMAAwDgYDVR0PAQH/BAQDAgeAMB0GA1UdDgQWBBQm
M0jZR0W4YyudZEu55OABTWe8MjAfBgNVHSMEGDAWgBSjFWQhbv4XO9LyjqNJyRqR
oOj25TATBgNVHSUEDDAKBggrBgEFBQcDAjAKBggqhkjOPQQDAgNJADBGAiEAj8kr
ecTmEAVHOjbcjc0/KQZC3vt1iNadtMMS8btBcUICIQD8x5g2SH3yOAWZRlWYCfE6
1OywOaK5Aoy56pcdUFD+gw==
-----END CERTIFICATE-----
"#;

/// PEM-encoded PKCS#8 private key matching [`CLIENT_CERT_PEM`].
pub const CLIENT_KEY_PEM: &[u8] = br#"-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQge7jMj9JRs7QsUdJA
dJje/862gPAiDaCpKz7HWSwRbOGhRANCAAQ1EiFAqpj+NX43dTO80hFzJHFTRLtv
akV1a7e4qdM6qOocFjz+GgiB924GK59tKeqtbvDYOeZHQqtnijChZ16y
-----END PRIVATE KEY-----
"#;

/// Independent root used to test a well-formed but incorrect trust store.
pub const UNTRUSTED_CA_PEM: &[u8] = br#"-----BEGIN CERTIFICATE-----
MIIBlDCCATmgAwIBAgIURjPMorHI+bwTBsnITbFRU48ggwAwCgYIKoZIzj0EAwIw
JjEkMCIGA1UEAwwbRmxpbmsgRlMgdGVzdHMgdW5yZWxhdGVkIENBMB4XDTIwMDEw
MTAwMDAwMFoXDTQ5MTIzMTAwMDAwMFowJjEkMCIGA1UEAwwbRmxpbmsgRlMgdGVz
dHMgdW5yZWxhdGVkIENBMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEQ92ojXKC
/bhK5SfZHifR6x/FDa9Sx3c0+ng2dzE6qi+PaniUtbGjcZYHEjwS6hYseiK5xr0Z
crPvVUy+OxfIVaNFMEMwEgYDVR0TAQH/BAgwBgEB/wIBADAOBgNVHQ8BAf8EBAMC
AYYwHQYDVR0OBBYEFDZeBIwJ+QbmSHcrAgPF4BcMNA+RMAoGCCqGSM49BAMCA0kA
MEYCIQDEx3NPR6+F5cBGhyrmyzB/0SupqC6fopZoUYDExUWvxQIhAIi2ph529Xs7
AIpbVIpc6jU6fP7pY9vh5HhJmytM/bbK
-----END CERTIFICATE-----
"#;

/// Same SANs and public key as the trusted server, signed by [`UNTRUSTED_CA_PEM`].
pub const UNTRUSTED_SERVER_CERT_PEM: &[u8] = br#"-----BEGIN CERTIFICATE-----
MIIB3jCCAYWgAwIBAgIUUJbzzHOPriFqsey6UECpQDEfZDgwCgYIKoZIzj0EAwIw
JjEkMCIGA1UEAwwbRmxpbmsgRlMgdGVzdHMgdW5yZWxhdGVkIENBMB4XDTIwMDEw
MTAwMDAwMFoXDTQ5MTIzMTAwMDAwMFowJDEiMCAGA1UEAwwZRmxpbmsgV2ViSERG
UyB0ZXN0IHNlcnZlcjBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABEOpCq0bt3fb
IxOzF1/XkZFq9vERS/x/zUZZBbgHz2a3x8lb+pjeug13sPvIOaRbJlyTZW4USm61
VufAjlUCPYijgZIwgY8wDAYDVR0TAQH/BAIwADAOBgNVHQ8BAf8EBAMCB4AwHQYD
VR0OBBYEFLOHqy4AU6Keis/VRZb0Y2mpHj0TMB8GA1UdIwQYMBaAFDZeBIwJ+Qbm
SHcrAgPF4BcMNA+RMBMGA1UdJQQMMAoGCCsGAQUFBwMBMBoGA1UdEQQTMBGCCWxv
Y2FsaG9zdIcEfwAAATAKBggqhkjOPQQDAgNHADBEAiBEipERqRJvc/OgA8cb1I4W
fQMjVD0vgaug6JMi9m4RKQIgBk/O8uKOMo/UmNJ64G3tnFCwuCHW9oOcUSdVgWCx
RJk=
-----END CERTIFICATE-----
"#;

/// Transport security mode for loopback mock servers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TlsMode {
    /// Plaintext HTTP/1.1 without TLS.
    #[default]
    Plain,
    /// HTTPS/TLS with the test CA-signed server certificate.
    Tls,
    /// HTTPS/TLS requiring a valid client certificate signed by [`CA_PEM`].
    Mtls,
    /// HTTPS/TLS serving [`UNTRUSTED_SERVER_CERT_PEM`] to verify rejection paths.
    UntrustedTls,
}

impl TlsMode {
    /// Returns `true` when this mode negotiates TLS.
    pub fn is_https(self) -> bool {
        !matches!(self, Self::Plain)
    }

    /// URL scheme matching this transport mode (`"http"` or `"https"`).
    pub fn url_scheme(self) -> &'static str {
        if self.is_https() {
            "https"
        } else {
            "http"
        }
    }
}

/// Helper constructor for `flink-filesystems` and `tokio-rustls` test credentials.
pub struct TlsMaterials;

impl TlsMaterials {
    /// Build a [`TlsConfig`] that trusts [`CA_PEM`] without a client certificate.
    pub fn client_tls_config() -> TlsConfig {
        TlsConfig {
            ca_pem: Some(CA_PEM.to_vec()),
            ..TlsConfig::default()
        }
    }

    /// Build a [`TlsConfig`] that trusts [`CA_PEM`] and presents the test client identity.
    pub fn client_mtls_config() -> TlsConfig {
        TlsConfig {
            ca_pem: Some(CA_PEM.to_vec()),
            client_cert_pem: Some(CLIENT_CERT_PEM.to_vec()),
            client_key_pem: Some(CLIENT_KEY_PEM.to_vec()),
            ..TlsConfig::default()
        }
    }

    /// Build a [`TlsConfig`] that trusts [`CA_PEM`] and overrides SNI/verification name.
    pub fn client_tls_config_with_server_name(name: impl Into<String>) -> TlsConfig {
        TlsConfig {
            ca_pem: Some(CA_PEM.to_vec()),
            server_name: Some(name.into()),
            ..TlsConfig::default()
        }
    }

    /// Build a [`TlsAcceptor`] for a mock server matching `mode`.
    ///
    /// Returns `Ok(None)` for [`TlsMode::Plain`].
    pub fn build_server_acceptor(mode: TlsMode) -> Result<Option<TlsAcceptor>> {
        let (server_pem, mutual) = match mode {
            TlsMode::Plain => return Ok(None),
            TlsMode::Tls => (SERVER_CERT_PEM, false),
            TlsMode::Mtls => (SERVER_CERT_PEM, true),
            TlsMode::UntrustedTls => (UNTRUSTED_SERVER_CERT_PEM, false),
        };
        #[allow(
            deprecated,
            reason = "ring is the only TLS provider enabled in this workspace"
        )]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| tls_error(format!("invalid TLS protocol configuration: {e}")))?;
        let builder = if mutual {
            let mut roots = RootCertStore::empty();
            roots
                .add(first_cert(CA_PEM)?)
                .map_err(|e| tls_error(format!("invalid test CA certificate: {e}")))?;
            let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .map_err(|e| tls_error(format!("failed to build client verifier: {e}")))?;
            builder.with_client_cert_verifier(verifier)
        } else {
            builder.with_no_client_auth()
        };
        let key = parse_private_key(SERVER_KEY_PEM)?;
        let config = builder
            .with_single_cert(vec![first_cert(server_pem)?], key)
            .map_err(|e| tls_error(format!("invalid server TLS certificate/key: {e}")))?;
        Ok(Some(TlsAcceptor::from(Arc::new(config))))
    }

    /// Build a [`TlsConnector`] trusting [`CA_PEM`] for direct async HTTPS/mTLS checks
    /// against mock servers (e.g., S3/OSS) without mutating process-wide `SSL_CERT_FILE`.
    pub fn build_test_client_connector(mtls: bool) -> Result<TlsConnector> {
        #[allow(
            deprecated,
            reason = "ring is the only TLS provider enabled in this workspace"
        )]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut roots = RootCertStore::empty();
        roots
            .add(first_cert(CA_PEM)?)
            .map_err(|e| tls_error(format!("invalid test CA certificate: {e}")))?;
        let builder = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| tls_error(format!("invalid TLS protocol configuration: {e}")))?
            .with_root_certificates(roots);
        let config = if mtls {
            let key = parse_private_key(CLIENT_KEY_PEM)?;
            builder
                .with_client_auth_cert(vec![first_cert(CLIENT_CERT_PEM)?], key)
                .map_err(|e| tls_error(format!("invalid client TLS certificate/key: {e}")))?
        } else {
            builder.with_no_client_auth()
        };
        Ok(TlsConnector::from(Arc::new(config)))
    }
}

fn tls_error(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

fn first_cert(mut pem: &[u8]) -> Result<CertificateDer<'static>> {
    rustls_pemfile::certs(&mut pem)
        .next()
        .ok_or_else(|| tls_error("missing certificate in PEM"))?
        .map_err(|e| tls_error(format!("invalid certificate PEM: {e}")))
}

fn parse_private_key(mut pem: &[u8]) -> Result<PrivateKeyDer<'static>> {
    rustls_pemfile::private_key(&mut pem)
        .map_err(|e| tls_error(format!("invalid private key PEM: {e}")))?
        .ok_or_else(|| tls_error("missing private key in PEM"))
}

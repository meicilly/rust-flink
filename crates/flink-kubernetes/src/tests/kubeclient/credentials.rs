use super::*;
use rustls::{server::WebPkiClientVerifier, RootCertStore, ServerConfig};
use std::{fs, path::PathBuf};
use tokio_rustls::TlsAcceptor;

// Offline fixtures for localhost only. Both ends of the test use the leaf
// key. The issuing CA's private key is not needed or stored.
const CA: &[u8] = b"-----BEGIN CERTIFICATE-----
MIIBPzCB5aADAgECAgEBMAoGCCqGSM49BAMCMBwxGjAYBgNVBAMMEUxvb3BiYWNr
IHRlc3RzIENBMCAXDTIwMDEwMTAwMDAwMFoYDzIxMjAwMTAxMDAwMDAwWjAcMRow
GAYDVQQDDBFMb29wYmFjayB0ZXN0cyBDQTBZMBMGByqGSM49AgEGCCqGSM49AwEH
A0IABCmHC+yeTdYNsiXV4mi88V1IT8RUVU3gFKhjl6TM1aUVp6zRHWls9IJoK8IG
h69VPxVcAuqLvvqgNApiYDz9ENWjFjAUMBIGA1UdEwEB/wQIMAYBAf8CAQAwCgYI
KoZIzj0EAwIDSQAwRgIhAMTXg/bfvQmbU6XaqULSWHlsvlqJb1VHr0REWmGe/QTV
AiEAkTvs/A1QzLRiF5pqmJUjyeZLqBR6xDAnne3k0DVdpGM=
-----END CERTIFICATE-----
";
const CERT: &[u8] = b"-----BEGIN CERTIFICATE-----
MIIBbTCCARKgAwIBAgIBAjAKBggqhkjOPQQDAjAcMRowGAYDVQQDDBFMb29wYmFj
ayB0ZXN0cyBDQTAgFw0yMDAxMDEwMDAwMDBaGA8yMTIwMDEwMTAwMDAwMFowFDES
MBAGA1UEAwwJbG9jYWxob3N0MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEIZVm
X6mF3ROe86vvQA9uQRIPztOuO/ilqDKTYnCgVpR16biziq/IvFcfi1ejqgRsUXeG
AYBoj/8Jx9cx18/6JKNLMEkwDAYDVR0TAQH/BAIwADAaBgNVHREEEzARgglsb2Nh
bGhvc3SHBH8AAAEwHQYDVR0lBBYwFAYIKwYBBQUHAwEGCCsGAQUFBwMCMAoGCCqG
SM49BAMCA0kAMEYCIQCLGciPJPVEZeSu7H6nGfpTdDif7c05hP7T6hQ4qduR1wIh
ALYzHcJrXQd66T9oou//ZKHoESELSSJHlqSVV+kWE/bt
-----END CERTIFICATE-----
";
const KEY: &[u8] = b"-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgGz6GfQ1w2D/zTSjn
z/d6r4yfZWCBkI2OQctQt+N0J4GhRANCAAQhlWZfqYXdE57zq+9AD25BEg/O0647
+KWoMpNicKBWlHXpuLOKr8i8Vx+LV6OqBGxRd4YBgGiP/wnH1zHXz/ok
-----END PRIVATE KEY-----
";

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Result<Self> {
        let dir = std::env::temp_dir().join(format!("flink-kube-test-{}", JobID::new()));
        fs::create_dir(&dir)?;
        let fixture = Self(dir);
        for (file, data) in [
            ("ca.crt", CA),
            ("client.crt", CERT),
            ("client.key", KEY),
            ("token", b"mounted-token\n".as_slice()),
            ("namespace", b"analytics\n".as_slice()),
        ] {
            fs::write(fixture.0.join(file), data)?;
        }
        Ok(fixture)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn projected_service_account_reads_token_namespace_and_ca() -> Result<()> {
    let fixture = Fixture::new()?;
    let config = KubeClientConfig::from_service_account(&fixture.0, "fd00::1", 6443)?;
    assert_eq!(config.server, "https://[fd00::1]:6443");
    assert_eq!(config.namespace, "analytics");
    assert_eq!(config.bearer_token.as_deref(), Some("mounted-token"));
    assert_eq!(config.ca_pem.as_deref(), Some(CA));
    assert!(!format!("{config:?}").contains("mounted-token"));
    FlinkKubeClientFactory::create(config)?;
    fs::write(fixture.0.join("token"), " \n")?;
    assert!(KubeClientConfig::from_service_account(&fixture.0, "localhost", 443).is_err());
    Ok(())
}

#[test]
fn yaml_resolves_current_context_relative_paths_and_quoted_credentials() -> Result<()> {
    let fixture = Fixture::new()?;
    let path = fixture.0.join("config");
    let yaml = r#"---
apiVersion: v1
kind: Config
clusters:
- name: unused
  cluster: {server: https://other}
- cluster:
    server: "https://localhost:6443/proxy/" # keep path
    certificate-authority: ca.crt
    insecure-skip-tls-verify: false
  name: local
contexts:
  - name: wrong
    context:
      cluster: unused
  - context: {cluster: local, user: robot, namespace: 'my-team'}
    name: 'selected'
current-context: selected
users:
- name: other
  user: {token: unused}
- user:
    token: 'secret#token:42'
    client-certificate: ./client.crt
    client-key: client.key
  name: robot
"#;
    fs::write(&path, yaml)?;
    let config = KubeClientConfig::from_kubeconfig(&path)?;
    let indented = format!("    {}", yaml.replace('\n', "\n    "));
    assert_eq!(
        KubeClientConfig::from_kubeconfig_str(&indented, &fixture.0)?,
        config
    );
    assert_eq!(config.server, "https://localhost:6443/proxy/");
    assert_eq!(config.namespace, "my-team");
    assert!(!config.insecure_skip_tls_verify);
    assert_eq!(config.bearer_token.as_deref(), Some("secret#token:42"));
    assert_eq!(config.ca_pem.as_deref(), Some(CA));
    assert_eq!(config.client_certificate_pem.as_deref(), Some(CERT));
    assert_eq!(config.client_key_pem.as_deref(), Some(KEY));
    assert_eq!(
        FlinkKubeClientFactory::from_kubeconfig(&path)?.namespace(),
        "my-team"
    );
    assert!(KubeClientConfig::from_kubeconfig_str(
        &yaml.replace("current-context: selected", "current-context: unknown"),
        &fixture.0
    )
    .is_err());
    Ok(())
}

#[test]
fn json_and_yaml_decode_inline_data_before_file_references() -> Result<()> {
    let json = json!({
        "current-context":"dev",
        "clusters":[{"name":"test","cluster":{"server":"https://localhost","certificate-authority":"missing",
            "certificate-authority-data":"Y2E=","insecure-skip-tls-verify":true}}],
        "contexts":[{"name":"dev","context":{"cluster":"test","user":"alice"}}],
        "users":[{"name":"alice","user":{"token":"abc","client-certificate-data":"Y2VydA==","client-key-data":"a2V5"}}]
    }).to_string();
    let yaml = r#"current-context: dev
clusters:
- name: test
  cluster:
    server: https://localhost
    insecure-skip-tls-verify: true
    certificate-authority-data: Y2E=
contexts:
- name: dev
  context: {cluster: test, user: alice}
users:
- name: alice
  user:
    client-certificate-data: |
      Y2Vy
      dA==
    client-key-data: a2V5
    token: abc
"#;
    for input in [json.as_str(), yaml] {
        let config = KubeClientConfig::from_kubeconfig_str(input, ".")?;
        assert_eq!(config.namespace, "default");
        assert_eq!(config.bearer_token.as_deref(), Some("abc"));
        assert!(config.insecure_skip_tls_verify);
        assert_eq!(config.ca_pem.unwrap(), b"ca");
        assert_eq!(config.client_certificate_pem.unwrap(), b"cert");
        assert_eq!(config.client_key_pem.unwrap(), b"key");
        for bad in ["Y2??", "Y2E==", "Y2E=A", "A==="] {
            assert!(
                KubeClientConfig::from_kubeconfig_str(&input.replace("Y2E=", bad), ".").is_err()
            );
        }
    }
    Ok(())
}

fn credentials(config: &mut KubeClientConfig) {
    config.ca_pem = Some(CA.into());
    config.client_certificate_pem = Some(CERT.into());
    config.client_key_pem = Some(KEY.into());
}

#[test]
fn validates_ca_identity_and_bearer_credentials_before_connecting() -> Result<()> {
    let mut config = KubeClientConfig::new("https://localhost:6443");
    credentials(&mut config);
    RustlsKubeTransport::new(&config)?;
    for bad in [
        b"bad".as_slice(),
        b"-----BEGIN CERTIFICATE-----\nYWJj\n-----END CERTIFICATE-----",
    ] {
        let mut invalid = config.clone();
        invalid.ca_pem = Some(bad.to_vec());
        assert!(RustlsKubeTransport::new(&invalid).is_err());
        invalid = config.clone();
        invalid.client_certificate_pem = Some(bad.to_vec());
        assert!(RustlsKubeTransport::new(&invalid).is_err());
        invalid = config.clone();
        invalid.client_key_pem = Some(bad.to_vec());
        assert!(RustlsKubeTransport::new(&invalid).is_err());
    }
    let mut invalid = config.clone();
    invalid.client_certificate_pem = Some(CA.into());
    assert!(RustlsKubeTransport::new(&invalid).is_err());
    invalid.client_certificate_pem = None;
    assert!(RustlsKubeTransport::new(&invalid).is_err());
    config.bearer_token = Some("a\r\nFake: header".into());
    assert!(RustlsKubeTransport::new(&config).is_err());
    Ok(())
}

#[tokio::test]
async fn tls_loopback_authenticates_client_and_validates_or_explicitly_skips_server_ca(
) -> Result<()> {
    let mut roots = RootCertStore::empty();
    roots
        .add(rustls_pemfile::certs(&mut &CA[..]).next().unwrap()?)
        .unwrap();
    let verifier =
        WebPkiClientVerifier::builder_with_provider(Arc::new(roots), transport::ring_provider())
            .build()
            .unwrap();
    let server = ServerConfig::builder_with_provider(transport::ring_provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_client_cert_verifier(verifier)
        .with_single_cert(
            rustls_pemfile::certs(&mut &CERT[..]).collect::<std::io::Result<_>>()?,
            rustls_pemfile::private_key(&mut &KEY[..])?.unwrap(),
        )
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(server));
    for insecure in [false, true] {
        let (listener, mut config) = bind().await?;
        config.server = format!("https://{}/proxy/", listener.local_addr()?);
        credentials(&mut config);
        if insecure {
            config.ca_pem = None;
            config.insecure_skip_tls_verify = true;
        }
        let transport = RustlsKubeTransport::new(&config)?;
        let serve = async {
            let (tcp, _) = listener.accept().await?;
            let mut tls = acceptor.accept(tcp).await?;
            assert_eq!(tls.get_ref().1.peer_certificates().unwrap().len(), 1);
            read_request(&mut tls, "GET", "/proxy/version").await?;
            respond(tls, 200, &json!({"major":"1"})).await
        };
        let call = async {
            let response = transport.request("GET", "/version", &[]).await?;
            assert_eq!(response.status, 200);
            assert_eq!(response.into_bytes().await?, br#"{"major":"1"}"#);
            Ok(())
        };
        timeout(LIMIT, async { tokio::try_join!(serve, call) })
            .await
            .unwrap()?;
    }
    Ok(())
}

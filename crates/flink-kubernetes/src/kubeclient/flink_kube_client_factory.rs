//! Credentials for a mounted ServiceAccount or the selected kubeconfig context.

use super::HttpKubeClient;
use crate::config_error;
use rh_common_error::Result;
use serde_json::Value;
use std::{env, fmt, fs, path::Path};

#[path = "kubeconfig_yaml.rs"]
mod yaml;

const SERVICE_ACCOUNT: &str = "/var/run/secrets/kubernetes.io/serviceaccount";

#[derive(Clone, PartialEq, Eq)]
pub struct KubeClientConfig {
    pub server: String,
    pub namespace: String,
    pub bearer_token: Option<String>,
    pub ca_pem: Option<Vec<u8>>,
    pub client_certificate_pem: Option<Vec<u8>>,
    pub client_key_pem: Option<Vec<u8>>,
    /// Only enable for tests with a self-signed serving certificate.
    pub insecure_skip_tls_verify: bool,
}

impl fmt::Debug for KubeClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KubeClientConfig")
            .field("server", &self.server)
            .field("namespace", &self.namespace)
            .field("insecure_skip_tls_verify", &self.insecure_skip_tls_verify)
            .finish_non_exhaustive()
    }
}

impl KubeClientConfig {
    pub fn new(server: impl Into<String>) -> Self {
        Self {
            server: server.into(),
            namespace: "default".into(),
            bearer_token: None,
            ca_pem: None,
            client_certificate_pem: None,
            client_key_pem: None,
            insecure_skip_tls_verify: false,
        }
    }

    pub fn in_cluster() -> Result<Self> {
        let host = env::var("KUBERNETES_SERVICE_HOST")
            .map_err(|_| config_error("missing KUBERNETES_SERVICE_HOST"))?;
        let port = env::var("KUBERNETES_SERVICE_PORT")
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| config_error("invalid or missing KUBERNETES_SERVICE_PORT"))?;
        Self::from_service_account(SERVICE_ACCOUNT, &host, port)
    }

    /// Also usable with a projected service account volume at a custom path.
    pub fn from_service_account(
        directory: impl AsRef<Path>,
        host: &str,
        port: u16,
    ) -> Result<Self> {
        let directory = directory.as_ref();
        let host = host.trim();
        if host.is_empty() || port == 0 || host.contains(['/', '?', '#', '@']) {
            return Err(config_error("invalid Kubernetes service address"));
        }
        let host = if host.parse::<std::net::Ipv6Addr>().is_ok() {
            format!("[{host}]")
        } else {
            host.into()
        };
        let mut config = Self::new(format!("https://{host}:{port}"));
        let read = |name: &str| -> Result<String> {
            let value = fs::read_to_string(directory.join(name))?.trim().to_owned();
            if value.is_empty() {
                return Err(config_error(format!("empty service account {name}")));
            }
            Ok(value)
        };
        config.bearer_token = Some(read("token")?);
        config.namespace = read("namespace")?;
        config.ca_pem = Some(fs::read(directory.join("ca.crt"))?);
        Ok(config)
    }

    pub fn from_kubeconfig(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        Self::from_kubeconfig_str(
            &fs::read_to_string(path)?,
            path.parent().unwrap_or(Path::new(".")),
        )
    }

    /// File references are relative to the kubeconfig, never to the selected context.
    pub fn from_kubeconfig_str(text: &str, directory: impl AsRef<Path>) -> Result<Self> {
        let directory = directory.as_ref();
        let text = text.trim_start_matches('\u{feff}');
        let document = if text.trim_start().starts_with('{') {
            serde_json::from_str(text)
                .map_err(|e| config_error(format!("invalid kubeconfig JSON: {e}")))?
        } else {
            yaml::parse(text)?
        };
        let current = required(&document, "current-context")?;
        let context = named(&document, "contexts", "context", current)?;
        let cluster = named(
            &document,
            "clusters",
            "cluster",
            required(context, "cluster")?,
        )?;
        let mut config = Self::new(required(cluster, "server")?);
        if let Some(namespace) = field(context, "namespace")? {
            config.namespace = namespace.into();
        }
        config.ca_pem = material(cluster, "certificate-authority", directory)?;
        config.insecure_skip_tls_verify = match &cluster["insecure-skip-tls-verify"] {
            Value::Null => false,
            Value::Bool(value) => *value,
            Value::String(value) if value == "true" || value == "false" => value == "true",
            _ => return Err(config_error("invalid insecure-skip-tls-verify")),
        };
        if let Some(name) = field(context, "user")? {
            let user = named(&document, "users", "user", name)?;
            config.bearer_token = field(user, "token")?.map(str::to_owned);
            config.client_certificate_pem = material(user, "client-certificate", directory)?;
            config.client_key_pem = material(user, "client-key", directory)?;
            if config.client_certificate_pem.is_some() != config.client_key_pem.is_some() {
                return Err(config_error("incomplete client certificate/key pair"));
            }
        }
        Ok(config)
    }
}

pub struct FlinkKubeClientFactory;

impl FlinkKubeClientFactory {
    pub fn create(config: KubeClientConfig) -> Result<HttpKubeClient> {
        HttpKubeClient::new(config)
    }

    pub fn in_cluster() -> Result<HttpKubeClient> {
        Self::create(KubeClientConfig::in_cluster()?)
    }

    pub fn from_kubeconfig(path: impl AsRef<Path>) -> Result<HttpKubeClient> {
        Self::create(KubeClientConfig::from_kubeconfig(path)?)
    }
}

fn field<'a>(object: &'a Value, key: &str) -> Result<Option<&'a str>> {
    match &object[key] {
        Value::Null => Ok(None),
        Value::String(s) => Ok(Some(s.trim()).filter(|s| !s.is_empty())),
        _ => Err(config_error(format!("invalid kubeconfig field {key}"))),
    }
}

fn required<'a>(object: &'a Value, key: &str) -> Result<&'a str> {
    field(object, key)?.ok_or_else(|| config_error(format!("missing kubeconfig field {key}")))
}

fn named<'a>(document: &'a Value, list: &str, kind: &str, name: &str) -> Result<&'a Value> {
    let mut entries = document[list]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|entry| entry["name"] == name);
    let selected = entries
        .next()
        .and_then(|entry| entry.get(kind))
        .filter(|object| object.is_object())
        .ok_or_else(|| config_error(format!("unknown kubeconfig {kind} {name}")))?;
    if entries.next().is_some() {
        return Err(config_error(format!("duplicate kubeconfig {kind} {name}")));
    }
    Ok(selected)
}

fn material(object: &Value, key: &str, directory: &Path) -> Result<Option<Vec<u8>>> {
    if let Some(encoded) = field(object, &format!("{key}-data"))? {
        return Ok(Some(decode_data(encoded).ok_or_else(|| {
            config_error(format!("invalid base64 in {key}-data"))
        })?));
    }
    field(object, key)?
        .map(|path| fs::read(directory.join(path)))
        .transpose()
        .map_err(Into::into)
}

/// Kubernetes byte fields use standard padded base64. Ignore line folding in YAML.
fn decode_data(input: &str) -> Option<Vec<u8>> {
    let mut result = Vec::new();
    let mut bits = 0u32;
    let mut pending = 0;
    let mut padding = 0;
    for byte in input.bytes().filter(|b| !b.is_ascii_whitespace()) {
        if byte == b'=' {
            padding += 1;
            if padding > 2 {
                return None;
            }
            continue;
        }
        if padding != 0 {
            return None;
        }
        let n = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        bits = (bits << 6) | u32::from(n);
        pending += 6;
        if pending >= 8 {
            pending -= 8;
            result.push((bits >> pending) as u8);
        }
    }
    (pending == padding * 2 && bits & ((1 << pending) - 1) == 0 && !result.is_empty())
        .then_some(result)
}

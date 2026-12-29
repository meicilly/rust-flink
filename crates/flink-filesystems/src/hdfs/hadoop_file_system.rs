use crate::{
    crypto::encode_path,
    http::{config, error, Client, Request, Response, TlsConfig},
    stage_and_rename, FileStatus, FileSystem, FileSystemFactory, Path, WriteMode,
};
use rh_common_error::Result;
use serde::{de::DeserializeOwned, Deserialize};
use std::sync::Arc;

/// A blank endpoint uses the URI authority, defaulting to port 9870 for HTTP
/// and 9871 for HTTPS. A `swebhdfs://` URI or explicit TLS configuration selects
/// HTTPS when deriving the endpoint.
///
/// Set an explicit `http://` or `https://` endpoint when the HDFS URI uses an
/// RPC port or nameservice. HTTPS uses system roots by default. For a private
/// cluster CA or mutual TLS, use [`HadoopFileSystem::with_tls`] or
/// [`crate::FileSystemRegistry::register_hdfs_with_tls`].
#[derive(Clone)]
pub struct WebHdfsConfig {
    /// An HTTP(S) base URL, optionally including a gateway prefix. The
    /// `webhdfs://` and `swebhdfs://` forms use Hadoop's default web ports.
    pub endpoint: String,
    pub user_name: Option<String>,
    /// Sent to the NameNode and to HTTPS DataNodes unless the redirect
    /// already specifies a delegation token.
    pub delegation_token: Option<String>,
    /// Complete "Negotiate <token>" header value, or just the token.
    pub kerberos_auth_header: Option<String>,
    pub connect_timeout_ms: u64,
    pub read_timeout_ms: u64,
}

impl Default for WebHdfsConfig {
    fn default() -> Self {
        let client = Client::default();
        Self {
            endpoint: String::new(),
            user_name: None,
            delegation_token: None,
            kerberos_auth_header: None,
            connect_timeout_ms: client.connect_timeout_ms,
            read_timeout_ms: client.read_timeout_ms,
        }
    }
}

#[derive(Clone, Default)]
pub struct WebHdfsFileSystemFactory(HadoopFileSystem);

impl WebHdfsFileSystemFactory {
    pub fn new(config: WebHdfsConfig) -> Self {
        Self(HadoopFileSystem::new(config))
    }

    pub fn with_tls(config: WebHdfsConfig, tls: TlsConfig) -> Result<Self> {
        Ok(Self(HadoopFileSystem::with_tls(config, tls)?))
    }
}

impl FileSystemFactory for WebHdfsFileSystemFactory {
    fn create(&self, path: &Path) -> Result<Arc<dyn FileSystem>> {
        let fs = self.0.clone().with_scheme(path.scheme())?;
        fs.endpoint(path)?;
        Ok(Arc::new(fs))
    }
}

#[derive(Clone)]
pub struct HadoopFileSystem {
    config: WebHdfsConfig,
    scheme: &'static str,
    client: Client,
}

impl Default for HadoopFileSystem {
    fn default() -> Self {
        Self::new(WebHdfsConfig::default())
    }
}

impl HadoopFileSystem {
    pub fn new(config: WebHdfsConfig) -> Self {
        let client = Client {
            connect_timeout_ms: config.connect_timeout_ms,
            read_timeout_ms: config.read_timeout_ms,
            tls: None,
        };
        Self {
            config,
            scheme: "hdfs",
            client,
        }
    }

    /// Load and validate TLS credentials once for the NameNode and DataNodes.
    pub fn with_tls(config: WebHdfsConfig, tls: TlsConfig) -> Result<Self> {
        let mut fs = Self::new(config);
        fs.client.tls = Some(tls.build()?);
        Ok(fs)
    }

    /// Select the path scheme when constructing a filesystem without a registry.
    pub fn with_scheme(mut self, scheme: &str) -> Result<Self> {
        self.scheme = match scheme {
            "hdfs" => "hdfs",
            "webhdfs" => "webhdfs",
            "swebhdfs" => "swebhdfs",
            _ => return Err(config("expected an hdfs://, webhdfs:// or swebhdfs:// URI")),
        };
        Ok(self)
    }

    fn endpoint(&self, path: &Path) -> Result<String> {
        path.ensure_scheme(self.scheme)?;
        let endpoint = self.config.endpoint.as_str();
        let secure = self.scheme == "swebhdfs";
        let url = if endpoint.is_empty() {
            let authority = path
                .authority()
                .ok_or_else(|| config("missing WebHDFS endpoint or authority"))?;
            webhdfs_url(authority, secure || self.client.tls.is_some())
        } else if let Some(base) = endpoint.strip_prefix("swebhdfs://") {
            webhdfs_url(base, true)
        } else if let Some(base) = endpoint.strip_prefix("webhdfs://") {
            webhdfs_url(base, false)
        } else {
            endpoint.to_owned()
        };
        if secure && !url.starts_with("https://") {
            return Err(config("swebhdfs requires an HTTPS endpoint"));
        }
        Ok(url)
    }

    fn request(
        &self,
        method: &'static str,
        path: &Path,
        op: &str,
        params: &[(&str, &str)],
        data: &[u8],
    ) -> Result<Response> {
        let endpoint = self.endpoint(path)?;
        let cfg = &self.config;
        let mut query = vec![("op", op)];
        query.extend_from_slice(params);
        if let Some(user) = &cfg.user_name {
            query.push(("user.name", user));
        }
        if let Some(token) = &cfg.delegation_token {
            query.push(("delegation", token));
        }
        let target = format!("/webhdfs/v1{}", encode_path(path.path()));
        let mut req = Request::new(method, &endpoint, &target, &query, data)?;
        if matches!(op, "CREATE" | "APPEND") {
            req.headers
                .insert("content-type", "application/octet-stream".into());
        }
        if let Some(token) = &cfg.delegation_token {
            req.headers
                .insert("x-hadoop-delegation-token", token.clone());
        }
        if let Some(auth) = &cfg.kerberos_auth_header {
            let header = if auth.starts_with("Negotiate ") {
                auth.clone()
            } else {
                format!("Negotiate {auth}")
            };
            req.headers.insert("authorization", header);
        }
        if matches!(op, "CREATE" | "OPEN" | "APPEND") {
            self.client.send_with_redirects(req, |redirect| {
                if redirect.https {
                    // Prefer a DataNode-specific token from Location. Do not
                    // send a conflicting NameNode token header on same-host hops.
                    redirect.headers.remove("x-hadoop-delegation-token");
                    if let Some(token) = &cfg.delegation_token {
                        redirect.add_query_if_missing("delegation", token);
                    }
                }
            })
        } else {
            self.client.send(req)
        }
    }

    /// Append bytes using WebHDFS POST, following the NameNode's DataNode redirect.
    pub fn append(&self, path: &Path, data: &[u8]) -> Result<()> {
        self.request("POST", path, "APPEND", &[], data)?
            .success("APPEND")?;
        Ok(())
    }

    fn boolean(
        &self,
        method: &'static str,
        path: &Path,
        op: &str,
        params: &[(&str, &str)],
    ) -> Result<()> {
        #[derive(Deserialize)]
        struct Outcome {
            boolean: bool,
        }
        let response = self.request(method, path, op, params, &[])?.success(op)?;
        // NameNode rename2 (renameoptions present) returns an empty success.
        if op == "RENAME" && response.body.is_empty() {
            return Ok(());
        }
        if !json::<Outcome>(&response.body)?.boolean {
            return Err(error(format!("WebHDFS {op} returned false")));
        }
        Ok(())
    }
}

fn webhdfs_url(base: &str, https: bool) -> String {
    let (authority, prefix) = base.split_at(base.find('/').unwrap_or(base.len()));
    let (scheme, default_port) = if https {
        ("https", ":9871")
    } else {
        ("http", ":9870")
    };
    let port = if authority.contains(':') && !authority.ends_with(']') {
        ""
    } else {
        default_port
    };
    format!("{scheme}://{authority}{port}{prefix}")
}

fn json<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).map_err(|e| error(format!("invalid WebHDFS response: {e}")))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Status {
    #[serde(default)]
    path_suffix: String,
    length: u64,
    #[serde(rename = "type")]
    kind: String,
    modification_time: i64,
}

impl Status {
    fn into_status(self, path: Path) -> Result<FileStatus> {
        let is_dir = match self.kind.as_str() {
            "DIRECTORY" => true,
            "FILE" | "SYMLINK" => false,
            _ => return Err(error("unknown WebHDFS file type")),
        };
        Ok(FileStatus {
            path,
            is_dir,
            len: if is_dir { 0 } else { self.length },
            modified_time_ms: self.modification_time,
        })
    }
}

impl FileSystem for HadoopFileSystem {
    fn scheme(&self) -> &str {
        self.scheme
    }

    fn exists(&self, path: &Path) -> Result<bool> {
        let response = self.request("GET", path, "GETFILESTATUS", &[], &[])?;
        if response.status == 404 {
            return Ok(false);
        }
        response.success("GETFILESTATUS")?;
        Ok(true)
    }

    fn stat(&self, path: &Path) -> Result<FileStatus> {
        #[derive(Deserialize)]
        struct GetStatus {
            #[serde(rename = "FileStatus")]
            status: Status,
        }
        let response = self
            .request("GET", path, "GETFILESTATUS", &[], &[])?
            .success("GETFILESTATUS")?;
        json::<GetStatus>(&response.body)?
            .status
            .into_status(path.clone())
    }

    fn read(&self, path: &Path) -> Result<Vec<u8>> {
        Ok(self
            .request("GET", path, "OPEN", &[], &[])?
            .success("OPEN")?
            .body)
    }

    fn write(&self, path: &Path, data: &[u8], mode: WriteMode) -> Result<()> {
        if path.path().ends_with('/') {
            return Err(error("cannot write a directory"));
        }
        let overwrite = if mode == WriteMode::Overwrite {
            "true"
        } else {
            "false"
        };
        self.request("PUT", path, "CREATE", &[("overwrite", overwrite)], data)?
            .success("CREATE")?;
        Ok(())
    }

    fn write_atomic(&self, path: &Path, data: &[u8], mode: WriteMode) -> Result<()> {
        stage_and_rename(self, path, data, mode)
    }

    fn rename_atomic(&self, src: &Path, dst: &Path, mode: WriteMode) -> Result<()> {
        dst.ensure_scheme(self.scheme())?;
        if src.authority() != dst.authority() || src.path() == "/" || dst.path() == "/" {
            return Err(error("cannot rename across or replace HDFS roots"));
        }
        let options = if mode == WriteMode::Overwrite {
            "OVERWRITE"
        } else {
            "NONE"
        };
        self.boolean(
            "PUT",
            src,
            "RENAME",
            &[("destination", dst.path()), ("renameoptions", options)],
        )
    }

    fn delete(&self, path: &Path, recursive: bool) -> Result<()> {
        let recursive = if recursive { "true" } else { "false" };
        self.boolean("DELETE", path, "DELETE", &[("recursive", recursive)])
    }

    fn mkdirs(&self, path: &Path) -> Result<()> {
        self.boolean("PUT", path, "MKDIRS", &[])
    }

    fn list_status(&self, path: &Path) -> Result<Vec<FileStatus>> {
        #[derive(Deserialize)]
        struct Listing {
            #[serde(rename = "FileStatuses")]
            statuses: Entries,
        }
        #[derive(Deserialize)]
        struct Entries {
            #[serde(rename = "FileStatus")]
            entries: Vec<Status>,
        }
        let response = self
            .request("GET", path, "LISTSTATUS", &[], &[])?
            .success("LISTSTATUS")?;
        let mut result = Vec::new();
        for entry in json::<Listing>(&response.body)?.statuses.entries {
            let child = if entry.path_suffix.is_empty() {
                path.clone()
            } else {
                if entry.path_suffix.contains('/')
                    || matches!(entry.path_suffix.as_str(), "." | "..")
                {
                    return Err(error("invalid WebHDFS child name"));
                }
                path.join(&entry.path_suffix)?
            };
            result.push(entry.into_status(child)?);
        }
        result.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn webhdfs_endpoint_defaults_respect_scheme_port_and_gateway() -> Result<()> {
        for (path, endpoint, expected) in [
            ("hdfs://node/file", "", "http://node:9870"),
            ("webhdfs://[::1]/file", "", "http://[::1]:9870"),
            ("swebhdfs://node/file", "", "https://node:9871"),
            ("swebhdfs://[::1]:8443/file", "", "https://[::1]:8443"),
            (
                "hdfs:///file",
                "webhdfs://node/base",
                "http://node:9870/base",
            ),
            (
                "hdfs:///file",
                "swebhdfs://node/base",
                "https://node:9871/base",
            ),
            ("hdfs:///file", "https://node/base", "https://node/base"),
        ] {
            let path = Path::parse(path)?;
            let fs = HadoopFileSystem::new(WebHdfsConfig {
                endpoint: endpoint.into(),
                ..WebHdfsConfig::default()
            })
            .with_scheme(path.scheme())?;
            assert_eq!(fs.endpoint(&path)?, expected);
        }
        Ok(())
    }
}

use crate::{
    crypto::{base64, encode_path, hmac_sha1},
    http::{config, Client, Headers, Request, Response, Timestamp},
    object_store::{canonical_headers, v4_signature, Object, ObjectStore, Provider},
    FileSystem, FileSystemFactory, Path,
};
use rh_common_error::Result;
use std::{fmt::Write, sync::Arc};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OssSignatureVersion {
    #[default]
    V1,
    V4,
}

/// Regional aliyuncs.com endpoints use bucket subdomains. Local gateways
/// use path-style addressing. V4 requires a region such as cn-hangzhou.
#[derive(Clone, Default)]
pub struct OssConfig {
    pub endpoint: String,
    pub access_key_id: String,
    pub access_key_secret: String,
    pub security_token: Option<String>,
    pub region: Option<String>,
    pub signature_version: OssSignatureVersion,
}

#[derive(Clone)]
pub struct OssFileSystemFactory(OssConfig);

impl OssFileSystemFactory {
    pub fn new(config: OssConfig) -> Self {
        Self(config)
    }
}

impl FileSystemFactory for OssFileSystemFactory {
    fn create(&self, path: &Path) -> Result<Arc<dyn FileSystem>> {
        Object::from_path(path, "oss")?;
        Ok(Arc::new(OssFileSystem::new(self.0.clone())))
    }
}

pub struct OssFileSystem {
    config: OssConfig,
}

impl OssFileSystem {
    pub fn new(config: OssConfig) -> Self {
        Self { config }
    }

    fn sign_v1(&self, req: &mut Request<'_>, object: Object<'_>, date: &str) -> String {
        req.headers.insert("date", date.to_owned());
        let md5 = req.headers.get("content-md5").map_or("", String::as_str);
        let content_type = req.headers.get("content-type").map_or("", String::as_str);
        let mut oss = String::new();
        for (name, value) in &req.headers {
            if name.starts_with("x-oss-") {
                writeln!(oss, "{name}:{}", value.trim()).unwrap();
            }
        }
        let mut resource = object.resource();
        // ListObjects filters are not V1 signed subresources. DeleteMultipleObjects is.
        if req.canonical_query(false) == "delete" {
            resource.push_str("?delete");
        }
        let string_to_sign = format!(
            "{}\n{md5}\n{content_type}\n{date}\n{oss}{resource}",
            req.method
        );
        let signature = base64(&hmac_sha1(
            self.config.access_key_secret.as_bytes(),
            string_to_sign.as_bytes(),
        ));
        format!("OSS {}:{signature}", self.config.access_key_id)
    }

    fn sign_v4(
        &self,
        req: &mut Request<'_>,
        object: Object<'_>,
        timestamp: &str,
    ) -> Result<String> {
        const ALGORITHM: &str = "OSS4-HMAC-SHA256";
        let region = self
            .config
            .region
            .as_deref()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| config("OSS V4 requires a region"))?;
        req.headers.insert("x-oss-date", timestamp.to_owned());
        req.headers
            .insert("x-oss-content-sha256", "UNSIGNED-PAYLOAD".into());
        // Host is the only additional header. Content-Type, Content-MD5 and
        // x-oss-* are signed implicitly when present.
        let canonical = format!(
            "{}\n{}\n{}\n{}\nhost\nUNSIGNED-PAYLOAD",
            req.method,
            encode_path(&object.resource()),
            req.canonical_query(false),
            canonical_headers(&req.headers)
        );
        let scope = format!("{}/{region}/oss/aliyun_v4_request", &timestamp[..8]);
        let signature = v4_signature(
            ALGORITHM,
            &format!("aliyun_v4{}", self.config.access_key_secret),
            timestamp,
            &scope,
            &canonical,
        );
        Ok(format!(
            "{ALGORITHM} Credential={}/{scope},AdditionalHeaders=host,Signature={signature}",
            self.config.access_key_id
        ))
    }
}

impl ObjectStore for OssFileSystem {
    const PROVIDER: Provider = Provider::Oss;

    fn protocol(&self) -> &str {
        "oss"
    }

    fn request(
        &self,
        method: &'static str,
        object: Object<'_>,
        query: &[(&str, &str)],
        headers: Headers,
        data: &[u8],
    ) -> Result<Response> {
        let cfg = &self.config;
        if cfg.access_key_id.is_empty() || cfg.access_key_secret.is_empty() {
            return Err(config("OSS requires an access key ID and secret"));
        }
        let host = cfg
            .endpoint
            .strip_prefix("http://")
            .unwrap_or_default()
            .split(['/', ':'])
            .next()
            .unwrap_or_default();
        let mut req = object.request(
            method,
            &cfg.endpoint,
            host.ends_with(".aliyuncs.com"),
            query,
            data,
        )?;
        req.headers.extend(headers);
        if let Some(token) = &cfg.security_token {
            req.headers.insert("x-oss-security-token", token.clone());
        }
        let now = Timestamp::now();
        let authorization = match cfg.signature_version {
            OssSignatureVersion::V1 => self.sign_v1(&mut req, object, &now.http_date()),
            OssSignatureVersion::V4 => self.sign_v4(&mut req, object, &now.iso8601())?,
        };
        req.headers.insert("authorization", authorization);
        Client::default().send(req)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oss_v1_and_v4_reference_signatures() -> Result<()> {
        // Independently calculated with Python's hmac and hashlib.
        let fs = OssFileSystem::new(OssConfig {
            access_key_id: "example-id".into(),
            access_key_secret: "example-secret".into(),
            region: Some("cn-hangzhou".into()),
            ..OssConfig::default()
        });
        let object = Object {
            bucket: "bucket",
            key: "a b",
        };
        let endpoint = "http://oss-cn-hangzhou.aliyuncs.com";
        let mut req = object.request("PUT", endpoint, true, &[], b"data")?;
        req.headers.insert("x-oss-security-token", "token".into());
        req.headers.insert("x-oss-meta-author", "alice".into());
        req.headers.insert("content-type", "text/plain".into());
        assert_eq!(
            fs.sign_v1(&mut req, object, "Wed, 28 Dec 2022 09:56:32 GMT"),
            "OSS example-id:sjUbLnh+9XJdG0XzygUklWKYbYI="
        );
        let mut req = object.request("GET", endpoint, true, &[], &[])?;
        req.headers.insert("x-oss-security-token", "token".into());
        assert_eq!(fs.sign_v4(&mut req, object, "20221228T095632Z")?, concat!(
            "OSS4-HMAC-SHA256 Credential=example-id/20221228/cn-hangzhou/oss/aliyun_v4_request,",
            "AdditionalHeaders=host,Signature=653ad998c50032b5f7accadd0a049cb11dd59aa5cf64efee23897f6eec2f2249"
        ));
        Ok(())
    }
}

use crate::{
    crypto::{hex, sha256},
    http::{config, error, Client, Headers, Request, Response, Timestamp},
    object_store::{
        canonical_headers, check_result, escape, put_object, upload_id, v4_signature, Object,
        ObjectStore, Provider,
    },
    FileSystem, FileSystemFactory, Path, WriteMode,
};
use rh_common_error::Result;
use std::{fmt::Write, sync::Arc};

/// Use an explicit http:// endpoint, e.g. a local MinIO server or TLS proxy.
/// For AWS, configure at least 5 MiB per non-final part.
#[derive(Clone)]
pub struct S3Config {
    pub endpoint: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    pub path_style_access: bool,
    pub multipart_threshold_bytes: usize,
    pub multipart_part_size_bytes: usize,
}

impl Default for S3Config {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            region: "us-east-1".into(),
            access_key_id: String::new(),
            secret_access_key: String::new(),
            session_token: None,
            path_style_access: true,
            multipart_threshold_bytes: 16 * 1024 * 1024,
            multipart_part_size_bytes: 8 * 1024 * 1024,
        }
    }
}

#[derive(Clone)]
pub struct S3FileSystemFactory(S3Config);

impl S3FileSystemFactory {
    pub fn new(config: S3Config) -> Self {
        Self(config)
    }
}

impl FileSystemFactory for S3FileSystemFactory {
    fn create(&self, path: &Path) -> Result<Arc<dyn FileSystem>> {
        let fs = S3FileSystem::with_scheme(self.0.clone(), path.scheme())?;
        Object::from_path(path, fs.scheme())?;
        Ok(Arc::new(fs))
    }
}

/// For exclusive moves on MinIO, the client reads each source object into
/// memory and publishes its bytes with a conditional write. This preserves
/// the no-overwrite guarantee when CopyObject ignores destination conditions.
pub struct S3FileSystem {
    config: S3Config,
    scheme: &'static str,
}

impl S3FileSystem {
    pub fn new(config: S3Config) -> Self {
        Self {
            config,
            scheme: "s3",
        }
    }

    pub fn with_scheme(settings: S3Config, scheme: &str) -> Result<Self> {
        match scheme {
            "s3" => Ok(Self::new(settings)),
            "s3a" => Ok(Self {
                config: settings,
                scheme: "s3a",
            }),
            _ => Err(config("S3 requires an s3:// or s3a:// URI")),
        }
    }

    /// Move a directory prefix within a bucket, including empty directory markers.
    /// Unlike [`FileSystem::rename_atomic`], this is a non-atomic tree operation.
    /// Keep both prefixes quiescent during the move. Overwrite accepts only an
    /// empty destination directory. A copy failure leaves the source intact and
    /// may leave partial copies at the destination. A delete failure may leave
    /// some source objects after the entire destination has been published.
    pub fn rename_directory(&self, src: &Path, dst: &Path, mode: WriteMode) -> Result<()> {
        crate::object_store::rename_directory(self, src, dst, mode)
    }

    fn sign(&self, req: &mut Request<'_>, timestamp: &str) -> Result<()> {
        const ALGORITHM: &str = "AWS4-HMAC-SHA256";
        let cfg = &self.config;
        if cfg.region.is_empty() || cfg.access_key_id.is_empty() || cfg.secret_access_key.is_empty()
        {
            return Err(config("S3 requires a region, access key ID and secret"));
        }
        let hash = hex(&sha256(req.body));
        req.headers.insert("x-amz-content-sha256", hash.clone());
        req.headers.insert("x-amz-date", timestamp.to_owned());
        if let Some(token) = &cfg.session_token {
            req.headers.insert("x-amz-security-token", token.clone());
        }
        let signed = req.headers.keys().copied().collect::<Vec<_>>().join(";");
        let canonical = format!(
            "{}\n{}\n{}\n{}\n{signed}\n{hash}",
            req.method,
            req.path,
            req.canonical_query(true),
            canonical_headers(&req.headers)
        );
        let scope = format!("{}/{}/s3/aws4_request", &timestamp[..8], cfg.region);
        let signature = v4_signature(
            ALGORITHM,
            &format!("AWS4{}", cfg.secret_access_key),
            timestamp,
            &scope,
            &canonical,
        );
        req.headers.insert(
            "authorization",
            format!(
                "{ALGORITHM} Credential={}/{scope}, SignedHeaders={signed}, Signature={signature}",
                cfg.access_key_id
            ),
        );
        Ok(())
    }

    fn multipart(&self, object: Object<'_>, data: &[u8], mode: WriteMode) -> Result<()> {
        let size = self.config.multipart_part_size_bytes;
        if size == 0 || data.len().div_ceil(size) > 10_000 {
            return Err(config(
                "S3 multipart uploads need a positive part size and at most 10000 parts",
            ));
        }
        let init = self
            .request("POST", object, &[("uploads", "")], Headers::new(), &[])?
            .success("CreateMultipartUpload")?;
        let id = upload_id(&init.body)?;
        let upload = [("uploadId", id.as_str())];
        let result = (|| {
            let mut xml = String::from("<CompleteMultipartUpload>");
            for (index, chunk) in data.chunks(size).enumerate() {
                let part = (index + 1).to_string();
                let query = [("partNumber", part.as_str()), upload[0]];
                let response = self
                    .request("PUT", object, &query, Headers::new(), chunk)?
                    .success("UploadPart")?;
                let etag = response
                    .headers
                    .get("etag")
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| error("UploadPart missing ETag"))?;
                write!(
                    xml,
                    "<Part><PartNumber>{part}</PartNumber><ETag>{}</ETag></Part>",
                    escape(etag)
                )
                .unwrap();
            }
            xml.push_str("</CompleteMultipartUpload>");
            let mut headers = Provider::S3.write_headers(mode);
            headers.insert("content-type", "application/xml".into());
            check_result(
                self.request("POST", object, &upload, headers, xml.as_bytes())?,
                "CompleteMultipartUpload",
            )
        })();
        if result.is_err() {
            // Preserve the original failure even if the upload has already expired.
            let _ = self.request("DELETE", object, &upload, Headers::new(), &[]);
        }
        result
    }
}

impl ObjectStore for S3FileSystem {
    const PROVIDER: Provider = Provider::S3;

    fn protocol(&self) -> &str {
        self.scheme
    }

    fn request(
        &self,
        method: &'static str,
        object: Object<'_>,
        query: &[(&str, &str)],
        headers: Headers,
        data: &[u8],
    ) -> Result<Response> {
        let mut req = object.request(
            method,
            &self.config.endpoint,
            !self.config.path_style_access,
            query,
            data,
        )?;
        req.headers.extend(headers);
        self.sign(&mut req, &Timestamp::now().iso8601())?;
        Client::default().send(req)
    }

    fn put(&self, object: Object<'_>, data: &[u8], mode: WriteMode) -> Result<()> {
        if data.is_empty() || data.len() < self.config.multipart_threshold_bytes {
            put_object(self, object, data, mode)
        } else {
            self.multipart(object, data, mode)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aws_sigv4_get_object_reference() -> Result<()> {
        // AWS S3 Signature Calculations for the Authorization Header, GET Object.
        let fs = S3FileSystem::new(S3Config {
            access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            ..S3Config::default()
        });
        let object = Object {
            bucket: "examplebucket",
            key: "test.txt",
        };
        let mut req = object.request("GET", "http://s3.amazonaws.com", true, &[], &[])?;
        req.headers.insert("range", "bytes=0-9".into());
        fs.sign(&mut req, "20130524T000000Z")?;
        assert_eq!(
            req.headers["authorization"],
            concat!(
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, ",
            "SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, ",
            "Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        )
        );
        Ok(())
    }
}

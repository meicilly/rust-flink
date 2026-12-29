//! Shared whole-object semantics for S3 and OSS. Publication is per object.
//! Moving between keys cannot be a single transaction.
mod xml;

use crate::{
    crypto::{content_md5, encode_path, hex, hmac_sha256, sha256},
    http::{config, error, parse_timestamp, Headers, Request, Response},
    stage_and_rename, FileStatus, FileSystem, Path, WriteMode,
};
use rh_common_error::Result;
use std::{
    collections::{BTreeMap, HashSet},
    fmt::Write,
};
pub(crate) use xml::escape;

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Provider {
    S3,
    Oss,
}

impl Provider {
    pub fn write_headers(self, mode: WriteMode) -> Headers {
        let mut headers = Headers::new();
        if mode == WriteMode::NoOverwrite {
            match self {
                Self::S3 => headers.insert("if-none-match", "*".into()),
                Self::Oss => headers.insert("x-oss-forbid-overwrite", "true".into()),
            };
        }
        headers
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Object<'a> {
    pub bucket: &'a str,
    pub key: &'a str,
}

impl<'a> Object<'a> {
    pub fn from_path(path: &'a Path, scheme: &str) -> Result<Self> {
        path.ensure_scheme(scheme)?;
        let bucket = path
            .authority()
            .ok_or_else(|| config("object URI requires a bucket"))?;
        if !bucket
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            || matches!(bucket, "." | "..")
        {
            return Err(config("invalid bucket name"));
        }
        Ok(Self {
            bucket,
            key: &path.path()[1..],
        })
    }

    fn root(self) -> Self {
        Self { key: "", ..self }
    }

    fn prefix(self) -> String {
        if self.key.is_empty() || self.key.ends_with('/') {
            self.key.to_owned()
        } else {
            format!("{}/", self.key)
        }
    }

    fn require_file(self) -> Result<Self> {
        if self.key.is_empty() || self.key.ends_with('/') {
            return Err(error("expected an object key, got a directory"));
        }
        Ok(self)
    }

    pub fn resource(self) -> String {
        format!("/{}/{}", self.bucket, self.key)
    }

    pub fn request<'b>(
        self,
        method: &'static str,
        endpoint: &str,
        virtual_host: bool,
        query: &[(&str, &str)],
        data: &'b [u8],
    ) -> Result<Request<'b>> {
        let path = if virtual_host {
            format!("/{}", self.key)
        } else if self.key.is_empty() {
            format!("/{}", self.bucket)
        } else {
            self.resource()
        };
        let mut req = Request::new(method, endpoint, &encode_path(&path), query, data)?;
        if virtual_host {
            req.virtual_host(self.bucket);
        }
        Ok(req)
    }
}

pub(crate) fn canonical_headers(headers: &Headers) -> String {
    let mut result = String::new();
    for (name, value) in headers {
        let value = value.split_ascii_whitespace().collect::<Vec<_>>().join(" ");
        writeln!(result, "{name}:{value}").unwrap();
    }
    result
}

/// Both V4 protocols derive an HMAC key per component of their credential scope.
pub(crate) fn v4_signature(
    algorithm: &str,
    prefixed_secret: &str,
    timestamp: &str,
    scope: &str,
    canonical: &str,
) -> String {
    let string_to_sign = format!(
        "{algorithm}\n{timestamp}\n{scope}\n{}",
        hex(&sha256(canonical.as_bytes()))
    );
    let key = scope
        .split('/')
        .fold(prefixed_secret.as_bytes().to_vec(), |key, part| {
            hmac_sha256(&key, part.as_bytes()).to_vec()
        });
    hex(&hmac_sha256(&key, string_to_sign.as_bytes()))
}

pub(crate) fn upload_id(body: &[u8]) -> Result<String> {
    Ok(xml::parse(body)?.required("UploadId")?.to_owned())
}

pub(crate) fn check_result(response: Response, operation: &str) -> Result<()> {
    let response = response.success(operation)?;
    // CopyObject and CompleteMultipartUpload may report errors after HTTP 200.
    if !response.body.is_empty() {
        xml::parse(&response.body)?;
    }
    Ok(())
}

pub(crate) trait ObjectStore: Send + Sync {
    const PROVIDER: Provider;
    fn protocol(&self) -> &str;

    fn request(
        &self,
        method: &'static str,
        object: Object<'_>,
        query: &[(&str, &str)],
        headers: Headers,
        data: &[u8],
    ) -> Result<Response>;

    fn put(&self, object: Object<'_>, data: &[u8], mode: WriteMode) -> Result<()> {
        put_object(self, object, data, mode)
    }
}

pub(crate) fn put_object<T: ObjectStore + ?Sized>(
    store: &T,
    object: Object<'_>,
    data: &[u8],
    mode: WriteMode,
) -> Result<()> {
    let headers = T::PROVIDER.write_headers(mode);
    store
        .request("PUT", object, &[], headers, data)?
        .success("PutObject")?;
    Ok(())
}

struct Entry {
    key: String,
    dir: bool,
    len: u64,
    modified: i64,
}

#[derive(Clone, Copy, PartialEq)]
enum Listing {
    Children,
    Recursive,
    Probe,
}

/// Pass through one page at a time, including marker objects. Never act on
/// keys outside the exact prefix requested, even if an endpoint returns them.
fn list<T: ObjectStore>(
    store: &T,
    object: Object<'_>,
    listing: Listing,
    mut visit: impl FnMut(Vec<Entry>) -> Result<()>,
) -> Result<()> {
    let prefix = object.prefix();
    let mut token = String::new();
    let mut seen = HashSet::new();
    let s3 = T::PROVIDER == Provider::S3;
    loop {
        let mut query = Vec::new();
        if s3 {
            query.push(("list-type", "2"));
        }
        query.push(("prefix", &prefix));
        if listing == Listing::Children {
            query.push(("delimiter", "/"));
        }
        if listing == Listing::Probe {
            query.push(("max-keys", "1"));
        }
        if !token.is_empty() {
            query.push((if s3 { "continuation-token" } else { "marker" }, &token));
        }
        let response = store.request("GET", object.root(), &query, Headers::new(), &[])?;
        if response.status == 404 && listing == Listing::Probe {
            return Ok(());
        }
        let response = response.success("ListObjects")?;
        let root = xml::parse(&response.body)?;
        if root.name != "ListBucketResult" {
            return Err(error("expected ListBucketResult"));
        }
        let mut page = Vec::new();
        for node in &root.children {
            let key = match node.name {
                "Contents" => node.required("Key")?,
                "CommonPrefixes" => node.required("Prefix")?,
                _ => continue,
            };
            if !key.starts_with(&prefix) {
                return Err(error("listing key outside requested prefix"));
            }
            if listing == Listing::Recursive && node.name == "CommonPrefixes" {
                return Err(error("incomplete recursive object listing"));
            }
            let dir = key.ends_with('/') || node.name == "CommonPrefixes";
            let len = node
                .get("Size")
                .unwrap_or("0")
                .trim()
                .parse()
                .map_err(|_| error("invalid object size"))?;
            let modified = node
                .get("LastModified")
                .and_then(parse_timestamp)
                .unwrap_or_default();
            page.push(Entry {
                key: key.to_owned(),
                dir,
                len,
                modified,
            });
        }
        let truncated = match root.get("IsTruncated").map(str::trim) {
            Some("true") => true,
            None | Some("false") => false,
            _ => return Err(error("invalid IsTruncated flag")),
        };
        if truncated && listing != Listing::Probe {
            token = root
                .required(if s3 {
                    "NextContinuationToken"
                } else {
                    "NextMarker"
                })?
                .to_owned();
            if !seen.insert(token.clone()) {
                return Err(error("repeated listing token"));
            }
        }
        visit(page)?;
        if !truncated || listing == Listing::Probe {
            return Ok(());
        }
    }
}

fn head<T: ObjectStore>(store: &T, path: &Path, object: Object<'_>) -> Result<Option<FileStatus>> {
    let response = store.request("HEAD", object, &[], Headers::new(), &[])?;
    if response.status == 404 {
        return Ok(None);
    }
    let response = response.success("HeadObject")?;
    let is_dir = object.key.is_empty() || object.key.ends_with('/');
    let len = if is_dir {
        0
    } else {
        response
            .headers
            .get("content-length")
            .map_or(Ok(0), |s| s.parse())
            .map_err(|_| error("invalid object length"))?
    };
    let modified_time_ms = response
        .headers
        .get("last-modified")
        .and_then(|s| parse_timestamp(s))
        .unwrap_or_default();
    Ok(Some(FileStatus {
        path: path.clone(),
        is_dir,
        len,
        modified_time_ms,
    }))
}

fn lookup<T: ObjectStore>(store: &T, path: &Path) -> Result<Option<FileStatus>> {
    let object = Object::from_path(path, store.protocol())?;
    let status = head(store, path, object)?;
    if status.is_some() || object.key.is_empty() {
        return Ok(status);
    }
    let mut dir = None;
    list(store, object, Listing::Probe, |entries| {
        if !entries.is_empty() {
            dir = Some(FileStatus {
                path: path.clone(),
                len: 0,
                is_dir: true,
                modified_time_ms: 0,
            });
        }
        Ok(())
    })?;
    Ok(dir)
}

fn delete_batch<T: ObjectStore>(store: &T, root: Object<'_>, entries: &[Entry]) -> Result<()> {
    for batch in entries.chunks(1000) {
        let mut xml = String::from("<Delete>");
        for entry in batch {
            xml.push_str(&format!(
                "<Object><Key>{}</Key></Object>",
                escape(&entry.key)
            ));
        }
        xml.push_str("<Quiet>true</Quiet></Delete>");
        let headers = Headers::from([
            ("content-type", "application/xml".into()),
            ("content-md5", content_md5(xml.as_bytes())),
        ]);
        let response = store.request("POST", root, &[("delete", "")], headers, xml.as_bytes())?;
        check_result(response, "DeleteObjects")?;
    }
    Ok(())
}

fn delete_object<T: ObjectStore>(store: &T, object: Object<'_>) -> Result<()> {
    store
        .request("DELETE", object, &[], Headers::new(), &[])?
        .success("DeleteObject")?;
    Ok(())
}

fn copy_object<T: ObjectStore>(
    store: &T,
    source: Object<'_>,
    target: Object<'_>,
    mode: WriteMode,
) -> Result<()> {
    if T::PROVIDER == Provider::S3 && mode == WriteMode::NoOverwrite {
        let response = store.request("HEAD", target, &[], Headers::new(), &[])?;
        if response.status != 404 {
            response.success("HeadObject")?;
            return Err(error("destination exists"));
        }
        // MinIO ignores destination If-None-Match on CopyObject. A HEAD check
        // alone races other writers. PutObject and multipart completion enforce
        // the condition at publication, even when two clients saw the same 404.
        if response.headers.contains_key("x-minio-error-code")
            || response
                .headers
                .get("server")
                .is_some_and(|s| s.eq_ignore_ascii_case("MinIO"))
        {
            let data = store
                .request("GET", source, &[], Headers::new(), &[])?
                .success("GetObject")?;
            return store.put(target, &data.body, mode);
        }
    }
    let mut headers = T::PROVIDER.write_headers(mode);
    let name = match T::PROVIDER {
        Provider::S3 => "x-amz-copy-source",
        Provider::Oss => "x-oss-copy-source",
    };
    headers.insert(name, encode_path(&source.resource()));
    check_result(
        store.request("PUT", target, &[], headers, &[])?,
        "CopyObject",
    )
}

/// Return whether the directory marker exists. A child on any page prevents
/// deleting the directory or replacing it with a different subtree.
fn check_empty_directory<T: ObjectStore>(store: &T, object: Object<'_>) -> Result<bool> {
    let prefix = object.prefix();
    let mut marker = false;
    list(store, object, Listing::Children, |page| {
        if page
            .iter()
            .any(|entry| entry.key != prefix || entry.len != 0)
        {
            return Err(error("directory not empty"));
        }
        marker |= !page.is_empty();
        Ok(())
    })?;
    Ok(marker)
}

pub(crate) fn rename_directory<T: ObjectStore>(
    store: &T,
    src: &Path,
    dst: &Path,
    mode: WriteMode,
) -> Result<()> {
    let source = Object::from_path(src, store.protocol())?;
    let target = Object::from_path(dst, store.protocol())?;
    if source.bucket != target.bucket || source.key.is_empty() || target.key.is_empty() {
        return Err(error(
            "directory move requires two paths in the same bucket",
        ));
    }
    let from = source.prefix();
    let to = target.prefix();
    if from == to {
        if mode == WriteMode::Overwrite && store.stat(src)?.is_dir {
            return Ok(());
        }
        return Err(error("destination exists"));
    }
    if to.starts_with(&from) || from.starts_with(&to) {
        return Err(error("overlapping directory prefixes"));
    }
    if !source.key.ends_with('/') && head(store, src, source)?.is_some() {
        return Err(error("source is a file"));
    }
    let target_file = Object {
        key: target.key.strip_suffix('/').unwrap_or(target.key),
        ..target
    };
    if head(store, dst, target_file)?.is_some() {
        return Err(error("destination is a file"));
    }
    let marker = check_empty_directory(store, target)?;
    if marker && mode == WriteMode::NoOverwrite {
        return Err(error("destination exists"));
    }

    // Retain exactly the keys copied. Re-listing during deletion could
    // remove objects added after the listing, without ever copying them.
    let mut copied = Vec::new();
    list(store, source, Listing::Recursive, |page| {
        for entry in page {
            let suffix = &entry.key[from.len()..];
            if marker && suffix.is_empty() {
                if entry.len != 0 {
                    return Err(error("cannot replace a directory marker with object data"));
                }
            } else {
                let key = format!("{to}{suffix}");
                copy_object(
                    store,
                    Object {
                        key: &entry.key,
                        ..source
                    },
                    Object {
                        key: &key,
                        ..target
                    },
                    WriteMode::NoOverwrite,
                )?;
            }
            copied.push(entry);
        }
        Ok(())
    })?;
    if copied.is_empty() {
        return Err(error("source directory not found"));
    }
    delete_batch(store, source.root(), &copied)
}

impl<T: ObjectStore> FileSystem for T {
    fn scheme(&self) -> &str {
        self.protocol()
    }

    fn exists(&self, path: &Path) -> Result<bool> {
        Ok(lookup(self, path)?.is_some())
    }

    fn stat(&self, path: &Path) -> Result<FileStatus> {
        lookup(self, path)?.ok_or_else(|| error(format!("not found: {path}")))
    }

    fn read(&self, path: &Path) -> Result<Vec<u8>> {
        let object = Object::from_path(path, self.scheme())?.require_file()?;
        Ok(self
            .request("GET", object, &[], Headers::new(), &[])?
            .success("GetObject")?
            .body)
    }

    fn write(&self, path: &Path, data: &[u8], mode: WriteMode) -> Result<()> {
        self.put(
            Object::from_path(path, self.scheme())?.require_file()?,
            data,
            mode,
        )
    }

    fn write_atomic(&self, path: &Path, data: &[u8], mode: WriteMode) -> Result<()> {
        stage_and_rename(self, path, data, mode)
    }

    fn rename_atomic(&self, src: &Path, dst: &Path, mode: WriteMode) -> Result<()> {
        let source = Object::from_path(src, self.scheme())?.require_file()?;
        let target = Object::from_path(dst, self.scheme())?.require_file()?;
        if source.bucket != target.bucket {
            return Err(error("cannot rename across buckets"));
        }
        if src == dst {
            self.stat(src)?;
            return if mode == WriteMode::Overwrite {
                Ok(())
            } else {
                Err(error("destination exists"))
            };
        }
        copy_object(self, source, target, mode)?;
        delete_object(self, source)
    }

    fn delete(&self, path: &Path, recursive: bool) -> Result<()> {
        let object = Object::from_path(path, self.scheme())?;
        if object.key.is_empty() {
            return Err(error("cannot delete a bucket root"));
        }
        if recursive {
            list(self, object, Listing::Recursive, |page| {
                delete_batch(self, object.root(), &page)
            })?;
            if object.key.ends_with('/') {
                return Ok(());
            }
        } else if object.key.ends_with('/') || head(self, path, object)?.is_none() {
            // Like lookup(), resolve an unsuffixed path to the exact file
            // first, then to a prefix. An empty directory lives at "key/".
            if !check_empty_directory(self, object)? {
                return Ok(());
            }
            let prefix = object.prefix();
            return delete_object(
                self,
                Object {
                    key: &prefix,
                    ..object
                },
            );
        }
        delete_object(self, object)
    }

    fn mkdirs(&self, path: &Path) -> Result<()> {
        let object = Object::from_path(path, self.scheme())?;
        if object.key.is_empty() {
            return Ok(());
        }
        let prefix = object.prefix();
        put_object(
            self,
            Object {
                key: &prefix,
                ..object
            },
            &[],
            WriteMode::Overwrite,
        )
    }

    fn list_status(&self, path: &Path) -> Result<Vec<FileStatus>> {
        let object = Object::from_path(path, self.scheme())?;
        let prefix = object.prefix();
        let mut found = object.key.is_empty();
        let mut entries = BTreeMap::new();
        list(self, object, Listing::Children, |page| {
            for entry in page {
                found = true;
                let suffix = &entry.key[prefix.len()..];
                if suffix.is_empty() {
                    continue;
                }
                let (name, nested) = suffix.split_once('/').unwrap_or((suffix, ""));
                if name.is_empty() {
                    return Err(error("empty object path component in listing"));
                }
                let child = path.join(name)?;
                let dir = entry.dir || !nested.is_empty();
                entries.entry(child.clone()).or_insert(FileStatus {
                    path: child,
                    is_dir: dir,
                    len: if dir { 0 } else { entry.len },
                    modified_time_ms: if dir { 0 } else { entry.modified },
                });
            }
            Ok(())
        })?;
        if !found {
            let status =
                head(self, path, object)?.ok_or_else(|| error(format!("not found: {path}")))?;
            if !status.is_dir {
                return Ok(vec![status]);
            }
        }
        Ok(entries.into_values().collect())
    }
}

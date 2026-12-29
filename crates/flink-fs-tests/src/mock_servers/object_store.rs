//! Path-style S3 and OSS, including directory markers, prefix listing and bulk delete.

use super::{decode, Peer, Reply, Request};
use flink_filesystems::crypto::{hex, sha256};
use std::collections::{BTreeMap, BTreeSet};

const MODIFIED: &str = "Fri, 01 Jan 2021 00:00:00 GMT";
const ISO_MODIFIED: &str = "2021-01-01T00:00:00Z";

#[derive(Default)]
pub(super) struct Store {
    // Include the bucket in every key so namespaces remain independent.
    objects: BTreeMap<String, Vec<u8>>,
    uploads: BTreeMap<String, Upload>,
    next_id: usize,
}

struct Upload {
    path: String,
    parts: BTreeMap<usize, Vec<u8>>,
}

fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('\r', "&#13;")
}

fn unescape(value: &str) -> String {
    value
        .replace("&#13;", "\r")
        .replace("&gt;", ">")
        .replace("&lt;", "<")
        .replace("&amp;", "&")
}

fn authenticated(req: &Request, body: &[u8]) -> bool {
    let auth = req.header("authorization").unwrap_or_default();
    match req.peer {
        Peer::S3 => {
            auth.starts_with("AWS4-HMAC-SHA256 Credential=access/")
                && req.header("x-amz-security-token") == Some("session")
                && req.header("x-amz-content-sha256") == Some(hex(&sha256(body)).as_str())
        }
        Peer::Oss => {
            (auth.starts_with("OSS access:")
                || auth.starts_with("OSS4-HMAC-SHA256 Credential=access/"))
                && req.header("x-oss-security-token") == Some("session")
        }
        _ => false,
    }
}

impl Store {
    pub(super) fn pending_uploads(&self) -> usize {
        self.uploads.len()
    }

    pub(super) fn handle(&mut self, req: &Request, body: Vec<u8>) -> Reply {
        if !authenticated(req, &body) {
            return Reply::empty(403);
        }
        if req.param("uploads").is_some() || req.param("uploadId").is_some() {
            return self.multipart(req, body);
        }
        match req.method.as_str() {
            "GET" if req.param("prefix").is_some() => self.list(req),
            "GET" | "HEAD" => match self.objects.get(&req.path) {
                Some(bytes) => Reply::new(200, bytes.clone()).header("Last-Modified", MODIFIED),
                None => Reply::empty(404),
            },
            "PUT" if req.is_copy() => {
                let header = if req.peer == Peer::S3 {
                    "x-amz-copy-source"
                } else {
                    "x-oss-copy-source"
                };
                let Some(source) = req.header(header).and_then(|s| decode(s).ok()) else {
                    return Reply::empty(400);
                };
                let Some(bytes) = self.objects.get(&source).cloned() else {
                    return Reply::empty(404);
                };
                self.put(req, bytes, "<CopyObjectResult/>")
            }
            "PUT" => self.put(req, body, ""),
            "DELETE" => {
                self.objects.remove(&req.path);
                Reply::empty(204)
            }
            "POST" if req.param("delete").is_some() => self.delete_batch(req, &body),
            _ => Reply::empty(400),
        }
    }

    fn put(&mut self, req: &Request, bytes: Vec<u8>, reply: &str) -> Reply {
        let exclusive = match req.peer {
            Peer::S3 => req.header("if-none-match") == Some("*"),
            Peer::Oss => req.header("x-oss-forbid-overwrite") == Some("true"),
            _ => unreachable!(),
        };
        if exclusive && self.objects.contains_key(&req.path) {
            return Reply::empty(if req.peer == Peer::S3 { 412 } else { 409 });
        }
        self.objects.insert(req.path.clone(), bytes);
        Reply::new(200, reply)
    }

    fn list(&self, req: &Request) -> Reply {
        if (req.peer == Peer::S3) != (req.param("list-type") == Some("2")) {
            return Reply::empty(400);
        }
        let bucket = format!("{}/", req.path);
        let prefix = req.param("prefix").unwrap();
        let delimiter = req.param("delimiter") == Some("/");
        let limit = req
            .param("max-keys")
            .and_then(|s| s.parse().ok())
            .unwrap_or(usize::MAX);
        let mut xml = String::from("<ListBucketResult>");
        let mut directories = BTreeSet::new();
        let mut count = 0;
        for (path, bytes) in &self.objects {
            let Some(key) = path.strip_prefix(&bucket) else {
                continue;
            };
            let Some(suffix) = key.strip_prefix(prefix) else {
                continue;
            };
            if count == limit {
                break;
            }
            if delimiter {
                if let Some((name, _)) = suffix.split_once('/') {
                    if directories.insert(name) {
                        let dir = escape(&format!("{prefix}{name}/"));
                        xml.push_str(&format!(
                            "<CommonPrefixes><Prefix>{dir}</Prefix></CommonPrefixes>"
                        ));
                        count += 1;
                    }
                    continue;
                }
            }
            xml.push_str(&format!(
                "<Contents><Key>{}</Key><Size>{}</Size><LastModified>{ISO_MODIFIED}</LastModified></Contents>",
                escape(key), bytes.len()
            ));
            count += 1;
        }
        xml.push_str("</ListBucketResult>");
        Reply::new(200, xml)
    }

    fn delete_batch(&mut self, req: &Request, body: &[u8]) -> Reply {
        let Ok(xml) = std::str::from_utf8(body) else {
            return Reply::empty(400);
        };
        if req.header("content-md5").is_none()
            || !xml.starts_with("<Delete>")
            || !xml.ends_with("</Delete>")
        {
            return Reply::empty(400);
        }
        for field in xml.split("<Key>").skip(1) {
            let Some((key, _)) = field.split_once("</Key>") else {
                return Reply::empty(400);
            };
            self.objects
                .remove(&format!("{}/{}", req.path, unescape(key)));
        }
        Reply::new(200, "<DeleteResult/>")
    }

    fn multipart(&mut self, req: &Request, body: Vec<u8>) -> Reply {
        if req.peer != Peer::S3 {
            return Reply::empty(400);
        }
        if req.method == "POST" && req.param("uploads").is_some() {
            self.next_id += 1;
            let id = format!("upload+/={}", self.next_id);
            self.uploads.insert(
                id.clone(),
                Upload {
                    path: req.path.clone(),
                    parts: BTreeMap::new(),
                },
            );
            return Reply::new(200, format!(
                "<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
            ));
        }
        let id = req.param("uploadId").unwrap_or_default();
        let Some(upload) = self.uploads.get_mut(id).filter(|u| u.path == req.path) else {
            return Reply::empty(404);
        };
        match req.method.as_str() {
            "PUT" => {
                let Some(number) = req
                    .param("partNumber")
                    .and_then(|s| s.parse::<usize>().ok())
                else {
                    return Reply::empty(400);
                };
                upload.parts.insert(number, body);
                Reply::empty(200).header("ETag", &format!("\"part-{number}\""))
            }
            "POST" => {
                let Ok(xml) = std::str::from_utf8(&body) else {
                    return Reply::empty(400);
                };
                if upload.parts.is_empty()
                    || !upload.parts.keys().all(|n| {
                        xml.contains(&format!(
                            "<PartNumber>{n}</PartNumber><ETag>\"part-{n}\"</ETag>"
                        ))
                    })
                {
                    return Reply::empty(400);
                }
                let bytes = upload.parts.values().flatten().copied().collect();
                let reply = self.put(req, bytes, "<CompleteMultipartUploadResult/>");
                if reply.status == 200 {
                    self.uploads.remove(id);
                }
                reply
            }
            "DELETE" => {
                self.uploads.remove(id);
                Reply::empty(204)
            }
            _ => Reply::empty(400),
        }
    }
}
